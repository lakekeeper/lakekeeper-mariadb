use std::{
    collections::{BTreeSet, HashMap, HashSet},
    str::FromStr as _,
};

use iceberg::{TableUpdate, spec::TableMetadata};
use lakekeeper::{
    WarehouseId,
    server::tables::TableMetadataDiffs,
    service::{
        CommitTableTransactionError, ConcurrentUpdateError, InternalBackendErrors,
        InternalParseLocationError, TableCommit, TableId, TableInfo, TabularNotFound,
        UnexpectedTabularInResponse,
    },
};
use lakekeeper_io::Location;
use sqlx::{AssertSqlSafe, MySqlConnection, Row};
use uuid::{Uuid, fmt::Hyphenated};

use super::{common, format_version_to_db, next_row_id_as_i64};
use crate::{
    dbutils::backend_error,
    namespace::ids_json,
    tabular::{TABULAR_COLUMNS, TABULAR_FROM, TabularRow, fs_location_of},
};

/// Commits `commits`, one table each. The tables are locked first, in id order, and a commit
/// whose previous metadata location is not the stored one fails with
/// [`ConcurrentUpdateError`] before anything is written.
pub(crate) async fn commit_table_transaction(
    warehouse_id: WarehouseId,
    commits: impl IntoIterator<Item = TableCommit> + Send,
    conn: &mut MySqlConnection,
) -> Result<Vec<TableInfo>, CommitTableTransactionError> {
    let commits: Vec<TableCommit> = commits.into_iter().collect();
    if commits.is_empty() {
        return Ok(Vec::new());
    }
    lock_tables_for_commit(warehouse_id, &commits, conn).await?;

    let mut committed = HashMap::with_capacity(commits.len());
    for TableCommit {
        new_metadata,
        new_metadata_location,
        previous_metadata_location,
        updates,
        diffs,
    } in commits
    {
        let table_id = TableId::from(new_metadata.uuid());
        let new_location = Location::from_str(new_metadata.location())
            .map_err(InternalParseLocationError::from)?;
        apply_metadata_changes(conn, warehouse_id, &updates, &new_metadata, diffs).await?;

        sqlx::query(
            "UPDATE `table` SET table_format_version = ?, last_column_id = ?,
                 last_sequence_number = ?, last_updated_ms = ?, last_partition_id = ?,
                 next_row_id = ?
             WHERE warehouse_id = ? AND table_id = ?",
        )
        .bind(format_version_to_db(new_metadata.format_version()))
        .bind(new_metadata.last_column_id())
        .bind(new_metadata.last_sequence_number())
        .bind(new_metadata.last_updated_ms())
        .bind(new_metadata.last_partition_id())
        .bind(next_row_id_as_i64(new_metadata.next_row_id())?)
        .bind(*warehouse_id)
        .bind(*table_id)
        .execute(&mut *conn)
        .await
        .map_err(|e| backend_error(e).append_detail("Error committing Table metadata updates"))?;

        // The lock above makes this compare-and-set hold; it is a backstop.
        let updated = sqlx::query(
            "UPDATE tabular SET metadata_location = ?, fs_location = ?, fs_protocol = ?
             WHERE warehouse_id = ? AND tabular_id = ? AND typ = 'table'
             AND metadata_location <=> ?",
        )
        .bind(new_metadata_location.to_string())
        .bind(fs_location_of(&new_location))
        .bind(new_location.scheme())
        .bind(*warehouse_id)
        .bind(*table_id)
        .bind(previous_metadata_location.as_ref().map(ToString::to_string))
        .execute(&mut *conn)
        .await
        .map_err(|e| {
            backend_error(e).append_detail("Error committing Table metadata location updates")
        })?;
        if updated.rows_affected() == 0
            && previous_metadata_location.as_ref() != Some(&new_metadata_location)
        {
            return Err(ConcurrentUpdateError::new(warehouse_id, table_id).into());
        }
        committed.insert(*table_id, new_metadata);
    }

    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
         WHERE t.warehouse_id = ?
         AND t.tabular_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)"
    )))
    .bind(*warehouse_id)
    .bind(ids_json(committed.keys().copied()))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;

    let mut infos = Vec::with_capacity(rows.len());
    for row in &rows {
        let row = TabularRow::from_row(row)?;
        // Properties come from the committed metadata.
        let properties = committed
            .remove(&row.tabular_id)
            .map(|metadata| metadata.properties().clone())
            .ok_or_else(|| {
                UnexpectedTabularInResponse::new().append_detail(format!(
                    "Updated tabular id {} which was not part of the commit",
                    row.tabular_id
                ))
            })?;
        let tabular_id = row.tabular_id;
        let info = row.into_info(warehouse_id, properties)?;
        infos.push(info.into_table_info().ok_or_else(|| {
            UnexpectedTabularInResponse::new().append_detail(format!(
                "Expected table commit to only return tables, found {tabular_id} among tabulars"
            ))
        })?);
    }
    if let Some(missing) = committed.keys().next() {
        return Err(TabularNotFound::new(warehouse_id, TableId::from(*missing))
            .append_detail("Missing update in `table`")
            .into());
    }
    Ok(infos)
}

/// Locks the committed tables' `tabular` rows in id order, so commits to the same tables queue
/// here and commits to several tables do not cross. Fails with [`TabularNotFound`] if a table is
/// missing or soft-dropped, and with [`ConcurrentUpdateError`] if its metadata location is not
/// the one the commit was built on.
async fn lock_tables_for_commit(
    warehouse_id: WarehouseId,
    commits: &[TableCommit],
    conn: &mut MySqlConnection,
) -> Result<(), CommitTableTransactionError> {
    let table_ids: HashSet<Uuid> = commits.iter().map(|c| c.new_metadata.uuid()).collect();
    let current: HashMap<Uuid, Option<String>> = sqlx::query(
        "SELECT t.tabular_id, t.metadata_location FROM tabular t
         INNER JOIN `table` tt ON tt.warehouse_id = t.warehouse_id AND tt.table_id = t.tabular_id
         WHERE t.warehouse_id = ? AND t.typ = 'table' AND t.deleted_at IS NULL
         AND t.tabular_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         ORDER BY t.tabular_id
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(ids_json(table_ids))
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Error locking tables for commit"))?
    .iter()
    .map(|row| {
        (
            row.get::<Hyphenated, _>("tabular_id").into_uuid(),
            row.get("metadata_location"),
        )
    })
    .collect();

    for commit in commits {
        let table_id = TableId::from(commit.new_metadata.uuid());
        let stored = current
            .get(&*table_id)
            .ok_or_else(|| TabularNotFound::new(warehouse_id, table_id))?;
        let expected = commit
            .previous_metadata_location
            .as_ref()
            .map(Location::as_str);
        if stored.as_deref() != expected {
            return Err(ConcurrentUpdateError::new(warehouse_id, table_id).into());
        }
    }
    Ok(())
}

/// Writes the components that changed, in the order their references need.
#[allow(clippy::too_many_lines)] // one ordered sequence: removals must follow what references them
async fn apply_metadata_changes(
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    updates: &[TableUpdate],
    new_metadata: &TableMetadata,
    diffs: TableMetadataDiffs,
) -> Result<(), InternalBackendErrors> {
    let table_id = TableId::from(new_metadata.uuid());
    let snapshot_refs = updates.iter().any(|u| {
        matches!(
            u,
            TableUpdate::RemoveSnapshotRef { .. } | TableUpdate::SetSnapshotRef { .. }
        )
    });
    let properties = updates.iter().any(|u| {
        matches!(
            u,
            TableUpdate::RemoveProperties { .. } | TableUpdate::SetProperties { .. }
        )
    });

    if !diffs.added_schemas.is_empty() {
        let schemas: Vec<_> = diffs
            .added_schemas
            .into_iter()
            .filter_map(|s| new_metadata.schema_by_id(s))
            .collect();
        common::insert_schemas(schemas.into_iter(), conn, warehouse_id, table_id).await?;
    }
    if let Some(schema_id) = diffs.new_current_schema_id {
        common::set_current_schema(schema_id, conn, warehouse_id, table_id).await?;
    }
    if !diffs.added_partition_specs.is_empty() {
        let specs: Vec<_> = diffs
            .added_partition_specs
            .into_iter()
            .filter_map(|s| new_metadata.partition_spec_by_id(s))
            .collect();
        common::insert_partition_specs(specs.into_iter(), conn, warehouse_id, table_id).await?;
    }
    if let Some(default_spec_id) = diffs.default_partition_spec_id {
        common::set_default_partition_spec(conn, warehouse_id, table_id, default_spec_id).await?;
    }
    if !diffs.added_sort_orders.is_empty() {
        let orders: Vec<_> = diffs
            .added_sort_orders
            .into_iter()
            .filter_map(|id| new_metadata.sort_order_by_id(id))
            .collect();
        common::insert_sort_orders(orders.into_iter(), conn, warehouse_id, table_id).await?;
    }
    if let Some(default_sort_order_id) = diffs.default_sort_order_id {
        common::set_default_sort_order(default_sort_order_id, conn, warehouse_id, table_id).await?;
    }
    if !diffs.added_encryption_keys.is_empty() {
        let keys: Vec<_> = diffs
            .added_encryption_keys
            .iter()
            .filter_map(|k| new_metadata.encryption_key(k))
            .collect();
        common::insert_table_encryption_keys(warehouse_id, table_id, keys.into_iter(), conn)
            .await?;
    }
    if !diffs.added_snapshots.is_empty() {
        let snapshots: Vec<_> = diffs
            .added_snapshots
            .into_iter()
            .filter_map(|s| new_metadata.snapshot_by_id(s))
            .collect();
        common::insert_snapshots(warehouse_id, table_id, snapshots.into_iter(), conn).await?;
    }
    if snapshot_refs {
        common::insert_snapshot_refs(warehouse_id, new_metadata, conn).await?;
    }
    if diffs.head_of_snapshot_log_changed
        && let Some(snap) = new_metadata.history().last()
    {
        common::insert_snapshot_log([snap].into_iter(), conn, warehouse_id, table_id).await?;
    }
    if diffs.n_removed_snapshot_log > 0 {
        common::remove_snapshot_log_entries(
            diffs.n_removed_snapshot_log,
            conn,
            warehouse_id,
            table_id,
        )
        .await?;
    }
    if diffs.expired_metadata_logs > 0 {
        common::expire_metadata_log_entries(
            warehouse_id,
            table_id,
            diffs.expired_metadata_logs,
            conn,
        )
        .await?;
    }
    if diffs.added_metadata_log > 0 {
        let added: Vec<_> = new_metadata
            .metadata_log()
            .iter()
            .rev()
            .take(diffs.added_metadata_log)
            .rev()
            .cloned()
            .collect();
        common::insert_metadata_log(warehouse_id, table_id, added.into_iter(), conn).await?;
    }
    // The statistics of a snapshot that has some already are replaced by `SetStatistics` and
    // `SetPartitionStatistics`: the snapshot is not new, so the diffs do not list it.
    let mut partition_stats_ids: BTreeSet<i64> = diffs.added_partition_stats.into_iter().collect();
    let mut stats_ids: BTreeSet<i64> = diffs.added_stats.into_iter().collect();
    for update in updates {
        match update {
            TableUpdate::SetPartitionStatistics {
                partition_statistics,
            } => {
                partition_stats_ids.insert(partition_statistics.snapshot_id);
            }
            TableUpdate::SetStatistics { statistics } => {
                stats_ids.insert(statistics.snapshot_id);
            }
            _ => {}
        }
    }
    if !partition_stats_ids.is_empty() {
        let stats: Vec<_> = partition_stats_ids
            .into_iter()
            .filter_map(|s| new_metadata.partition_statistics_for_snapshot(s))
            .collect();
        common::insert_partition_statistics(warehouse_id, table_id, stats.into_iter(), conn)
            .await?;
    }
    if !stats_ids.is_empty() {
        let stats: Vec<_> = stats_ids
            .into_iter()
            .filter_map(|s| new_metadata.statistics_for_snapshot(s))
            .collect();
        common::insert_table_statistics(warehouse_id, table_id, stats.into_iter(), conn).await?;
    }
    // Statistics before the snapshots they belong to.
    if !diffs.removed_stats.is_empty() {
        common::remove_table_statistics(warehouse_id, table_id, diffs.removed_stats, conn).await?;
    }
    if !diffs.removed_partition_stats.is_empty() {
        common::remove_partition_statistics(
            warehouse_id,
            table_id,
            diffs.removed_partition_stats,
            conn,
        )
        .await?;
    }
    if !diffs.removed_snapshots.is_empty() {
        common::remove_snapshots(warehouse_id, table_id, diffs.removed_snapshots, conn).await?;
    }
    if !diffs.removed_partition_specs.is_empty() {
        common::remove_partition_specs(warehouse_id, table_id, diffs.removed_partition_specs, conn)
            .await?;
    }
    if !diffs.removed_sort_orders.is_empty() {
        common::remove_sort_orders(warehouse_id, table_id, diffs.removed_sort_orders, conn).await?;
    }
    // Schemas last: snapshots, specs and sort orders reference them.
    if !diffs.removed_schemas.is_empty() {
        common::remove_schemas(warehouse_id, table_id, diffs.removed_schemas, conn).await?;
    }
    if !diffs.removed_encryption_keys.is_empty() {
        common::remove_table_encryption_keys(
            warehouse_id,
            table_id,
            &diffs.removed_encryption_keys,
            conn,
        )
        .await?;
    }
    if properties {
        common::set_table_properties(warehouse_id, table_id, new_metadata.properties(), conn)
            .await?;
    }
    Ok(())
}
