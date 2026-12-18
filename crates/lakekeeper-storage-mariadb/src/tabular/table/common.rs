use std::collections::HashMap;

use iceberg::spec::{
    EncryptedKey, MetadataLog, PartitionSpecRef, PartitionStatisticsFile, SchemaRef, SnapshotLog,
    SnapshotRef, SortOrderRef, StatisticsFile, TableMetadata,
};
use lakekeeper::{
    WarehouseId,
    service::{
        CatalogBackendError, ConversionError, InternalBackendErrors, SerializationError, TableId,
    },
};
use sqlx::{MySql, MySqlConnection, QueryBuilder, query_builder::Separated};
use uuid::Uuid;

use super::{assigned_rows_as_i64, first_row_id_as_i64};
use crate::{
    dbutils::backend_error,
    normalized_schema::{FlatField, flatten_schema},
};

/// Rows per multi-row statement, well below the limit of 65535 placeholders.
const ROWS_PER_STATEMENT: usize = 1000;

/// Inserts `rows` with `prefix` (`INSERT INTO t (columns) `) and `suffix`, in statements of at
/// most [`ROWS_PER_STATEMENT`] rows.
async fn insert_rows<T>(
    prefix: &str,
    suffix: &str,
    rows: &[T],
    mut push: impl FnMut(Separated<'_, MySql, &'static str>, &T),
    conn: &mut MySqlConnection,
) -> Result<(), sqlx::Error> {
    for chunk in rows.chunks(ROWS_PER_STATEMENT) {
        let mut query = QueryBuilder::<MySql>::new(prefix);
        query.push_values(chunk, &mut push);
        query.push(suffix);
        query.build().execute(&mut *conn).await?;
    }
    Ok(())
}

/// JSON array of `values`, for `JSON_TABLE`.
fn json_array<T: serde::Serialize>(values: &[T]) -> Result<String, CatalogBackendError> {
    serde_json::to_string(values).map_err(CatalogBackendError::new_unexpected)
}

pub(super) async fn remove_schemas(
    warehouse_id: WarehouseId,
    table_id: TableId,
    schema_ids: Vec<i32>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if schema_ids.is_empty() {
        return Ok(());
    }
    let schema_ids = json_array(&schema_ids)?;
    // Fields first: their delete trigger removes the column identities no schema uses anymore.
    sqlx::query(
        "DELETE FROM schema_field WHERE warehouse_id = ? AND tabular_id = ?
         AND schema_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id INT PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(&schema_ids)
    .execute(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to remove schema fields"))?;
    sqlx::query(
        "DELETE FROM table_schema WHERE warehouse_id = ? AND table_id = ?
         AND schema_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id INT PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(&schema_ids)
    .execute(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to remove schemas"))?;
    Ok(())
}

pub(super) async fn insert_schemas(
    schema_iter: impl ExactSizeIterator<Item = &SchemaRef>,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), InternalBackendErrors> {
    if schema_iter.len() == 0 {
        return Ok(());
    }
    let schemas: Vec<&SchemaRef> = schema_iter.collect();
    // Anchor rows only; the fields live in `schema_field`.
    insert_rows(
        "INSERT INTO table_schema (warehouse_id, table_id, schema_id) ",
        "",
        &schemas,
        |mut row, schema| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(schema.schema_id());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert schema anchor"))?;

    let mut batch = SchemaFieldBatch::default();
    for schema in schemas {
        let flat = flatten_schema(schema).map_err(|e| {
            InternalBackendErrors::InternalConversionError(ConversionError::new(
                "Failed to flatten schema into normalized schema_field rows",
                e,
            ))
        })?;
        batch.push_schema(*warehouse_id, *table_id, schema.schema_id(), flat);
    }
    batch
        .flush(conn)
        .await
        .map_err(InternalBackendErrors::CatalogBackendError)?;
    Ok(())
}

pub(super) async fn set_current_schema(
    new_schema_id: i32,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), CatalogBackendError> {
    sqlx::query(
        "INSERT INTO table_current_schema (warehouse_id, table_id, schema_id) VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE schema_id = VALUES(schema_id)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(new_schema_id)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to set current schema"))?;
    Ok(())
}

pub(super) async fn remove_partition_specs(
    warehouse_id: WarehouseId,
    table_id: TableId,
    spec_ids: Vec<i32>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if spec_ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "DELETE FROM table_partition_spec WHERE warehouse_id = ? AND table_id = ?
         AND partition_spec_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id INT PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(json_array(&spec_ids)?)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to remove partition specs"))?;
    Ok(())
}

pub(crate) async fn insert_partition_specs(
    partition_specs: impl ExactSizeIterator<Item = &PartitionSpecRef>,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), InternalBackendErrors> {
    let specs = partition_specs
        .map(|spec| {
            Ok((
                spec.spec_id(),
                serde_json::to_string(spec)
                    .map_err(|e| SerializationError::new("partition spec", e))?,
            ))
        })
        .collect::<Result<Vec<_>, InternalBackendErrors>>()?;
    insert_rows(
        "INSERT INTO table_partition_spec (warehouse_id, table_id, partition_spec_id, partition_spec) ",
        "",
        &specs,
        |mut row, (id, spec)| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(*id)
                .push_bind(spec.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert partition specs"))?;
    Ok(())
}

pub(crate) async fn set_default_partition_spec(
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
    default_spec_id: i32,
) -> Result<(), CatalogBackendError> {
    sqlx::query(
        "INSERT INTO table_default_partition_spec (warehouse_id, table_id, partition_spec_id)
         VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE partition_spec_id = VALUES(partition_spec_id)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(default_spec_id)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to set default partition spec"))?;
    Ok(())
}

pub(crate) async fn remove_sort_orders(
    warehouse_id: WarehouseId,
    table_id: TableId,
    order_ids: Vec<i64>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if order_ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "DELETE FROM table_sort_order WHERE warehouse_id = ? AND table_id = ?
         AND sort_order_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id BIGINT PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(json_array(&order_ids)?)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to remove sort orders"))?;
    Ok(())
}

pub(crate) async fn insert_sort_orders(
    sort_orders_iter: impl ExactSizeIterator<Item = &SortOrderRef>,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), InternalBackendErrors> {
    let orders = sort_orders_iter
        .map(|order| {
            Ok((
                order.order_id,
                serde_json::to_string(order)
                    .map_err(|e| SerializationError::new("sort order", e))?,
            ))
        })
        .collect::<Result<Vec<_>, InternalBackendErrors>>()?;
    insert_rows(
        "INSERT INTO table_sort_order (warehouse_id, table_id, sort_order_id, sort_order) ",
        "",
        &orders,
        |mut row, (id, order)| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(*id)
                .push_bind(order.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert sort orders"))?;
    Ok(())
}

pub(crate) async fn set_default_sort_order(
    default_sort_order_id: i64,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), CatalogBackendError> {
    sqlx::query(
        "INSERT INTO table_default_sort_order (warehouse_id, table_id, sort_order_id)
         VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE sort_order_id = VALUES(sort_order_id)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(default_sort_order_id)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to set default sort order"))?;
    Ok(())
}

/// Deletes the `n_entries` oldest rows of the table's log in `log_table`.
async fn expire_log_entries(
    log_table: &'static str,
    warehouse_id: WarehouseId,
    table_id: TableId,
    n_entries: usize,
    conn: &mut MySqlConnection,
) -> Result<u64, InternalBackendErrors> {
    let n_entries = u64::try_from(n_entries)
        .map_err(|e| ConversionError::new("Too many log entries to expire.", e))?;
    // `AssertSqlSafe`: only the caller's constant table name is interpolated.
    Ok(sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {log_table} WHERE warehouse_id = ? AND table_id = ?
         ORDER BY sequence_number LIMIT ?"
    )))
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(n_entries)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail(format!("Failed to expire {log_table} entries")))?
    .rows_affected())
}

pub(crate) async fn remove_snapshot_log_entries(
    n_entries: usize,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), InternalBackendErrors> {
    let expired = expire_log_entries(
        "table_snapshot_log",
        warehouse_id,
        table_id,
        n_entries,
        conn,
    )
    .await?;
    tracing::debug!(
        "Expired {expired} snapshot log entries for table_id {table_id} in warehouse_id {warehouse_id}",
    );
    Ok(())
}

/// Appends to the snapshot log. Rows are numbered in the order given.
pub(crate) async fn insert_snapshot_log(
    snapshots: impl ExactSizeIterator<Item = &SnapshotLog>,
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> Result<(), InternalBackendErrors> {
    let entries: Vec<&SnapshotLog> = snapshots.collect();
    insert_rows(
        "INSERT INTO table_snapshot_log (warehouse_id, table_id, snapshot_id, `timestamp`) ",
        "",
        &entries,
        |mut row, entry| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(entry.snapshot_id)
                .push_bind(entry.timestamp_ms);
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert snapshot log entries"))?;
    Ok(())
}

pub(super) async fn expire_metadata_log_entries(
    warehouse_id: WarehouseId,
    table_id: TableId,
    n_entries: usize,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let expired = expire_log_entries(
        "table_metadata_log",
        warehouse_id,
        table_id,
        n_entries,
        conn,
    )
    .await?;
    tracing::debug!(
        "Expired {expired} metadata log entries for table_id {table_id} in warehouse_id {warehouse_id}",
    );
    Ok(())
}

/// Appends to the metadata log. Rows are numbered in the order given.
pub(super) async fn insert_metadata_log(
    warehouse_id: WarehouseId,
    table_id: TableId,
    log: impl ExactSizeIterator<Item = MetadataLog>,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let entries: Vec<MetadataLog> = log.collect();
    insert_rows(
        "INSERT INTO table_metadata_log (warehouse_id, table_id, `timestamp`, metadata_file) ",
        "",
        &entries,
        |mut row, entry| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(entry.timestamp_ms)
                .push_bind(entry.metadata_file.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert metadata log entries"))?;
    Ok(())
}

/// Makes the table's refs those of `table_metadata`.
pub(super) async fn insert_snapshot_refs(
    warehouse_id: WarehouseId,
    table_metadata: &TableMetadata,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let table_id = table_metadata.uuid();
    let mut refs = table_metadata
        .refs()
        .iter()
        .map(|(name, snapshot_ref)| {
            Ok((
                name.clone(),
                snapshot_ref.snapshot_id,
                serde_json::to_string(&snapshot_ref.retention)
                    .map_err(|e| SerializationError::new("snapshot ref retention", e))?,
            ))
        })
        .collect::<Result<Vec<_>, InternalBackendErrors>>()?;
    refs.sort_by(|a, b| a.0.cmp(&b.0));
    let names: Vec<&String> = refs.iter().map(|(name, _, _)| name).collect();

    sqlx::query(
        "DELETE FROM table_refs WHERE warehouse_id = ? AND table_id = ?
         AND table_ref_name NOT IN (SELECT name COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (name VARCHAR(255) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(table_id)
    .bind(json_array(&names)?)
    .execute(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to remove snapshot refs"))?;
    insert_rows(
        "INSERT INTO table_refs (warehouse_id, table_id, table_ref_name, snapshot_id, retention) ",
        " ON DUPLICATE KEY UPDATE snapshot_id = VALUES(snapshot_id), retention = VALUES(retention)",
        &refs,
        |mut row, (name, snapshot_id, retention)| {
            row.push_bind(*warehouse_id)
                .push_bind(table_id)
                .push_bind(name.clone())
                .push_bind(*snapshot_id)
                .push_bind(retention.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert snapshot refs"))?;
    Ok(())
}

pub(super) async fn remove_snapshots(
    warehouse_id: WarehouseId,
    table_id: TableId,
    snapshot_ids: Vec<i64>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    remove_by_snapshot_ids(
        "table_snapshot",
        warehouse_id,
        table_id,
        &snapshot_ids,
        conn,
    )
    .await
    .map_err(|e| e.append_detail("Failed to remove snapshots"))
}

/// Deletes the table's rows of `table` whose `snapshot_id` is in `snapshot_ids`.
async fn remove_by_snapshot_ids(
    table: &'static str,
    warehouse_id: WarehouseId,
    table_id: TableId,
    snapshot_ids: &[i64],
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if snapshot_ids.is_empty() {
        return Ok(());
    }
    // `AssertSqlSafe`: only the caller's constant table name is interpolated.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM {table} WHERE warehouse_id = ? AND table_id = ?
         AND snapshot_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id BIGINT PATH '$')) j)"
    )))
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(json_array(snapshot_ids)?)
    .execute(conn)
    .await
    .map_err(backend_error)?;
    Ok(())
}

struct SnapshotRow {
    snapshot_id: i64,
    parent_snapshot_id: Option<i64>,
    sequence_number: i64,
    manifest_list: String,
    summary: String,
    schema_id: Option<i32>,
    timestamp_ms: i64,
    first_row_id: Option<i64>,
    assigned_rows: Option<i64>,
    key_id: Option<String>,
}

pub(super) async fn insert_snapshots(
    warehouse_id: WarehouseId,
    table_id: TableId,
    snapshots: impl ExactSizeIterator<Item = &SnapshotRef>,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let rows = snapshots
        .map(|snap| {
            Ok(SnapshotRow {
                snapshot_id: snap.snapshot_id(),
                parent_snapshot_id: snap.parent_snapshot_id(),
                sequence_number: snap.sequence_number(),
                manifest_list: snap.manifest_list().to_string(),
                summary: serde_json::to_string(snap.summary())
                    .map_err(|e| SerializationError::new("snapshot summary", e))?,
                schema_id: snap.schema_id(),
                timestamp_ms: snap.timestamp_ms(),
                first_row_id: snap.first_row_id().map(first_row_id_as_i64).transpose()?,
                assigned_rows: snap
                    .added_rows_count()
                    .map(assigned_rows_as_i64)
                    .transpose()?,
                key_id: snap.encryption_key_id().map(ToString::to_string),
            })
        })
        .collect::<Result<Vec<_>, InternalBackendErrors>>()?;
    insert_rows(
        "INSERT INTO table_snapshot (warehouse_id, table_id, snapshot_id, parent_snapshot_id,
             sequence_number, manifest_list, summary, schema_id, timestamp_ms, first_row_id,
             assigned_rows, key_id) ",
        "",
        &rows,
        |mut row, snap| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(snap.snapshot_id)
                .push_bind(snap.parent_snapshot_id)
                .push_bind(snap.sequence_number)
                .push_bind(snap.manifest_list.clone())
                .push_bind(snap.summary.clone())
                .push_bind(snap.schema_id)
                .push_bind(snap.timestamp_ms)
                .push_bind(snap.first_row_id)
                .push_bind(snap.assigned_rows)
                .push_bind(snap.key_id.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert snapshots"))?;
    Ok(())
}

/// Replaces the table's whole property set, so removing the last property also clears it.
pub(crate) async fn set_table_properties(
    warehouse_id: WarehouseId,
    table_id: TableId,
    properties: &HashMap<String, String>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    let keys: Vec<&String> = properties.keys().collect();
    sqlx::query(
        "DELETE FROM table_properties WHERE warehouse_id = ? AND table_id = ?
         AND `key` NOT IN (SELECT k COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (k VARCHAR(255) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(json_array(&keys)?)
    .execute(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to set table properties"))?;
    let properties: Vec<(&String, &String)> = properties.iter().collect();
    insert_rows(
        "INSERT INTO table_properties (warehouse_id, table_id, `key`, value) ",
        " ON DUPLICATE KEY UPDATE value = VALUES(value)",
        &properties,
        |mut row, (key, value)| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind((*key).clone())
                .push_bind((*value).clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to set table properties"))?;
    Ok(())
}

pub(super) async fn insert_partition_statistics(
    warehouse_id: WarehouseId,
    table_id: TableId,
    partition_statistics: impl ExactSizeIterator<Item = &PartitionStatisticsFile>,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let stats: Vec<&PartitionStatisticsFile> = partition_statistics.collect();
    insert_rows(
        "INSERT INTO partition_statistics (warehouse_id, table_id, snapshot_id, statistics_path,
             file_size_in_bytes) ",
        // A snapshot has one statistics file: a new one replaces the old.
        " ON DUPLICATE KEY UPDATE statistics_path = VALUES(statistics_path),
             file_size_in_bytes = VALUES(file_size_in_bytes)",
        &stats,
        |mut row, stat| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(stat.snapshot_id)
                .push_bind(stat.statistics_path.clone())
                .push_bind(stat.file_size_in_bytes);
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert partition statistics"))?;
    Ok(())
}

pub(super) async fn remove_partition_statistics(
    warehouse_id: WarehouseId,
    table_id: TableId,
    snapshot_ids: Vec<i64>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    remove_by_snapshot_ids(
        "partition_statistics",
        warehouse_id,
        table_id,
        &snapshot_ids,
        conn,
    )
    .await
    .map_err(|e| e.append_detail("Failed to remove partition statistics"))
}

pub(super) async fn insert_table_statistics(
    warehouse_id: WarehouseId,
    table_id: TableId,
    statistics: impl ExactSizeIterator<Item = &StatisticsFile>,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let stats = statistics
        .map(|stat| {
            Ok((
                stat,
                serde_json::to_string(&stat.blob_metadata)
                    .map_err(|e| SerializationError::new("table statistics blob metadata", e))?,
            ))
        })
        .collect::<Result<Vec<_>, InternalBackendErrors>>()?;
    insert_rows(
        "INSERT INTO table_statistics (warehouse_id, table_id, snapshot_id, statistics_path,
             file_size_in_bytes, file_footer_size_in_bytes, key_metadata, blob_metadata) ",
        // A snapshot has one statistics file: a new one replaces the old.
        " ON DUPLICATE KEY UPDATE statistics_path = VALUES(statistics_path),
             file_size_in_bytes = VALUES(file_size_in_bytes),
             file_footer_size_in_bytes = VALUES(file_footer_size_in_bytes),
             key_metadata = VALUES(key_metadata), blob_metadata = VALUES(blob_metadata)",
        &stats,
        |mut row, (stat, blob_metadata)| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(stat.snapshot_id)
                .push_bind(stat.statistics_path.clone())
                .push_bind(stat.file_size_in_bytes)
                .push_bind(stat.file_footer_size_in_bytes)
                .push_bind(stat.key_metadata.clone())
                .push_bind(blob_metadata.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert table statistics"))?;
    Ok(())
}

pub(super) async fn remove_table_statistics(
    warehouse_id: WarehouseId,
    table_id: TableId,
    statistics_ids: Vec<i64>,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    remove_by_snapshot_ids(
        "table_statistics",
        warehouse_id,
        table_id,
        &statistics_ids,
        conn,
    )
    .await
    .map_err(|e| e.append_detail("Failed to remove table statistics"))
}

pub(crate) async fn insert_table_encryption_keys(
    warehouse_id: WarehouseId,
    table_id: TableId,
    encrypted_keys_iter: impl ExactSizeIterator<Item = &EncryptedKey>,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let keys = encrypted_keys_iter
        .map(|key| {
            Ok((
                key,
                serde_json::to_string(key.properties())
                    .map_err(|e| SerializationError::new("table encryption key properties", e))?,
            ))
        })
        .collect::<Result<Vec<_>, InternalBackendErrors>>()?;
    insert_rows(
        "INSERT INTO table_encryption_keys (warehouse_id, table_id, key_id,
             encrypted_key_metadata, encrypted_by_id, properties) ",
        "",
        &keys,
        |mut row, (key, properties)| {
            row.push_bind(*warehouse_id)
                .push_bind(*table_id)
                .push_bind(key.key_id().to_string())
                .push_bind(key.encrypted_key_metadata().to_vec())
                .push_bind(key.encrypted_by_id().map(ToString::to_string))
                .push_bind(properties.clone());
        },
        conn,
    )
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert table encryption keys"))?;
    Ok(())
}

pub(crate) async fn remove_table_encryption_keys(
    warehouse_id: WarehouseId,
    table_id: TableId,
    encryption_key_ids: &[String],
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if encryption_key_ids.is_empty() {
        return Ok(());
    }
    sqlx::query(
        "DELETE FROM table_encryption_keys WHERE warehouse_id = ? AND table_id = ?
         AND key_id IN (SELECT k COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (k VARCHAR(255) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(*table_id)
    .bind(json_array(encryption_key_ids)?)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to remove table encryption keys"))?;
    Ok(())
}

/// The `schema_field` rows of one or more schemas, with the `tabular_field` column identities
/// they need, written by [`SchemaFieldBatch::flush`].
#[derive(Default)]
pub(crate) struct SchemaFieldBatch {
    rows: Vec<(Uuid, Uuid, i32, FlatField)>,
}

impl SchemaFieldBatch {
    pub(crate) fn push_schema(
        &mut self,
        warehouse_id: Uuid,
        tabular_id: Uuid,
        schema_id: i32,
        flat: Vec<FlatField>,
    ) {
        self.rows.extend(
            flat.into_iter()
                .map(|field| (warehouse_id, tabular_id, schema_id, field)),
        );
    }

    /// Writes the column identities first, as `schema_field` references them, then the fields.
    pub(crate) async fn flush(
        &mut self,
        conn: &mut MySqlConnection,
    ) -> Result<(), CatalogBackendError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let json = |value: &Option<serde_json::Value>| value.as_ref().map(ToString::to_string);
        // A field id repeats across schemas, and may already be stored.
        insert_rows(
            "INSERT INTO tabular_field (warehouse_id, tabular_id, field_id) ",
            " ON DUPLICATE KEY UPDATE field_id = field_id",
            &self.rows,
            |mut row, (warehouse_id, tabular_id, _, field)| {
                row.push_bind(*warehouse_id)
                    .push_bind(*tabular_id)
                    .push_bind(field.field_id);
            },
            conn,
        )
        .await
        .map_err(|e| backend_error(e).append_detail("Failed to write column identity"))?;
        insert_rows(
            "INSERT INTO schema_field (warehouse_id, tabular_id, schema_id, field_id,
                 parent_field_id, ordinal, name, required, doc, type_kind, type_params,
                 initial_default, write_default, is_identifier) ",
            "",
            &self.rows,
            |mut row, (warehouse_id, tabular_id, schema_id, field)| {
                row.push_bind(*warehouse_id)
                    .push_bind(*tabular_id)
                    .push_bind(*schema_id)
                    .push_bind(field.field_id)
                    .push_bind(field.parent_field_id)
                    .push_bind(field.ordinal)
                    .push_bind(field.name.clone())
                    .push_bind(field.required)
                    .push_bind(field.doc.clone())
                    .push_bind(field.type_kind.as_str())
                    .push_bind(json(&field.type_params))
                    .push_bind(json(&field.initial_default))
                    .push_bind(json(&field.write_default))
                    .push_bind(field.is_identifier);
            },
            conn,
        )
        .await
        .map_err(|e| backend_error(e).append_detail("Failed to write normalized schema"))?;
        self.rows.clear();
        Ok(())
    }
}
