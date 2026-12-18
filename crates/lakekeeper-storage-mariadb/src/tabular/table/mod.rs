mod commit;
mod common;
mod create;

use std::{collections::HashMap, str::FromStr as _};

pub(crate) use commit::commit_table_transaction;
pub(crate) use common::SchemaFieldBatch;
pub(crate) use create::create_table;
use iceberg::spec::{
    EncryptedKey, FormatVersion, MetadataLog, PartitionStatisticsFile, SnapshotLog, StatisticsFile,
};
use lakekeeper::{
    WarehouseId,
    api::iceberg::v1::tables::{LoadTableFilters, SnapshotsQuery},
    service::{
        CatalogBackendError, DatabaseIntegrityError, InternalParseLocationError, LoadTableError,
        LoadTableResponse, TableId,
    },
};
use serde::de::DeserializeOwned;
use sqlx::{AssertSqlSafe, MySqlConnection, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

pub(crate) use crate::table_metadata_parts::{
    assigned_rows_as_i64, first_row_id_as_i64, next_row_id_as_i64,
};
use crate::{
    dbutils::{backend_error, json_from_db},
    namespace::ids_json,
    normalized_schema::SchemaFieldRow,
    table_metadata_parts::{SnapshotParts, TableMetadataParts},
};

pub(crate) fn format_version_to_db(version: FormatVersion) -> &'static str {
    match version {
        FormatVersion::V1 => "1",
        FormatVersion::V2 => "2",
        FormatVersion::V3 => "3",
    }
}

fn format_version_from_db(value: &str) -> Result<FormatVersion, CatalogBackendError> {
    match value {
        "1" => Ok(FormatVersion::V1),
        "2" => Ok(FormatVersion::V2),
        "3" => Ok(FormatVersion::V3),
        _ => Err(CatalogBackendError::new_unexpected(
            DatabaseIntegrityError::new(format!("Unknown table format version `{value}`")),
        )),
    }
}

fn table_id_of(row: &MySqlRow, column: &str) -> Uuid {
    row.get::<Hyphenated, _>(column).into_uuid()
}

fn json_column<T: DeserializeOwned>(
    row: &MySqlRow,
    column: &str,
) -> Result<T, CatalogBackendError> {
    json_from_db(row.get(column)).map_err(CatalogBackendError::new_unexpected)
}

/// Rows of the component table `query` selects, for the tables in `table_ids`. `query` takes the
/// warehouse id and the JSON array of table ids, in that order.
async fn component_rows(
    query: &'static str,
    warehouse_id: WarehouseId,
    table_ids: &str,
    conn: &mut MySqlConnection,
) -> Result<Vec<MySqlRow>, CatalogBackendError> {
    sqlx::query(AssertSqlSafe(query))
        .bind(*warehouse_id)
        .bind(table_ids)
        .fetch_all(conn)
        .await
        .map_err(backend_error)
}

const IN_TABLE_IDS: &str =
    "IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)";

/// How often a load starts over when a commit finishes while it reads.
const LOAD_ATTEMPTS: u32 = 5;

/// A load that kept meeting commits.
#[derive(Debug, thiserror::Error)]
#[error("The tables changed while they were loaded, {0} times in a row")]
struct ChangedWhileLoading(u32);

/// The metadata locations of `ids`, which every commit of a table replaces.
async fn metadata_locations(
    warehouse_id: WarehouseId,
    ids: &str,
    conn: &mut MySqlConnection,
) -> Result<Vec<(Uuid, Option<String>)>, CatalogBackendError> {
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT tabular_id, metadata_location FROM tabular
         WHERE warehouse_id = ? AND tabular_id {IN_TABLE_IDS} ORDER BY tabular_id"
    )))
    .bind(*warehouse_id)
    .bind(ids)
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    Ok(rows
        .iter()
        .map(|row| (table_id_of(row, "tabular_id"), row.get("metadata_location")))
        .collect())
}

/// Loads the tables, each assembled from its stored components, one query per component for
/// all tables at once.
///
/// The components are read by several statements, and a connection reads the committed state at
/// each of them. A commit replaces the metadata location together with the components, so a
/// load whose tables have the same metadata locations before and after it read one state; a
/// load that saw a commit finish starts over.
pub(crate) async fn load_tables(
    warehouse_id: WarehouseId,
    tables: impl IntoIterator<Item = TableId>,
    include_deleted: bool,
    filters: &LoadTableFilters,
    conn: &mut MySqlConnection,
) -> Result<Vec<LoadTableResponse>, LoadTableError> {
    let table_ids: Vec<TableId> = tables.into_iter().collect();
    if table_ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids = ids_json(table_ids.iter().map(|id| **id));
    for _ in 0..LOAD_ATTEMPTS {
        let before = metadata_locations(warehouse_id, &ids, conn).await?;
        let loaded = load_tables_once(
            warehouse_id,
            table_ids.iter().copied(),
            include_deleted,
            filters,
            conn,
        )
        .await?;
        if metadata_locations(warehouse_id, &ids, conn).await? == before {
            return Ok(loaded);
        }
    }
    Err(CatalogBackendError::new_unexpected(ChangedWhileLoading(LOAD_ATTEMPTS)).into())
}

#[allow(clippy::too_many_lines)] // one read per component of the table, assembled in order
async fn load_tables_once(
    warehouse_id: WarehouseId,
    tables: impl IntoIterator<Item = TableId>,
    include_deleted: bool,
    filters: &LoadTableFilters,
    conn: &mut MySqlConnection,
) -> Result<Vec<LoadTableResponse>, LoadTableError> {
    let table_ids: Vec<Uuid> = tables.into_iter().map(|id| *id).collect();
    if table_ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids = ids_json(table_ids.iter().copied());

    // `AssertSqlSafe`: only constants are interpolated.
    let base = sqlx::query(AssertSqlSafe(format!(
        "SELECT t.table_id, t.last_sequence_number, t.last_column_id, t.last_updated_ms,
             t.last_partition_id, t.table_format_version, t.next_row_id,
             ti.fs_location, ti.fs_protocol, ti.namespace_id, ti.metadata_location,
             w.version AS warehouse_version,
             tcs.schema_id AS current_schema_id,
             tdps.partition_spec_id AS default_partition_spec_id,
             tdso.sort_order_id AS default_sort_order_id
         FROM `table` t
         INNER JOIN tabular ti ON ti.warehouse_id = t.warehouse_id AND ti.tabular_id = t.table_id
         INNER JOIN warehouse w ON w.warehouse_id = t.warehouse_id
         INNER JOIN table_current_schema tcs
             ON tcs.warehouse_id = t.warehouse_id AND tcs.table_id = t.table_id
         LEFT JOIN table_default_partition_spec tdps
             ON tdps.warehouse_id = t.warehouse_id AND tdps.table_id = t.table_id
         LEFT JOIN table_default_sort_order tdso
             ON tdso.warehouse_id = t.warehouse_id AND tdso.table_id = t.table_id
         WHERE t.warehouse_id = ? AND w.status = 'active'
         AND (ti.deleted_at IS NULL OR ?)
         AND t.table_id {IN_TABLE_IDS}"
    )))
    .bind(*warehouse_id)
    .bind(include_deleted)
    .bind(&ids)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    if base.is_empty() {
        return Ok(Vec::new());
    }
    let ids = ids_json(base.iter().map(|row| table_id_of(row, "table_id")));

    let mut partition_specs: HashMap<Uuid, Vec<_>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, partition_spec_id, partition_spec FROM table_partition_spec
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        partition_specs
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push((row.get("partition_spec_id"), json_column(&row, "partition_spec")?));
    }

    let mut sort_orders: HashMap<Uuid, Vec<_>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, sort_order_id, sort_order FROM table_sort_order
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        sort_orders
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push((row.get("sort_order_id"), json_column(&row, "sort_order")?));
    }

    let mut properties: HashMap<Uuid, HashMap<String, String>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, `key`, value FROM table_properties
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        properties
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .insert(row.get("key"), row.get("value"));
    }

    let mut refs: HashMap<Uuid, Vec<_>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, table_ref_name, snapshot_id, retention FROM table_refs
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        refs.entry(table_id_of(&row, "table_id")).or_default().push((
            row.get::<String, _>("table_ref_name"),
            row.get::<i64, _>("snapshot_id"),
            json_column(&row, "retention")?,
        ));
    }

    // With `SnapshotsQuery::Refs`, only the snapshots a ref points at.
    let snapshot_query = match filters.snapshots {
        SnapshotsQuery::All => {
            "SELECT ts.table_id, ts.snapshot_id, ts.parent_snapshot_id, ts.sequence_number,
                 ts.manifest_list, ts.summary, ts.schema_id, ts.timestamp_ms, ts.first_row_id,
                 ts.assigned_rows, ts.key_id
             FROM table_snapshot ts
             WHERE ts.warehouse_id = ? AND ts.table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)"
        }
        SnapshotsQuery::Refs => {
            "SELECT DISTINCT ts.table_id, ts.snapshot_id, ts.parent_snapshot_id,
                 ts.sequence_number, ts.manifest_list, ts.summary, ts.schema_id, ts.timestamp_ms,
                 ts.first_row_id, ts.assigned_rows, ts.key_id
             FROM table_refs tr
             INNER JOIN table_snapshot ts ON ts.warehouse_id = tr.warehouse_id
                 AND ts.table_id = tr.table_id AND ts.snapshot_id = tr.snapshot_id
             WHERE tr.warehouse_id = ? AND tr.table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)"
        }
    };
    let mut snapshots: HashMap<Uuid, Vec<SnapshotParts>> = HashMap::new();
    for row in component_rows(snapshot_query, warehouse_id, &ids, conn).await? {
        snapshots
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(
                SnapshotParts::builder()
                    .snapshot_id(row.get("snapshot_id"))
                    .parent_snapshot_id(row.get("parent_snapshot_id"))
                    .sequence_number(row.get("sequence_number"))
                    .manifest_list(row.get("manifest_list"))
                    .summary(json_column(&row, "summary")?)
                    .schema_id(row.get("schema_id"))
                    .timestamp_ms(row.get("timestamp_ms"))
                    .first_row_id(row.get("first_row_id"))
                    .assigned_rows(row.get("assigned_rows"))
                    .key_id(row.get("key_id"))
                    .build(),
            );
    }

    let mut snapshot_log: HashMap<Uuid, Vec<SnapshotLog>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, snapshot_id, `timestamp` FROM table_snapshot_log
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         ORDER BY table_id, sequence_number",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        snapshot_log
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(SnapshotLog {
                snapshot_id: row.get("snapshot_id"),
                timestamp_ms: row.get("timestamp"),
            });
    }

    let mut metadata_log: HashMap<Uuid, Vec<MetadataLog>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, metadata_file, `timestamp` FROM table_metadata_log
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         ORDER BY table_id, sequence_number",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        metadata_log
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(MetadataLog {
                metadata_file: row.get("metadata_file"),
                timestamp_ms: row.get("timestamp"),
            });
    }

    let mut partition_statistics: HashMap<Uuid, Vec<PartitionStatisticsFile>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, snapshot_id, statistics_path, file_size_in_bytes
         FROM partition_statistics
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        partition_statistics
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(PartitionStatisticsFile {
                snapshot_id: row.get("snapshot_id"),
                statistics_path: row.get("statistics_path"),
                file_size_in_bytes: row.get("file_size_in_bytes"),
            });
    }

    let mut statistics: HashMap<Uuid, Vec<StatisticsFile>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, snapshot_id, statistics_path, file_size_in_bytes,
             file_footer_size_in_bytes, key_metadata, blob_metadata
         FROM table_statistics
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        statistics
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(StatisticsFile {
                snapshot_id: row.get("snapshot_id"),
                statistics_path: row.get("statistics_path"),
                file_size_in_bytes: row.get("file_size_in_bytes"),
                file_footer_size_in_bytes: row.get("file_footer_size_in_bytes"),
                key_metadata: row.get("key_metadata"),
                blob_metadata: json_column(&row, "blob_metadata")?,
            });
    }

    let mut encryption_keys: HashMap<Uuid, Vec<EncryptedKey>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, key_id, encrypted_key_metadata, encrypted_by_id, properties
         FROM table_encryption_keys
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        let properties = row
            .get::<Option<String>, _>("properties")
            .and_then(|p| serde_json::from_str::<HashMap<String, String>>(&p).ok())
            .unwrap_or_default();
        let key = EncryptedKey::builder()
            .key_id(row.get::<String, _>("key_id"))
            .encrypted_key_metadata(row.get::<Vec<u8>, _>("encrypted_key_metadata"))
            .properties(properties);
        let key = match row.get::<Option<String>, _>("encrypted_by_id") {
            Some(encrypted_by_id) => key.encrypted_by_id(encrypted_by_id).build(),
            None => key.build(),
        };
        encryption_keys
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(key);
    }

    let mut schema_rows: HashMap<Uuid, Vec<SchemaFieldRow>> = HashMap::new();
    for row in component_rows(
        "SELECT tabular_id, schema_id, field_id, parent_field_id, ordinal, name, required, doc,
             type_kind, type_params, initial_default, write_default, is_identifier
         FROM schema_field
         WHERE warehouse_id = ? AND tabular_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         ORDER BY tabular_id, schema_id, parent_field_id, ordinal",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        let optional_json = |column: &str| {
            row.get::<Option<String>, _>(column)
                .map(|value| json_from_db(&value))
                .transpose()
                .map_err(CatalogBackendError::new_unexpected)
        };
        schema_rows
            .entry(table_id_of(&row, "tabular_id"))
            .or_default()
            .push(SchemaFieldRow {
                schema_id: row.get("schema_id"),
                field_id: row.get("field_id"),
                parent_field_id: row.get("parent_field_id"),
                ordinal: row.get("ordinal"),
                name: row.get("name"),
                required: row.get("required"),
                doc: row.get("doc"),
                type_kind: row.get("type_kind"),
                type_params: optional_json("type_params")?,
                initial_default: optional_json("initial_default")?,
                write_default: optional_json("write_default")?,
                is_identifier: row.get("is_identifier"),
            });
    }

    // Every stored schema id, so that a schema without fields is kept.
    let mut schema_ids: HashMap<Uuid, Vec<i32>> = HashMap::new();
    for row in component_rows(
        "SELECT table_id, schema_id FROM table_schema
         WHERE warehouse_id = ? AND table_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
        warehouse_id,
        &ids,
        conn,
    )
    .await?
    {
        schema_ids
            .entry(table_id_of(&row, "table_id"))
            .or_default()
            .push(row.get("schema_id"));
    }

    base.iter()
        .map(|row| {
            let table_id = table_id_of(row, "table_id");
            let metadata_location = row
                .get::<Option<String>, _>("metadata_location")
                .as_deref()
                .map(lakekeeper_io::Location::from_str)
                .transpose()
                .map_err(InternalParseLocationError::from)?;
            let table_metadata = TableMetadataParts::builder()
                .warehouse_id(warehouse_id)
                .table_id(table_id.into())
                .fs_protocol(row.get("fs_protocol"))
                .fs_location(row.get("fs_location"))
                .format_version(format_version_from_db(row.get("table_format_version"))?)
                .last_sequence_number(row.get("last_sequence_number"))
                .last_column_id(row.get("last_column_id"))
                .last_updated_ms(row.get("last_updated_ms"))
                .last_partition_id(row.get("last_partition_id"))
                .next_row_id(row.get("next_row_id"))
                .current_schema_id(row.get("current_schema_id"))
                .default_partition_spec_id(row.get("default_partition_spec_id"))
                .partition_specs(partition_specs.remove(&table_id))
                .default_sort_order_id(row.get("default_sort_order_id"))
                .sort_orders(sort_orders.remove(&table_id))
                .properties(properties.remove(&table_id).unwrap_or_default())
                .snapshots(snapshots.remove(&table_id).unwrap_or_default())
                .snapshot_log(snapshot_log.remove(&table_id).unwrap_or_default())
                .metadata_log(metadata_log.remove(&table_id).unwrap_or_default())
                .refs(refs.remove(&table_id).unwrap_or_default())
                .partition_statistics(partition_statistics.remove(&table_id).unwrap_or_default())
                .statistics(statistics.remove(&table_id).unwrap_or_default())
                .encryption_keys(encryption_keys.remove(&table_id).unwrap_or_default())
                .build()
                .into_table_metadata(
                    schema_rows.remove(&table_id).unwrap_or_default(),
                    &schema_ids.remove(&table_id).unwrap_or_default(),
                )?;
            Ok(LoadTableResponse {
                table_id: table_id.into(),
                namespace_id: table_id_of(row, "namespace_id").into(),
                table_metadata,
                metadata_location,
                warehouse_version: row.get::<i64, _>("warehouse_version").into(),
            })
        })
        .collect()
}
