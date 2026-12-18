//! Assembly of [`TableMetadata`] from the components a catalog backend stores separately.

use std::{collections::HashMap, sync::Arc};

use iceberg::spec::{
    EncryptedKey, FormatVersion, MAIN_BRANCH, MetadataLog, PartitionSpec, PartitionStatisticsFile,
    Schema, Snapshot, SnapshotLog, SnapshotReference, SnapshotRetention, SortOrder, StatisticsFile,
    StructType, Summary,
};
use iceberg_ext::spec::TableMetadata;
use lakekeeper::{
    WarehouseId,
    service::{
        ConversionError, InternalParseLocationError, InternalTableMetadataBuildFailed,
        LoadTableError, RequiredTableComponentMissing, TableId, storage::join_location,
    },
};

use crate::normalized_schema::{SchemaFieldRow, assemble_schemas};

pub fn next_row_id_as_i64(next_row_id: u64) -> Result<i64, ConversionError> {
    i64::try_from(next_row_id).map_err(|e| {
        ConversionError::new(
            format!("Next row id is {next_row_id} but must be between 0 and i64::MAX"),
            e,
        )
    })
}

pub fn next_row_id_as_u64(next_row_id: i64) -> Result<u64, ConversionError> {
    u64::try_from(next_row_id).map_err(|e| {
        ConversionError::new(
            format!("Error converting next_row_id to u64. Got: {next_row_id}"),
            e,
        )
    })
}

pub fn first_row_id_as_i64(first_row_id: u64) -> Result<i64, ConversionError> {
    i64::try_from(first_row_id).map_err(|e| {
        ConversionError::new(
            format!("Snapshot first_row_id is {first_row_id} but must be between 0 and i64::MAX"),
            e,
        )
    })
}

pub fn assigned_rows_as_i64(assigned_rows: u64) -> Result<i64, ConversionError> {
    i64::try_from(assigned_rows).map_err(|e| {
        ConversionError::new(
            format!(
                "Snapshot assigned_rows (added_rows) is {assigned_rows} but must be between 0 and i64::MAX"
            ),
            e,
        )
    })
}

pub fn first_row_id_as_u64(first_row_id: i64) -> Result<u64, ConversionError> {
    u64::try_from(first_row_id).map_err(|e| {
        ConversionError::new(
            format!("Snapshot first_row_id is {first_row_id} but must be between 0 and u64::MAX"),
            e,
        )
    })
}

pub fn assigned_rows_as_u64(assigned_rows: i64) -> Result<u64, ConversionError> {
    u64::try_from(assigned_rows).map_err(|e| {
        ConversionError::new(
            format!(
                "Snapshot assigned_rows (added_rows) is {assigned_rows} but must be between 0 and u64::MAX"
            ),
            e,
        )
    })
}

/// One stored snapshot.
#[derive(Debug, typed_builder::TypedBuilder)]
pub struct SnapshotParts {
    pub snapshot_id: i64,
    pub parent_snapshot_id: Option<i64>,
    pub sequence_number: i64,
    pub manifest_list: String,
    pub summary: Summary,
    pub schema_id: Option<i32>,
    pub timestamp_ms: i64,
    pub first_row_id: Option<i64>,
    pub assigned_rows: Option<i64>,
    pub key_id: Option<String>,
}

/// The stored components of one table. A component that is required but `None` fails the
/// assembly with [`RequiredTableComponentMissing`].
#[derive(Debug, typed_builder::TypedBuilder)]
pub struct TableMetadataParts {
    pub warehouse_id: WarehouseId,
    pub table_id: TableId,
    pub fs_protocol: String,
    pub fs_location: String,
    pub format_version: FormatVersion,
    pub last_sequence_number: i64,
    pub last_column_id: i32,
    pub last_updated_ms: i64,
    pub last_partition_id: i32,
    pub next_row_id: i64,
    pub current_schema_id: Option<i32>,
    pub default_partition_spec_id: Option<i32>,
    pub partition_specs: Option<Vec<(i32, PartitionSpec)>>,
    pub default_sort_order_id: Option<i64>,
    pub sort_orders: Option<Vec<(i64, SortOrder)>>,
    pub properties: HashMap<String, String>,
    pub snapshots: Vec<SnapshotParts>,
    /// In log order.
    pub snapshot_log: Vec<SnapshotLog>,
    /// In log order.
    pub metadata_log: Vec<MetadataLog>,
    pub refs: Vec<(String, i64, SnapshotRetention)>,
    pub partition_statistics: Vec<PartitionStatisticsFile>,
    pub statistics: Vec<StatisticsFile>,
    pub encryption_keys: Vec<EncryptedKey>,
}

impl SnapshotParts {
    /// The snapshot and its id.
    fn into_snapshot(self) -> Result<(i64, Arc<Snapshot>), LoadTableError> {
        let builder = Snapshot::builder()
            .with_manifest_list(self.manifest_list)
            .with_parent_snapshot_id(self.parent_snapshot_id)
            .with_sequence_number(self.sequence_number)
            .with_snapshot_id(self.snapshot_id)
            .with_summary(self.summary)
            .with_timestamp_ms(self.timestamp_ms)
            .with_encryption_key_id(self.key_id);
        let row_range = match (self.first_row_id, self.assigned_rows) {
            (Some(first_row_id), Some(assigned_rows)) => Some((
                first_row_id_as_u64(first_row_id)?,
                assigned_rows_as_u64(assigned_rows)?,
            )),
            _ => None,
        };
        let built = match (self.schema_id, row_range) {
            (Some(sid), Some(rr)) => builder
                .with_schema_id(sid)
                .with_row_range(rr.0, rr.1)
                .build(),
            (Some(sid), None) => builder.with_schema_id(sid).build(),
            (None, Some(rr)) => builder.with_row_range(rr.0, rr.1).build(),
            (None, None) => builder.build(),
        };
        Ok((self.snapshot_id, Arc::new(built)))
    }
}

/// `items` by the key `key` gives each.
fn index_by<K: std::hash::Hash + Eq, T>(items: Vec<T>, key: impl Fn(&T) -> K) -> HashMap<K, T> {
    items.into_iter().map(|item| (key(&item), item)).collect()
}

/// The references by name.
fn snapshot_references(
    refs: Vec<(String, i64, SnapshotRetention)>,
) -> HashMap<String, SnapshotReference> {
    refs.into_iter()
        .map(|(name, snapshot_id, retention)| {
            (
                name,
                SnapshotReference {
                    snapshot_id,
                    retention,
                },
            )
        })
        .collect()
}

/// The partition type of the default spec under the current schema. A current schema without
/// fields means lost `schema_field` rows: a table without columns is unusable. Older schemas
/// without fields are kept.
fn default_partition_type(
    warehouse_id: WarehouseId,
    table_id: TableId,
    schemas: &HashMap<i32, Arc<Schema>>,
    current_schema_id: i32,
    default_spec: &PartitionSpec,
) -> Result<StructType, LoadTableError> {
    let current_schema = schemas.get(&current_schema_id).ok_or_else(|| {
        RequiredTableComponentMissing::new(warehouse_id, table_id).append_detail(format!(
            "No schema exists with the current schema id {current_schema_id} in DB."
        ))
    })?;
    if current_schema.as_struct().fields().is_empty() {
        return Err(RequiredTableComponentMissing::new(warehouse_id, table_id)
            .append_detail(format!(
                "Current schema {current_schema_id} has no fields (schema_field rows missing)."
            ))
            .into());
    }
    Ok(default_spec.partition_type(current_schema).map_err(|e| {
        RequiredTableComponentMissing::new(warehouse_id, table_id).append_detail(format!(
            "Error re-creating default partition type after DB load: {e}"
        ))
    })?)
}

impl TableMetadataParts {
    /// Assembles the metadata. The schemas come from `schema_rows`; `expected_schema_ids` are the
    /// ids of every stored schema, so that a schema without fields is kept.
    pub fn into_table_metadata(
        self,
        schema_rows: Vec<SchemaFieldRow>,
        expected_schema_ids: &[i32],
    ) -> Result<TableMetadata, LoadTableError> {
        let warehouse_id = self.warehouse_id;
        let table_id = self.table_id;
        let missing = |component: &str| {
            RequiredTableComponentMissing::new(warehouse_id, table_id)
                .append_detail(format!("Missing required component: {component}"))
        };

        let schemas = assemble_schemas(schema_rows, expected_schema_ids).map_err(|e| {
            RequiredTableComponentMissing::new(warehouse_id, table_id).append_detail(format!(
                "Failed to assemble schemas from schema_field rows: {e}"
            ))
        })?;

        let partition_specs = index_by(
            self.partition_specs
                .ok_or_else(|| missing("Partition Specs"))?,
            |(id, _)| *id,
        )
        .into_iter()
        .map(|(id, (_, spec))| (id, Arc::new(spec)))
        .collect::<HashMap<_, _>>();
        let default_partition_spec_id = self
            .default_partition_spec_id
            .ok_or_else(|| missing("Default Partition Spec ID"))?;
        let default_spec = partition_specs
            .get(&default_partition_spec_id)
            .ok_or_else(|| {
                RequiredTableComponentMissing::new(warehouse_id, table_id).append_detail(format!(
                    "Default partition spec id {default_partition_spec_id} not found in loaded partition specs"
                ))
            })?
            .clone();
        let current_schema_id = self
            .current_schema_id
            .ok_or_else(|| missing("Current Schema ID"))?;
        let default_partition_type = default_partition_type(
            warehouse_id,
            table_id,
            &schemas,
            current_schema_id,
            &default_spec,
        )?;

        let snapshots = self
            .snapshots
            .into_iter()
            .map(SnapshotParts::into_snapshot)
            .collect::<Result<HashMap<_, _>, LoadTableError>>()?;
        let sort_orders = index_by(
            self.sort_orders.ok_or_else(|| missing("Sort Orders"))?,
            |(id, _)| *id,
        )
        .into_iter()
        .map(|(id, (_, order))| (id, Arc::new(order)))
        .collect::<HashMap<_, _>>();
        let refs = snapshot_references(self.refs);
        let current_snapshot_id = refs.get(MAIN_BRANCH).map(|s| s.snapshot_id);
        let partition_statistics = index_by(self.partition_statistics, |stat| stat.snapshot_id);
        let statistics = index_by(self.statistics, |stat| stat.snapshot_id);
        let encryption_keys = index_by(self.encryption_keys, |key| key.key_id().to_string());

        let next_row_id = next_row_id_as_u64(self.next_row_id)?;
        let table_location = join_location(&self.fs_protocol, &self.fs_location)
            .map_err(InternalParseLocationError::from)?
            .to_string();
        let mut table_metadata = TableMetadata::builder()
            .format_version(self.format_version)
            .table_uuid(*table_id)
            .location(table_location)
            .last_sequence_number(self.last_sequence_number)
            .last_updated_ms(self.last_updated_ms)
            .last_column_id(self.last_column_id)
            .schemas(schemas)
            .current_schema_id(current_schema_id)
            .partition_specs(partition_specs)
            .default_spec(default_spec)
            .default_partition_type(default_partition_type)
            .last_partition_id(self.last_partition_id)
            .properties(self.properties)
            .current_snapshot_id(current_snapshot_id)
            .snapshots(snapshots)
            .snapshot_log(self.snapshot_log)
            .metadata_log(self.metadata_log)
            .sort_orders(sort_orders)
            .default_sort_order_id(
                self.default_sort_order_id
                    .ok_or_else(|| missing("Default Sort Order ID"))?,
            )
            .refs(refs)
            .partition_statistics(partition_statistics)
            .statistics(statistics)
            .encryption_keys(encryption_keys)
            .next_row_id(next_row_id)
            .build_unchecked();

        table_metadata.try_normalize().map_err(|e| {
            InternalTableMetadataBuildFailed::new(warehouse_id, table_id).append_detail(format!(
                "Failed to normalize table metadata after DB load: {e}"
            ))
        })?;
        Ok(table_metadata)
    }
}
