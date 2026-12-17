use std::str::FromStr;

use iceberg::{TableIdent, spec::TableMetadata};
use lakekeeper::{
    WarehouseId,
    service::{
        AuthZTableInfo as _, CatalogBackendError, CreateTableError, DatabaseIntegrityError,
        InternalBackendErrors, InternalParseLocationError, NamespaceId, StagedTableId,
        TableCreation, TableId, TableInfo, UnexpectedTabularInResponse,
    },
};
use lakekeeper_io::Location;
use sqlx::MySqlConnection;
use uuid::{Uuid, fmt::Hyphenated};

use super::{common, format_version_to_db, next_row_id_as_i64};
use crate::{
    dbutils::backend_error,
    tabular::{CreateTabular, TabularType, create_tabular},
};

pub(crate) async fn create_table(
    TableCreation {
        warehouse_id,
        namespace_id,
        table_ident,
        table_metadata,
        metadata_location,
    }: TableCreation<'_>,
    conn: &mut MySqlConnection,
) -> Result<(TableInfo, Option<StagedTableId>), CreateTableError> {
    let TableIdent { namespace: _, name } = table_ident;
    let location =
        Location::from_str(table_metadata.location()).map_err(InternalParseLocationError::from)?;

    let staged_table_id =
        maybe_delete_staged_tabular(warehouse_id, namespace_id, name, conn).await?;

    let tabular_info = create_tabular(
        CreateTabular {
            id: table_metadata.uuid(),
            name,
            namespace_id: *namespace_id,
            warehouse_id: *warehouse_id,
            typ: TabularType::Table,
            metadata_location,
            location: &location,
        },
        conn,
    )
    .await?;
    let Some(table_info) = tabular_info.into_table_info() else {
        return Err(UnexpectedTabularInResponse::new().into());
    };
    let table_id = table_info.table_id();

    insert_table(table_metadata, *warehouse_id, table_id, conn).await?;
    common::insert_schemas(table_metadata.schemas_iter(), conn, warehouse_id, table_id).await?;
    common::set_current_schema(
        table_metadata.current_schema_id(),
        conn,
        warehouse_id,
        table_id,
    )
    .await?;
    common::insert_partition_specs(
        table_metadata.partition_specs_iter(),
        conn,
        warehouse_id,
        table_id,
    )
    .await?;
    common::set_default_partition_spec(
        conn,
        warehouse_id,
        table_id,
        table_metadata.default_partition_spec().spec_id(),
    )
    .await?;
    common::insert_snapshots(warehouse_id, table_id, table_metadata.snapshots(), conn).await?;
    common::insert_snapshot_refs(warehouse_id, table_metadata, conn).await?;
    common::insert_snapshot_log(
        table_metadata.history().iter(),
        conn,
        warehouse_id,
        table_id,
    )
    .await?;
    common::insert_sort_orders(
        table_metadata.sort_orders_iter(),
        conn,
        warehouse_id,
        table_id,
    )
    .await?;
    common::set_default_sort_order(
        table_metadata.default_sort_order_id(),
        conn,
        warehouse_id,
        table_id,
    )
    .await?;
    common::set_table_properties(warehouse_id, table_id, table_metadata.properties(), conn).await?;
    common::insert_metadata_log(
        warehouse_id,
        table_id,
        table_metadata.metadata_log().iter().cloned(),
        conn,
    )
    .await?;
    common::insert_partition_statistics(
        warehouse_id,
        table_id,
        table_metadata.partition_statistics_iter(),
        conn,
    )
    .await?;
    common::insert_table_statistics(
        warehouse_id,
        table_id,
        table_metadata.statistics_iter(),
        conn,
    )
    .await?;
    common::insert_table_encryption_keys(
        warehouse_id,
        table_id,
        table_metadata.encryption_keys_iter(),
        conn,
    )
    .await?;

    Ok((table_info, staged_table_id))
}

/// Deletes a staged table of the same namespace and name, which a create overwrites, and returns
/// its id. Only `typ = 'table'`: a generic table also has no metadata location, and must block
/// the create.
async fn maybe_delete_staged_tabular(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    name: &String,
    conn: &mut MySqlConnection,
) -> Result<Option<StagedTableId>, CatalogBackendError> {
    let staged: Option<Hyphenated> = sqlx::query_scalar(
        "DELETE FROM tabular
         WHERE warehouse_id = ? AND namespace_id = ? AND name = ?
         AND metadata_location IS NULL AND typ = 'table'
         RETURNING tabular_id",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .bind(name)
    .fetch_all(conn)
    .await
    .map(crate::dbutils::first_row)
    .map_err(|e| backend_error(e).append_detail("Failed to find and delete staged table"))?;
    let staged = staged.map(|id| StagedTableId(TableId::from(id.into_uuid())));
    if staged.is_some() {
        tracing::debug!(
            "Overwriting staged tabular entry for table '{name}' within namespace_id: '{namespace_id}'",
        );
    }
    Ok(staged)
}

async fn insert_table(
    table_metadata: &TableMetadata,
    warehouse_id: Uuid,
    table_id: TableId,
    conn: &mut MySqlConnection,
) -> Result<(), InternalBackendErrors> {
    let next_row_id = next_row_id_as_i64(table_metadata.next_row_id())?;
    let inserted = sqlx::query(
        "INSERT INTO `table` (warehouse_id, table_id, table_format_version, last_column_id,
             last_sequence_number, last_updated_ms, last_partition_id, next_row_id)
         SELECT ?, ?, ?, ?, ?, ?, ?, ? FROM DUAL
         WHERE EXISTS (SELECT 1 FROM active_tables WHERE warehouse_id = ? AND table_id = ?)",
    )
    .bind(warehouse_id)
    .bind(*table_id)
    .bind(format_version_to_db(table_metadata.format_version()))
    .bind(table_metadata.last_column_id())
    .bind(table_metadata.last_sequence_number())
    .bind(table_metadata.last_updated_ms())
    .bind(table_metadata.last_partition_id())
    .bind(next_row_id)
    .bind(warehouse_id)
    .bind(*table_id)
    .execute(conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Failed to insert table"))?;
    if inserted.rows_affected() == 0 {
        return Err(
            CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
                "Table {table_id} is not an active table of warehouse {warehouse_id}"
            )))
            .into(),
        );
    }
    Ok(())
}
