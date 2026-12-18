//! Tabular, table and namespace operations of the catalog store in the shapes the table and view
//! tests use. Reads run on the pool; writes run in the transaction the caller passes.

use std::collections::HashMap;

use iceberg::TableIdent;
use lakekeeper::{
    WarehouseId,
    api::{
        iceberg::v1::{
            PaginatedMapping, PaginationQuery, namespace::NamespaceDropFlags,
            tables::LoadTableFilters,
        },
        management::v1::TabularType,
    },
    service::{
        CatalogNamespaceDropError, CatalogStore, CreateTableError, DropTabularError,
        GetTabularInfoByLocationError, GetTabularInfoError, ListTabularsError, LoadTableError,
        LoadTableResponse, MarkTabularAsDeletedError, NamespaceDropInfo, NamespaceId,
        ReadTransaction, RenameTabularError, ResolvedWarehouse, SetWarehouseStatusError,
        StagedTableId, TableCreation, TableId, TableInfo, TabularId, TabularIdentBorrowed,
        TabularListFlags, ViewOrTableDeletionInfo, ViewOrTableInfo, WarehouseStatus,
        WriteTransaction,
    },
};
use lakekeeper_io::Location;

use crate::{Backend, CatalogState, TestPool, test_state};

/// Lets the transaction write rows without recording cache changes.
async fn unrecorded(transaction: &mut WriteTransaction<Backend>) {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query("SET LOCAL lakekeeper_test.unrecorded_write = on")
        .execute(&mut **transaction.transaction())
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let _ = transaction;
}

/// # Errors
/// If the store fails.
pub async fn get_tabular_infos_by_idents(
    warehouse_id: WarehouseId,
    tabulars: &[TabularIdentBorrowed<'_>],
    list_flags: TabularListFlags,
    pool: &TestPool,
) -> Result<HashMap<TableIdent, ViewOrTableInfo>, GetTabularInfoError> {
    Backend::get_tabular_infos_by_ident_impl(warehouse_id, tabulars, list_flags, test_state(pool))
        .await
}

/// # Errors
/// If the store fails.
pub async fn get_tabular_infos_by_ids(
    warehouse_id: WarehouseId,
    tabulars: &[TabularId],
    list_flags: TabularListFlags,
    pool: &TestPool,
) -> Result<Vec<ViewOrTableInfo>, GetTabularInfoError> {
    Backend::get_tabular_infos_by_id_impl(warehouse_id, tabulars, list_flags, test_state(pool))
        .await
}

/// # Errors
/// If the store fails.
pub async fn get_tabular_infos_by_s3_location(
    warehouse_id: WarehouseId,
    location: &Location,
    list_flags: TabularListFlags,
    state: CatalogState,
) -> Result<Option<ViewOrTableInfo>, GetTabularInfoByLocationError> {
    Backend::get_tabular_infos_by_s3_location_impl(warehouse_id, location, list_flags, state).await
}

/// # Errors
/// If the store fails.
pub async fn list_tabulars(
    warehouse_id: WarehouseId,
    namespace_id: Option<NamespaceId>,
    list_flags: TabularListFlags,
    pool: &TestPool,
    typ: Option<TabularType>,
    pagination_query: PaginationQuery,
) -> Result<PaginatedMapping<TabularId, ViewOrTableDeletionInfo>, ListTabularsError> {
    let mut transaction = ReadTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    Backend::list_tabulars_impl(
        warehouse_id,
        namespace_id,
        list_flags,
        transaction.transaction(),
        typ,
        pagination_query,
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn create_table_in(
    table_creation: TableCreation<'_>,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<(TableInfo, Option<StagedTableId>), CreateTableError> {
    unrecorded(transaction).await;
    Backend::create_table_impl(table_creation, transaction.transaction()).await
}

/// # Errors
/// If the store fails.
pub async fn load_tables(
    warehouse_id: WarehouseId,
    tables: impl IntoIterator<Item = TableId> + Send,
    include_deleted: bool,
    filters: &LoadTableFilters,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<Vec<LoadTableResponse>, LoadTableError> {
    Backend::load_tables_impl(
        warehouse_id,
        tables,
        include_deleted,
        filters,
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn rename_tabular(
    warehouse_id: WarehouseId,
    source_id: TabularId,
    source_namespace_id: NamespaceId,
    destination_namespace_id: NamespaceId,
    source_ident: &TableIdent,
    destination_ident: &TableIdent,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<ViewOrTableInfo, RenameTabularError> {
    unrecorded(transaction).await;
    Backend::rename_tabular_impl(
        warehouse_id,
        source_id,
        source_namespace_id,
        destination_namespace_id,
        source_ident,
        destination_ident,
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn mark_tabular_as_deleted(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    force: bool,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<ViewOrTableInfo, MarkTabularAsDeletedError> {
    unrecorded(transaction).await;
    Backend::mark_tabular_as_deleted_impl(
        warehouse_id,
        tabular_id,
        force,
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn drop_tabular(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    force: bool,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<Location, DropTabularError> {
    unrecorded(transaction).await;
    Backend::drop_tabular_impl(warehouse_id, tabular_id, force, transaction.transaction()).await
}

/// # Errors
/// If the store fails.
pub async fn set_warehouse_status(
    warehouse_id: WarehouseId,
    status: WarehouseStatus,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<ResolvedWarehouse, SetWarehouseStatusError> {
    unrecorded(transaction).await;
    Backend::set_warehouse_status_impl(warehouse_id, status, transaction.transaction()).await
}

/// # Errors
/// If the store fails.
pub async fn drop_namespace_in(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    flags: NamespaceDropFlags,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<NamespaceDropInfo, CatalogNamespaceDropError> {
    unrecorded(transaction).await;
    Backend::drop_namespace_impl(warehouse_id, namespace_id, flags, transaction.transaction()).await
}

/// # Errors
/// If the store fails.
pub async fn set_tabular_protected(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    protect: bool,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<ViewOrTableInfo, lakekeeper::service::SetTabularProtectionError> {
    unrecorded(transaction).await;
    Backend::set_tabular_protected_impl(
        warehouse_id,
        tabular_id,
        protect,
        transaction.transaction(),
    )
    .await
}

async fn namespace_ident_of(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    transaction: &mut WriteTransaction<Backend>,
) -> iceberg::NamespaceIdent {
    use lakekeeper::service::CatalogNamespaceOps as _;
    Backend::get_namespaces_by_id(warehouse_id, &[namespace_id], transaction.transaction())
        .await
        .unwrap()
        .remove(&namespace_id)
        .expect("the namespace exists")
        .namespace_ident()
        .clone()
}

/// # Errors
/// If the store fails.
pub async fn create_view_in(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    metadata_location: &Location,
    transaction: &mut WriteTransaction<Backend>,
    name: &str,
    metadata: &iceberg::spec::ViewMetadata,
) -> Result<lakekeeper::service::ViewInfo, lakekeeper::service::CreateViewError> {
    unrecorded(transaction).await;
    let namespace = namespace_ident_of(warehouse_id, namespace_id, transaction).await;
    Backend::create_view_impl(
        warehouse_id,
        namespace_id,
        &TableIdent::new(namespace, name.to_string()),
        metadata,
        metadata_location,
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn load_view_in(
    warehouse_id: WarehouseId,
    view_id: lakekeeper::service::ViewId,
    include_deleted: bool,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<lakekeeper::service::CatalogView, lakekeeper::service::LoadViewError> {
    Backend::load_view_impl(
        warehouse_id,
        view_id,
        include_deleted,
        transaction.transaction(),
    )
    .await
}

/// Commits `metadata` at `metadata_location` over the view recorded at `previous_metadata_location`.
///
/// # Errors
/// If the store fails.
pub async fn commit_existing_view(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    metadata_location: &Location,
    previous_metadata_location: &Location,
    transaction: &mut WriteTransaction<Backend>,
    metadata: &iceberg::spec::ViewMetadata,
) -> Result<lakekeeper::service::ViewInfo, lakekeeper::service::CommitViewError> {
    use lakekeeper::service::{CatalogView, ViewCommit, WarehouseVersion};
    unrecorded(transaction).await;
    let view = |metadata_location: &Location| CatalogView {
        metadata_location: metadata_location.clone(),
        metadata: std::sync::Arc::new(metadata.clone()),
        location: metadata.location().parse().unwrap(),
        warehouse_version: WarehouseVersion::new(0),
    };
    let (previous_view, new_view) = (view(previous_metadata_location), view(metadata_location));
    Backend::commit_view_impl(
        ViewCommit {
            namespace_id,
            warehouse_id,
            previous_view: &previous_view,
            new_view: &new_view,
        },
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn commit_table_transaction_in(
    warehouse_id: WarehouseId,
    commits: impl IntoIterator<Item = lakekeeper::service::TableCommit> + Send,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<Vec<TableInfo>, lakekeeper::service::CommitTableTransactionError> {
    unrecorded(transaction).await;
    Backend::commit_table_transaction_impl(warehouse_id, commits, transaction.transaction()).await
}

/// # Errors
/// If the store fails.
pub async fn create_generic_table_in(
    creation: lakekeeper::service::GenericTableCreation,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<lakekeeper::service::GenericTableInfo, lakekeeper::service::CreateGenericTableError> {
    unrecorded(transaction).await;
    Backend::create_generic_table_impl(creation, transaction.transaction()).await
}

/// # Errors
/// If the store fails.
pub async fn load_generic_table_in(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    table_name: &str,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<lakekeeper::service::GenericTableInfo, lakekeeper::service::LoadGenericTableError> {
    Backend::load_generic_table_impl(
        warehouse_id,
        namespace_id,
        table_name,
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn list_generic_tables_in(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    namespace_ident: &iceberg::NamespaceIdent,
    page_size: Option<i64>,
    page_token: Option<&str>,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<
    (
        Vec<lakekeeper::service::GenericTableListEntry>,
        Option<String>,
    ),
    lakekeeper::service::ListGenericTablesError,
> {
    let page = Backend::list_generic_tables_impl(
        warehouse_id,
        namespace_id,
        namespace_ident,
        page_size,
        page_token,
        transaction.transaction(),
    )
    .await?;
    let next_token = page.next_token().map(str::to_owned);
    Ok((
        page.into_iter().map(|(_, entry)| entry).collect(),
        next_token,
    ))
}

/// # Errors
/// If the store fails.
pub async fn drop_generic_table_in(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    table_name: &str,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<lakekeeper::service::GenericTableId, lakekeeper::service::DropGenericTableError> {
    unrecorded(transaction).await;
    Backend::drop_generic_table_impl(
        warehouse_id,
        namespace_id,
        table_name,
        transaction.transaction(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn clear_tabular_deleted_at(
    tabular_ids: &[TabularId],
    warehouse_id: WarehouseId,
    transaction: &mut WriteTransaction<Backend>,
) -> Result<Vec<ViewOrTableDeletionInfo>, lakekeeper::service::ClearTabularDeletedAtError> {
    unrecorded(transaction).await;
    Backend::clear_tabular_deleted_at_impl(tabular_ids, warehouse_id, transaction.transaction())
        .await
}
