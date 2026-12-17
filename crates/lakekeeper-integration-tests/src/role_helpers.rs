//! Role operations of the catalog store in the shapes the role tests use: each call runs on the
//! pool, in a transaction of its own that commits when the call succeeds.

use lakekeeper::{
    ProjectId,
    api::{iceberg::v1::PaginationQuery, management::v1::role::UpdateRoleSourceSystemRequest},
    service::{
        CatalogBackendError, CatalogCreateRoleRequest, CatalogListRolesByIdFilter, CatalogStore,
        CreateRoleError, ListRolesError, ListRolesResponse, OnRoleConflict, ReboundRole, Role,
        RoleId, RoleIdent, SearchRoleResponse, SearchRolesError, UpdateRoleError, WriteTransaction,
    },
};

use crate::{Backend, TestPool, test_state};

async fn write<T, E>(
    pool: &TestPool,
    f: impl for<'a> AsyncFnOnce(&'a mut WriteTransaction<Backend>) -> Result<T, E>,
) -> Result<T, E> {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query("SET LOCAL lakekeeper_test.unrecorded_write = on")
        .execute(&mut **transaction.transaction())
        .await
        .unwrap();
    let result = f(&mut transaction).await?;
    transaction.commit().await.unwrap();
    Ok(result)
}

/// # Errors
/// If the store fails.
pub async fn create_roles(
    project_id: &ProjectId,
    roles_to_create: Vec<CatalogCreateRoleRequest<'_>>,
    on_conflict: OnRoleConflict,
    pool: &TestPool,
) -> Result<Vec<Role>, CreateRoleError> {
    write(pool, async |t| {
        Backend::create_roles_impl(project_id, roles_to_create, on_conflict, t.transaction()).await
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn update_role(
    project_id: &ProjectId,
    role_id: RoleId,
    role_name: &str,
    description: Option<&str>,
    pool: &TestPool,
) -> Result<Role, UpdateRoleError> {
    write(pool, async |t| {
        Backend::update_role_impl(project_id, role_id, role_name, description, t.transaction())
            .await
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn update_role_source_system(
    project_id: &ProjectId,
    role_id: RoleId,
    request: &UpdateRoleSourceSystemRequest,
    pool: &TestPool,
) -> Result<ReboundRole, UpdateRoleError> {
    write(pool, async |t| {
        Backend::set_role_source_system_impl(project_id, role_id, request, t.transaction()).await
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn delete_roles(
    project_id: Option<&ProjectId>,
    filter: CatalogListRolesByIdFilter<'_>,
    pool: &TestPool,
) -> Result<Vec<RoleId>, CatalogBackendError> {
    write(pool, async |t| {
        Backend::delete_roles_impl(project_id, filter, t.transaction()).await
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn list_roles(
    project_id: Option<&ProjectId>,
    filter: CatalogListRolesByIdFilter<'_>,
    pagination: PaginationQuery,
    pool: &TestPool,
) -> Result<ListRolesResponse, ListRolesError> {
    Backend::list_roles_impl(project_id, filter, pagination, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn search_role(
    project_id: &ProjectId,
    search_term: &str,
    pool: &TestPool,
) -> Result<SearchRoleResponse, SearchRolesError> {
    Backend::search_role_impl(project_id, search_term, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn list_roles_by_idents_in_projects(
    project_ids: &[&ProjectId],
    idents: &[&RoleIdent],
    pool: &TestPool,
) -> Result<Vec<Role>, CatalogBackendError> {
    Backend::list_roles_by_idents_in_projects_impl(project_ids, idents, test_state(pool)).await
}
