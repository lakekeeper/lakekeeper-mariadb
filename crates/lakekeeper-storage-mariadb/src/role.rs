use std::sync::Arc;

use lakekeeper::{
    CONFIG, ProjectId,
    api::{iceberg::v1::PaginationQuery, management::v1::role::UpdateRoleSourceSystemRequest},
    service::{
        CatalogBackendError, CatalogCreateRoleRequest, CatalogListRolesByIdFilter, CreateRoleError,
        DatabaseIntegrityError, DeleteRoleError, ListRolesError, ListRolesResponse, OnRoleConflict,
        ProjectIdNotFoundError, ReboundRole, Role, RoleId, RoleIdNotFoundInProject, RoleIdent,
        RoleNameAlreadyExists, RoleSourceIdConflict, RoleVersion, SearchRoleResponse,
        SearchRolesError, UpdateRoleError,
    },
};
use sqlx::{AssertSqlSafe, MySql, MySqlConnection, QueryBuilder, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

use crate::{
    dbutils::{backend_error, constraint},
    pagination::{PaginateToken, V1PaginateToken},
};

pub(crate) const ROLE_COLUMNS: &str =
    "id, name, description, project_id, provider_id, source_id, created_at, updated_at, version";

pub(crate) fn role_from_row(row: &MySqlRow) -> Role {
    Role {
        id: RoleId::new(row.get::<Hyphenated, _>("id").into_uuid()),
        name: row.get("name"),
        description: row.get("description"),
        project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
        ident: Arc::new(RoleIdent::from_db_unchecked(
            row.get::<String, _>("provider_id"),
            row.get::<String, _>("source_id"),
        )),
        created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
        updated_at: row
            .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
            .map(|t| t.and_utc()),
        version: RoleVersion::from(row.get::<i64, _>("version")),
    }
}

fn create_role_error(e: sqlx::Error, project_id: &ProjectId) -> CreateRoleError {
    match e.as_database_error() {
        Some(db) if db.is_foreign_key_violation() => {
            ProjectIdNotFoundError::new(project_id.clone()).into()
        }
        _ => match role_conflict(&e) {
            Some(RoleConflict::Ident) => RoleSourceIdConflict::new().into(),
            Some(RoleConflict::Name) => RoleNameAlreadyExists::new().into(),
            None => backend_error(e).into(),
        },
    }
}

fn update_role_error(e: sqlx::Error) -> UpdateRoleError {
    match role_conflict(&e) {
        Some(RoleConflict::Ident) => RoleSourceIdConflict::new().into(),
        Some(RoleConflict::Name) => RoleNameAlreadyExists::new().into(),
        None => backend_error(e).into(),
    }
}

enum RoleConflict {
    Ident,
    Name,
}

fn role_conflict(e: &sqlx::Error) -> Option<RoleConflict> {
    if !e.as_database_error()?.is_unique_violation() {
        return None;
    }
    match constraint(e) {
        Some("unique_role_provider_source_in_project") => Some(RoleConflict::Ident),
        Some("unique_role_name_in_project") => Some(RoleConflict::Name),
        _ => None,
    }
}

async fn read_role(role_id: Uuid, conn: &mut MySqlConnection) -> Result<Option<Role>, sqlx::Error> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {ROLE_COLUMNS} FROM role WHERE id = ?"
    )))
    .bind(role_id)
    .fetch_optional(conn)
    .await?;
    Ok(row.as_ref().map(role_from_row))
}

/// Creates the roles. With [`OnRoleConflict::UpdateMetadata`], a role whose provider and source
/// id exist in the project gets the requested name and description instead; it is returned only
/// if that changed it.
/// The role with the ident in the project, locked: id, name and description.
///
/// Every lock on a role is taken on its primary key. A lock through the unique index on the
/// ident would take the index entry first and the row second, while a delete or an update by id
/// takes the row first and the entry second: two such transactions wait for each other.
pub(crate) async fn lock_role_by_ident(
    project_id: &str,
    provider_id: &str,
    source_id: &str,
    conn: &mut MySqlConnection,
) -> Result<Option<sqlx::mysql::MySqlRow>, sqlx::Error> {
    let id: Option<Hyphenated> = sqlx::query_scalar(
        "SELECT id FROM role WHERE project_id = ? AND provider_id = ? AND source_id = ?",
    )
    .bind(project_id)
    .bind(provider_id)
    .bind(source_id)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(id) = id else {
        return Ok(None);
    };
    // Gone or renamed since the read: the role no longer has this ident.
    sqlx::query(
        "SELECT id, name, description FROM role
         WHERE id = ? AND project_id = ? AND provider_id = ? AND source_id = ?
         FOR UPDATE",
    )
    .bind(id.into_uuid())
    .bind(project_id)
    .bind(provider_id)
    .bind(source_id)
    .fetch_optional(conn)
    .await
}

pub(crate) async fn create_roles(
    project_id: &ProjectId,
    roles_to_create: Vec<CatalogCreateRoleRequest<'_>>,
    on_conflict: OnRoleConflict,
    conn: &mut MySqlConnection,
) -> Result<Vec<Role>, CreateRoleError> {
    let mut roles = Vec::with_capacity(roles_to_create.len());
    for CatalogCreateRoleRequest {
        role_id,
        role_name,
        description,
        source_id,
        provider_id,
    } in roles_to_create
    {
        let ident = (
            project_id.as_str(),
            provider_id.as_str(),
            source_id.as_str(),
        );
        let mut existing = match on_conflict {
            OnRoleConflict::Fail => None,
            OnRoleConflict::UpdateMetadata => {
                lock_role_by_ident(ident.0, ident.1, ident.2, &mut *conn)
                    .await
                    .map_err(backend_error)?
            }
        };
        if existing.is_none() {
            let inserted = sqlx::query(
                "INSERT INTO role (id, name, description, source_id, provider_id, project_id)
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(*role_id)
            .bind(role_name)
            .bind(description)
            .bind(source_id.as_str())
            .bind(provider_id.as_str())
            .bind(project_id.as_str())
            .execute(&mut *conn)
            .await;
            match inserted {
                Ok(_) => {}
                // Another transaction created the role between the lookup and the insert and
                // has committed by now (the insert waited for it). Its row is the existing one.
                Err(e)
                    if on_conflict == OnRoleConflict::UpdateMetadata
                        && e.as_database_error()
                            .is_some_and(|d| d.is_unique_violation()) =>
                {
                    existing = lock_role_by_ident(ident.0, ident.1, ident.2, &mut *conn)
                        .await
                        .map_err(backend_error)?;
                    if existing.is_none() {
                        return Err(create_role_error(e, project_id));
                    }
                }
                Err(e) => return Err(create_role_error(e, project_id)),
            }
        }
        let id = match existing {
            Some(existing) => {
                if existing.get::<String, _>("name") == role_name
                    && existing.get::<Option<String>, _>("description").as_deref() == description
                {
                    continue;
                }
                let id = existing.get::<Hyphenated, _>("id").into_uuid();
                sqlx::query("UPDATE role SET name = ?, description = ? WHERE id = ?")
                    .bind(role_name)
                    .bind(description)
                    .bind(id)
                    .execute(&mut *conn)
                    .await
                    .map_err(|e| create_role_error(e, project_id))?;
                id
            }
            None => *role_id,
        };
        roles.push(
            read_role(id, conn)
                .await
                .map_err(backend_error)?
                .ok_or_else(|| {
                    CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(
                        "Written role not found",
                    ))
                })?,
        );
    }
    Ok(roles)
}

pub(crate) async fn update_role(
    project_id: &ProjectId,
    role_id: RoleId,
    role_name: &str,
    description: Option<&str>,
    conn: &mut MySqlConnection,
) -> Result<Role, UpdateRoleError> {
    sqlx::query("UPDATE role SET name = ?, description = ? WHERE id = ? AND project_id = ?")
        .bind(role_name)
        .bind(description)
        .bind(*role_id)
        .bind(project_id.as_str())
        .execute(&mut *conn)
        .await
        .map_err(update_role_error)?;
    read_role(*role_id, conn)
        .await
        .map_err(backend_error)?
        .filter(|role| *role.project_id == *project_id)
        .ok_or_else(|| RoleIdNotFoundInProject::new(role_id, Arc::new(project_id.clone())).into())
}

/// Rebinds the role to another provider and source id, returning the ident it replaced.
pub(crate) async fn update_role_source_system(
    project_id: &ProjectId,
    role_id: RoleId,
    request: &UpdateRoleSourceSystemRequest,
    conn: &mut MySqlConnection,
) -> Result<ReboundRole, UpdateRoleError> {
    let UpdateRoleSourceSystemRequest {
        source_id,
        provider_id,
    } = request;
    let not_found = || RoleIdNotFoundInProject::new(role_id, Arc::new(project_id.clone()));
    // Locked, so the ident read is the one the update replaces.
    let previous = sqlx::query(
        "SELECT provider_id, source_id FROM role WHERE id = ? AND project_id = ? FOR UPDATE",
    )
    .bind(*role_id)
    .bind(project_id.as_str())
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(not_found)?;
    sqlx::query("UPDATE role SET source_id = ?, provider_id = ? WHERE id = ?")
        .bind(source_id.as_str())
        .bind(provider_id.as_str())
        .bind(*role_id)
        .execute(&mut *conn)
        .await
        .map_err(update_role_error)?;
    let role = read_role(*role_id, conn)
        .await
        .map_err(backend_error)?
        .ok_or_else(not_found)?;
    Ok(ReboundRole {
        previous_ident: RoleIdent::from_db_unchecked(
            previous.get::<String, _>("provider_id"),
            previous.get::<String, _>("source_id"),
        ),
        role,
    })
}

/// Up to 10 roles of the project: the one with the id, then with the source id, then those whose
/// name contains the term (ignoring case, earliest match first), then the others by name.
pub(crate) async fn search_role(
    project_id: &ProjectId,
    search_term: &str,
    conn: &mut MySqlConnection,
) -> Result<SearchRoleResponse, SearchRolesError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {ROLE_COLUMNS} FROM role
         WHERE project_id = ?
         ORDER BY
             CASE WHEN CAST(id AS CHAR) = ? THEN 1 WHEN source_id = ? THEN 2 ELSE 3 END,
             LOCATE(? COLLATE utf8mb4_uca1400_as_ci, name COLLATE utf8mb4_uca1400_as_ci) = 0,
             LOCATE(? COLLATE utf8mb4_uca1400_as_ci, name COLLATE utf8mb4_uca1400_as_ci),
             CHAR_LENGTH(name), name
         LIMIT 10"
    )))
    .bind(project_id.as_str())
    .bind(search_term)
    .bind(search_term)
    .bind(search_term)
    .bind(search_term)
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    Ok(SearchRoleResponse {
        roles: rows
            .iter()
            .map(|row| Arc::new(role_from_row(row)))
            .collect(),
    })
}

/// Pushes `AND <column> IN (...)` for a filter, or nothing without one. An empty filter matches
/// nothing.
fn push_in_filter<T>(query: &mut QueryBuilder<MySql>, column: &str, values: Option<Vec<T>>)
where
    T: for<'q> sqlx::Encode<'q, MySql> + sqlx::Type<MySql> + Send + 'static,
{
    let Some(values) = values else {
        return;
    };
    if values.is_empty() {
        query.push(" AND FALSE");
        return;
    }
    query.push(format!(" AND {column} IN ("));
    let mut separated = query.separated(", ");
    for value in values {
        separated.push_bind(value);
    }
    query.push(")");
}

fn push_role_filter(
    query: &mut QueryBuilder<MySql>,
    project_id: Option<&ProjectId>,
    filter: CatalogListRolesByIdFilter<'_>,
) {
    let CatalogListRolesByIdFilter {
        role_ids,
        source_ids,
        provider_ids,
    } = filter;
    query.push(" WHERE TRUE");
    if let Some(project_id) = project_id {
        query
            .push(" AND project_id = ")
            .push_bind(project_id.to_string());
    }
    push_in_filter(
        query,
        "id",
        role_ids.map(|ids| ids.iter().map(|r| **r).collect::<Vec<Uuid>>()),
    );
    push_in_filter(
        query,
        "source_id",
        source_ids.map(|ids| {
            ids.iter()
                .map(|i| i.as_str().to_string())
                .collect::<Vec<_>>()
        }),
    );
    push_in_filter(
        query,
        "provider_id",
        provider_ids.map(|ids| {
            ids.iter()
                .map(|i| i.as_str().to_string())
                .collect::<Vec<_>>()
        }),
    );
}

pub(crate) async fn list_roles(
    project_id: Option<&ProjectId>,
    filter: CatalogListRolesByIdFilter<'_>,
    PaginationQuery {
        page_size,
        page_token,
    }: PaginationQuery,
    conn: &mut MySqlConnection,
) -> Result<ListRolesResponse, ListRolesError> {
    let page_size = CONFIG.page_size_or_pagination_default(page_size);
    let token: Option<PaginateToken<Uuid>> = page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;
    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();

    let mut query = QueryBuilder::<MySql>::new(format!("SELECT {ROLE_COLUMNS} FROM role"));
    push_role_filter(&mut query, project_id, filter);
    if let (Some(ts), Some(id)) = (token_ts, token_id) {
        let ts = ts.naive_utc();
        query.push(" AND (created_at > ").push_bind(ts);
        query.push(" OR (created_at = ").push_bind(ts);
        query.push(" AND id > ").push_bind(*id).push("))");
    }
    query
        .push(" ORDER BY created_at, id LIMIT ")
        .push_bind(page_size);
    let roles: Vec<Arc<Role>> = query
        .build()
        .fetch_all(conn)
        .await
        .map_err(backend_error)?
        .iter()
        .map(|row| Arc::new(role_from_row(row)))
        .collect();
    let next_page_token = roles.last().map(|r| {
        PaginateToken::V1(V1PaginateToken::<Uuid> {
            created_at: r.created_at,
            id: r.id.into(),
        })
        .to_string()
    });
    Ok(ListRolesResponse {
        roles,
        next_page_token,
    })
}

/// Locks the role row for the rest of the transaction and counts its grants. The lock conflicts
/// with the shared lock a foreign-key check takes, so a concurrent assignment or grant for the
/// role waits; the count, a separate statement after the lock, sees every grant committed
/// meanwhile.
pub(crate) async fn lock_role_and_count_grants(
    project_id: &ProjectId,
    role_id: RoleId,
    conn: &mut MySqlConnection,
) -> Result<u64, DeleteRoleError> {
    let locked = sqlx::query("SELECT id FROM role WHERE id = ? AND project_id = ? FOR UPDATE")
        .bind(*role_id)
        .bind(project_id.as_str())
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend_error)?;
    if locked.is_none() {
        return Err(RoleIdNotFoundInProject::new(role_id, Arc::new(project_id.clone())).into());
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM grant_assignment WHERE role_id = ?")
        .bind(*role_id)
        .fetch_one(conn)
        .await
        .map_err(backend_error)?;
    Ok(u64::try_from(count).unwrap_or_default())
}

/// Deletes the roles matching `filter`, optionally in one project, and returns their ids.
/// Refuses to run without any selector, which would delete every role.
pub(crate) async fn delete_roles(
    project_id: Option<&ProjectId>,
    filter: CatalogListRolesByIdFilter<'_>,
    conn: &mut MySqlConnection,
) -> Result<Vec<RoleId>, CatalogBackendError> {
    if project_id.is_none()
        && filter.role_ids.is_none()
        && filter.source_ids.is_none()
        && filter.provider_ids.is_none()
    {
        return Err(CatalogBackendError::new_unexpected(
            iceberg_ext::catalog::rest::ErrorModel::internal(
                "delete_roles called with no project and no filters — refusing to delete every role in the catalog",
                "DeleteRolesNoFilter",
                None,
            ),
        ));
    }
    let mut select = QueryBuilder::<MySql>::new("SELECT id FROM role");
    push_role_filter(&mut select, project_id, filter);
    select.push(" FOR UPDATE");
    let ids: Vec<Uuid> = select
        .build_query_scalar::<Hyphenated>()
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?
        .into_iter()
        .map(Hyphenated::into_uuid)
        .collect();
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query(
        "DELETE FROM role
         WHERE id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(crate::namespace::ids_json(ids.iter().copied()))
    .execute(conn)
    .await
    .map_err(backend_error)?;
    Ok(ids.into_iter().map(RoleId::new).collect())
}

/// Every role in one of `project_ids` whose `(provider_id, source_id)` is one of `idents`.
pub(crate) async fn list_roles_by_idents_in_projects(
    project_ids: &[&ProjectId],
    idents: &[&RoleIdent],
    conn: &mut MySqlConnection,
) -> Result<Vec<Role>, CatalogBackendError> {
    if project_ids.is_empty() || idents.is_empty() {
        return Ok(Vec::new());
    }
    let mut query = QueryBuilder::<MySql>::new(format!(
        "SELECT {ROLE_COLUMNS} FROM role WHERE project_id IN ("
    ));
    let mut separated = query.separated(", ");
    for project_id in project_ids {
        separated.push_bind(project_id.to_string());
    }
    query.push(") AND (FALSE");
    for ident in idents {
        query
            .push(" OR (provider_id = ")
            .push_bind(ident.provider_id().as_str().to_string())
            .push(" AND source_id = ")
            .push_bind(ident.source_id().as_str().to_string())
            .push(")");
    }
    query.push(")");
    Ok(query
        .build()
        .fetch_all(conn)
        .await
        .map_err(backend_error)?
        .iter()
        .map(role_from_row)
        .collect())
}
