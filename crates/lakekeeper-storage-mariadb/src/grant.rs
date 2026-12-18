//! Grant storage: `principal -> privilege -> resource` rows.
//!
//! Authoritative for direct grants when the authorizer does not manage them itself. The
//! privilege is stored by name; its vocabulary belongs to the authorizer.
//!
//! A grant's identity is its whole row (`grant_key`, set by the triggers), so applying reports
//! the grants created and revoking the grants removed: the exact delta.
//!
//! Applying a diff first locks a row of `grant_apply_lock` per resource, in key order, held to
//! commit. Two diffs that cross on one resource, each revoking what the other adds, would
//! otherwise wait on each other's rows; serialized, the result is that of some order of the two.
//! Every statement of an apply bounds its lock wait, so a stuck holder fails fast with a
//! retryable error.

use chrono::{DateTime, Utc};
use lakekeeper::service::{
    ApplyGrantsStoreError, CatalogBackendError, DatabaseIntegrityError, GenericTableId,
    GrantLockTimeout, GrantTargetNotFound, GrantUserNotFound, NamespaceId, ProjectId, TableId,
    TagDefinitionId, ViewId, WarehouseId,
    authn::UserId,
    authz::{AppliedGrants, GrantResource, GrantRow, GrantSpec, PrincipalType, UserOrRoleId},
};
use sqlx::{AssertSqlSafe, MySqlConnection, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};
use xxhash_rust::xxh3::Xxh3Default;

use crate::{
    dbutils::{backend_error, user_id_from_db},
    namespace::ids_json,
    pagination::{PaginateToken, V1PaginateToken, V2PaginateToken, to_token_precision},
    tabular::TabularType,
};

/// The prefix bounding the lock wait of a statement of an apply.
pub(crate) const BOUNDED: &str = "SET STATEMENT innodb_lock_wait_timeout = 3 FOR ";

/// The resource kinds as stored. Tables, views and generic tables share `tabular`: `tabular`
/// records which an id is, and readers recover it by joining it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StoredResourceType {
    Server,
    Project,
    Warehouse,
    Namespace,
    Tabular,
    Tag,
}

impl StoredResourceType {
    pub(crate) fn of(resource: &GrantResource) -> Self {
        match resource {
            GrantResource::Server => Self::Server,
            GrantResource::Project(_) => Self::Project,
            GrantResource::Warehouse(_) => Self::Warehouse,
            GrantResource::Namespace { .. } => Self::Namespace,
            GrantResource::Table { .. }
            | GrantResource::View { .. }
            | GrantResource::GenericTable { .. } => Self::Tabular,
            GrantResource::Tag(_) => Self::Tag,
        }
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::Project => "project",
            Self::Warehouse => "warehouse",
            Self::Namespace => "namespace",
            Self::Tabular => "tabular",
            Self::Tag => "tag",
        }
    }

    fn from_db(value: &str) -> Result<Self, DatabaseIntegrityError> {
        Ok(match value {
            "server" => Self::Server,
            "project" => Self::Project,
            "warehouse" => Self::Warehouse,
            "namespace" => Self::Namespace,
            "tabular" => Self::Tabular,
            "tag" => Self::Tag,
            _ => {
                return Err(DatabaseIntegrityError::new(format!(
                    "Unknown grant resource type `{value}`"
                )));
            }
        })
    }
}

/// Which kind of tabular a resource names, or `None` if it is not a tabular.
pub(crate) fn tabular_kind_of(resource: &GrantResource) -> Option<TabularType> {
    match resource {
        GrantResource::Table { .. } => Some(TabularType::Table),
        GrantResource::View { .. } => Some(TabularType::View),
        GrantResource::GenericTable { .. } => Some(TabularType::GenericTable),
        GrantResource::Server
        | GrantResource::Project(_)
        | GrantResource::Warehouse(_)
        | GrantResource::Namespace { .. }
        | GrantResource::Tag(_) => None,
    }
}

fn principal_type_db(principal: &UserOrRoleId) -> &'static str {
    match principal.principal_type() {
        PrincipalType::User => "user",
        PrincipalType::Role => "role",
    }
}

/// A resource split into the columns that locate it. Exactly one shape is populated, keyed by
/// the resource type.
#[derive(Debug, Default)]
pub(crate) struct ResourceColumns {
    pub(crate) project_id: Option<String>,
    pub(crate) warehouse_id: Option<Uuid>,
    pub(crate) namespace_id: Option<Uuid>,
    pub(crate) tabular_id: Option<Uuid>,
    pub(crate) tag_definition_id: Option<Uuid>,
}

impl ResourceColumns {
    pub(crate) fn of(resource: &GrantResource) -> Self {
        let mut columns = Self::default();
        match resource {
            GrantResource::Server => {}
            GrantResource::Project(project_id) => columns.project_id = Some(project_id.to_string()),
            GrantResource::Warehouse(warehouse_id) => columns.warehouse_id = Some(**warehouse_id),
            GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.namespace_id = Some(**namespace_id);
            }
            GrantResource::Table {
                warehouse_id,
                table_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.tabular_id = Some(**table_id);
            }
            GrantResource::View {
                warehouse_id,
                view_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.tabular_id = Some(**view_id);
            }
            GrantResource::GenericTable {
                warehouse_id,
                generic_table_id,
            } => {
                columns.warehouse_id = Some(**warehouse_id);
                columns.tabular_id = Some(**generic_table_id);
            }
            GrantResource::Tag(tag_definition_id) => {
                columns.tag_definition_id = Some(**tag_definition_id);
            }
        }
        columns
    }
}

/// The columns of a grant row and the kind of its tabular, from `tabular` joined as `tab`.
pub(crate) const GRANT_COLUMNS: &str = "ga.grant_id, ga.principal_type, ga.user_id, ga.role_id,
    ga.privilege, ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id,
    ga.tabular_id, ga.tag_definition_id, ga.created_at, tab.typ AS tabular_typ";

/// A grant row: its identity, provenance and the kind of its tabular.
#[derive(Debug)]
pub(crate) struct GrantAssignmentRow {
    pub(crate) grant_id: Uuid,
    principal_type: String,
    user_id: Option<String>,
    role_id: Option<Uuid>,
    privilege: String,
    resource_type: StoredResourceType,
    project_id: Option<String>,
    warehouse_id: Option<Uuid>,
    namespace_id: Option<Uuid>,
    tabular_id: Option<Uuid>,
    tag_definition_id: Option<Uuid>,
    tabular_typ: Option<String>,
    pub(crate) created_at: DateTime<Utc>,
}

fn optional_uuid(row: &MySqlRow, column: &str) -> Option<Uuid> {
    row.get::<Option<Hyphenated>, _>(column)
        .map(Hyphenated::into_uuid)
}

impl GrantAssignmentRow {
    pub(crate) fn from_row(row: &MySqlRow) -> Result<Self, DatabaseIntegrityError> {
        Ok(Self {
            grant_id: row.get::<Hyphenated, _>("grant_id").into_uuid(),
            principal_type: row.get("principal_type"),
            user_id: row.get("user_id"),
            role_id: optional_uuid(row, "role_id"),
            privilege: row.get("privilege"),
            resource_type: StoredResourceType::from_db(row.get("resource_type"))?,
            project_id: row.get("project_id"),
            warehouse_id: optional_uuid(row, "warehouse_id"),
            namespace_id: optional_uuid(row, "namespace_id"),
            tabular_id: optional_uuid(row, "tabular_id"),
            tag_definition_id: optional_uuid(row, "tag_definition_id"),
            tabular_typ: row.get("tabular_typ"),
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
        })
    }

    fn principal(&self) -> Result<UserOrRoleId, DatabaseIntegrityError> {
        match self.principal_type.as_str() {
            "user" => {
                let id = self.user_id.as_deref().ok_or_else(|| {
                    DatabaseIntegrityError::new("Grant with principal_type `user` has no user_id")
                })?;
                Ok(UserOrRoleId::User(user_id_from_db(id)?))
            }
            "role" => {
                let id = self.role_id.ok_or_else(|| {
                    DatabaseIntegrityError::new("Grant with principal_type `role` has no role_id")
                })?;
                Ok(UserOrRoleId::Role(id.into()))
            }
            other => Err(DatabaseIntegrityError::new(format!(
                "Unknown grant principal type `{other}`"
            ))),
        }
    }

    pub(crate) fn resource(&self) -> Result<GrantResource, DatabaseIntegrityError> {
        let resource_type = self.resource_type;
        let missing = |column: &str| {
            DatabaseIntegrityError::new(format!(
                "Grant on {} has no {column}",
                resource_type.as_str()
            ))
        };
        let warehouse_id = || -> Result<WarehouseId, DatabaseIntegrityError> {
            Ok(self
                .warehouse_id
                .ok_or_else(|| missing("warehouse_id"))?
                .into())
        };
        Ok(match resource_type {
            StoredResourceType::Server => GrantResource::Server,
            StoredResourceType::Project => GrantResource::Project(ProjectId::from_db_unchecked(
                self.project_id
                    .clone()
                    .ok_or_else(|| missing("project_id"))?,
            )),
            StoredResourceType::Warehouse => GrantResource::Warehouse(warehouse_id()?),
            StoredResourceType::Namespace => GrantResource::Namespace {
                warehouse_id: warehouse_id()?,
                namespace_id: NamespaceId::from(
                    self.namespace_id.ok_or_else(|| missing("namespace_id"))?,
                ),
            },
            // The tabular key cascades, so a tabular grant without its tabular is corruption.
            StoredResourceType::Tabular => {
                let warehouse_id = warehouse_id()?;
                let tabular_id = self.tabular_id.ok_or_else(|| missing("tabular_id"))?;
                match self.tabular_typ.as_deref() {
                    Some("table") => GrantResource::Table {
                        warehouse_id,
                        table_id: TableId::from(tabular_id),
                    },
                    Some("view") => GrantResource::View {
                        warehouse_id,
                        view_id: ViewId::from(tabular_id),
                    },
                    Some("generic-table") => GrantResource::GenericTable {
                        warehouse_id,
                        generic_table_id: GenericTableId::from(tabular_id),
                    },
                    _ => return Err(missing("tabular typ")),
                }
            }
            StoredResourceType::Tag => GrantResource::Tag(TagDefinitionId::from(
                self.tag_definition_id
                    .ok_or_else(|| missing("tag_definition_id"))?,
            )),
        })
    }

    pub(crate) fn into_spec(self) -> Result<GrantSpec, DatabaseIntegrityError> {
        Ok(GrantSpec {
            principal: self.principal()?,
            resource: self.resource()?,
            privilege: self.privilege,
        })
    }

    pub(crate) fn into_spec_on(
        self,
        resource: GrantResource,
    ) -> Result<GrantSpec, DatabaseIntegrityError> {
        Ok(GrantSpec {
            principal: self.principal()?,
            resource,
            privilege: self.privilege,
        })
    }

    pub(crate) fn into_row(
        self,
        resource: Option<GrantResource>,
    ) -> Result<GrantRow, DatabaseIntegrityError> {
        let resource = match resource {
            Some(resource) => resource,
            None => self.resource()?,
        };
        Ok(GrantRow {
            principal: self.principal()?,
            resource,
            privilege: self.privilege,
            created_at: Some(self.created_at),
        })
    }
}

/// A foreign-key violation means the grant named something that does not exist. A lock wait
/// timeout or a deadlock is a retryable conflict: paths that remove grants without the apply
/// lock (a user delete, the cascades of dropping a container) can deadlock with an apply.
pub(crate) fn map_write_error(err: sqlx::Error) -> ApplyGrantsStoreError {
    let number = err
        .as_database_error()
        .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(sqlx::mysql::MySqlDatabaseError::number);
    match err.as_database_error() {
        Some(db) if db.is_foreign_key_violation() => GrantTargetNotFound::new().into(),
        _ if matches!(number, Some(1205 | 1213)) => GrantLockTimeout::new().into(),
        _ => backend_error(err).into(),
    }
}

/// Canonical lock key of a resource: the stored kind plus the columns it populates. A table and
/// a view with one id address the same rows, so they share it. Built from literals and ids only,
/// so every replica and version computes the same value.
fn resource_lock_key(resource: &GrantResource) -> String {
    let columns = ResourceColumns::of(resource);
    let uuid = |id: Option<Uuid>| id.map(|i| i.to_string()).unwrap_or_default();
    format!(
        "{}|{}|{}|{}|{}|{}",
        StoredResourceType::of(resource).as_str(),
        columns.project_id.as_deref().unwrap_or_default(),
        uuid(columns.warehouse_id),
        uuid(columns.namespace_id),
        uuid(columns.tabular_id),
        uuid(columns.tag_definition_id),
    )
}

/// Serializes this diff against concurrent diffs on the same resources. The keys are taken in
/// order, so two diffs spanning two resources do not deadlock on them.
async fn lock_resources(
    writes: &[GrantSpec],
    deletes: &[GrantSpec],
    conn: &mut MySqlConnection,
) -> Result<(), ApplyGrantsStoreError> {
    let mut keys: Vec<i64> = writes
        .iter()
        .chain(deletes)
        .map(|spec| {
            let mut hasher = Xxh3Default::new();
            hasher.update(resource_lock_key(&spec.resource).as_bytes());
            i64::from_ne_bytes(hasher.digest().to_ne_bytes())
        })
        .collect();
    keys.sort_unstable();
    keys.dedup();
    for key in keys {
        // `AssertSqlSafe`: only constants are interpolated.
        sqlx::query(AssertSqlSafe(format!(
            "{BOUNDED}INSERT INTO grant_apply_lock (lock_key) VALUES (?)
             ON DUPLICATE KEY UPDATE lock_key = lock_key"
        )))
        .bind(key)
        .execute(&mut *conn)
        .await
        .map_err(map_write_error)?;
    }
    Ok(())
}

/// A user principal must exist, deleted or not, as its foreign key requires. Checked to name the
/// missing user; roles are checked by the management layer, which knows their project.
async fn require_users_exist(
    specs: &[GrantSpec],
    conn: &mut MySqlConnection,
) -> Result<(), ApplyGrantsStoreError> {
    let mut user_ids: Vec<String> = specs
        .iter()
        .filter_map(|spec| match &spec.principal {
            UserOrRoleId::User(user_id) => Some(user_id.to_string()),
            UserOrRoleId::Role(_) => None,
        })
        .collect();
    if user_ids.is_empty() {
        return Ok(());
    }
    user_ids.sort_unstable();
    user_ids.dedup();
    let found: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM users WHERE id IN (SELECT i COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (i VARCHAR(255) PATH '$')) ji)",
    )
    .bind(serde_json::to_string(&user_ids).unwrap_or_default())
    .fetch_all(conn)
    .await
    .map_err(|e| ApplyGrantsStoreError::from(backend_error(e)))?;
    if let Some(missing) = user_ids.iter().find(|id| !found.contains(id)) {
        return Err(GrantUserNotFound::new(missing.as_str()).into());
    }
    Ok(())
}

/// A tabular grant must name the kind the tabular is: an insert that skips a duplicate could
/// not tell a wrong kind from an existing grant.
async fn require_tabular_kind(
    resource: &GrantResource,
    conn: &mut MySqlConnection,
) -> Result<(), ApplyGrantsStoreError> {
    let Some(kind) = tabular_kind_of(resource) else {
        return Ok(());
    };
    let columns = ResourceColumns::of(resource);
    let found: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM tabular WHERE warehouse_id = ? AND tabular_id = ? AND typ = ?)",
    )
    .bind(columns.warehouse_id)
    .bind(columns.tabular_id)
    .bind(kind.as_str())
    .fetch_one(conn)
    .await
    .map_err(|e| ApplyGrantsStoreError::from(backend_error(e)))?;
    if found {
        Ok(())
    } else {
        Err(GrantTargetNotFound::new().into())
    }
}

/// Specs grouped by resource, in first-seen order.
fn group_by_resource(specs: &[GrantSpec]) -> Vec<(&GrantResource, Vec<&GrantSpec>)> {
    let mut groups: Vec<(&GrantResource, Vec<&GrantSpec>)> = Vec::new();
    for spec in specs {
        if let Some((_, group)) = groups
            .iter_mut()
            .find(|(resource, _)| *resource == &spec.resource)
        {
            group.push(spec);
        } else {
            groups.push((&spec.resource, vec![spec]));
        }
    }
    groups
}

/// Inserts `specs`, skipping grants that exist, with a bounded lock wait, into a transaction
/// opened for other work. Returns the grants created.
pub(crate) async fn insert_grants(
    specs: &[GrantSpec],
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    if specs.is_empty() {
        return Ok(Vec::new());
    }
    for (resource, _) in group_by_resource(specs) {
        require_tabular_kind(resource, conn).await?;
    }
    require_users_exist(specs, conn).await?;

    // In a canonical order: two concurrent inserts of overlapping grants take their key locks
    // in the same sequence.
    let mut ordered: Vec<((String, String, String), &GrantSpec)> = specs
        .iter()
        .map(|spec| {
            let principal = match &spec.principal {
                UserOrRoleId::User(user_id) => format!("user:{user_id}"),
                UserOrRoleId::Role(role_id) => format!("role:{role_id}"),
            };
            (
                (
                    resource_lock_key(&spec.resource),
                    principal,
                    spec.privilege.clone(),
                ),
                spec,
            )
        })
        .collect();
    ordered.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));

    let mut created = Vec::new();
    for (_, spec) in ordered {
        let grant_id = Uuid::now_v7();
        let columns = ResourceColumns::of(&spec.resource);
        let (user_id, role_id) = match &spec.principal {
            UserOrRoleId::User(user_id) => (Some(user_id.to_string()), None),
            UserOrRoleId::Role(role_id) => (None, Some(**role_id)),
        };
        // `AssertSqlSafe`: only constants are interpolated.
        sqlx::query(AssertSqlSafe(format!(
            "{BOUNDED}INSERT INTO grant_assignment (grant_id, principal_type, user_id, role_id,
                 privilege, resource_type, project_id, warehouse_id, namespace_id, tabular_id,
                 tag_definition_id)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
             ON DUPLICATE KEY UPDATE grant_id = grant_id"
        )))
        .bind(grant_id)
        .bind(principal_type_db(&spec.principal))
        .bind(user_id)
        .bind(role_id)
        .bind(&spec.privilege)
        .bind(StoredResourceType::of(&spec.resource).as_str())
        .bind(columns.project_id)
        .bind(columns.warehouse_id)
        .bind(columns.namespace_id)
        .bind(columns.tabular_id)
        .bind(columns.tag_definition_id)
        .execute(&mut *conn)
        .await
        .map_err(map_write_error)?;
        // The id is new: a row with it exists only if this insert wrote it.
        let inserted: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM grant_assignment WHERE grant_id = ?)")
                .bind(grant_id)
                .fetch_one(&mut *conn)
                .await
                .map_err(map_write_error)?;
        if inserted {
            created.push(spec.clone());
        }
    }
    Ok(created)
}

/// Deletes the grants in `specs`, all naming `resource`, and returns those removed. A revoke on
/// one kind of tabular never removes another kind's grants.
async fn delete_grants_on_resource(
    resource: &GrantResource,
    specs: Vec<&GrantSpec>,
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    if let Some(kind) = tabular_kind_of(resource) {
        let columns = ResourceColumns::of(resource);
        let matches: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM tabular WHERE warehouse_id = ? AND tabular_id = ? AND typ = ?)",
        )
        .bind(columns.warehouse_id)
        .bind(columns.tabular_id)
        .bind(kind.as_str())
        .fetch_one(&mut *conn)
        .await
        .map_err(map_write_error)?;
        if !matches {
            return Ok(Vec::new());
        }
    }
    let columns = ResourceColumns::of(resource);
    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(format!(
        "{BOUNDED}SELECT ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege
         FROM grant_assignment ga WHERE ga.resource_type = "
    ));
    query.push_bind(StoredResourceType::of(resource).as_str());
    let mut column = |name: &str, value: Option<String>| {
        if let Some(value) = value {
            query.push(format!(" AND ga.{name} = ")).push_bind(value);
        }
    };
    column("project_id", columns.project_id.clone());
    column(
        "warehouse_id",
        columns.warehouse_id.map(|id| id.to_string()),
    );
    column(
        "namespace_id",
        columns.namespace_id.map(|id| id.to_string()),
    );
    column("tabular_id", columns.tabular_id.map(|id| id.to_string()));
    column(
        "tag_definition_id",
        columns.tag_definition_id.map(|id| id.to_string()),
    );
    query.push(" AND (FALSE");
    for spec in &specs {
        match &spec.principal {
            UserOrRoleId::User(user_id) => {
                query
                    .push(" OR (ga.user_id = ")
                    .push_bind(user_id.to_string())
                    .push(" AND ga.role_id IS NULL");
            }
            UserOrRoleId::Role(role_id) => {
                query
                    .push(" OR (ga.role_id = ")
                    .push_bind(**role_id)
                    .push(" AND ga.user_id IS NULL");
            }
        }
        query
            .push(" AND ga.privilege = ")
            .push_bind(spec.privilege.clone())
            .push(")");
    }
    query.push(") FOR UPDATE");
    let rows = query
        .build()
        .fetch_all(&mut *conn)
        .await
        .map_err(map_write_error)?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<Uuid> = rows
        .iter()
        .map(|row| row.get::<Hyphenated, _>("grant_id").into_uuid())
        .collect();
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "{BOUNDED}DELETE FROM grant_assignment
         WHERE grant_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)"
    )))
    .bind(ids_json(ids))
    .execute(&mut *conn)
    .await
    .map_err(map_write_error)?;
    rows.iter()
        .map(|row| {
            let principal = match row.get::<String, _>("principal_type").as_str() {
                "user" => UserOrRoleId::User(user_id_from_db(
                    row.get::<Option<String>, _>("user_id")
                        .as_deref()
                        .unwrap_or_default(),
                )?),
                _ => UserOrRoleId::Role(
                    optional_uuid(row, "role_id")
                        .ok_or_else(|| DatabaseIntegrityError::new("Role grant without role_id"))?
                        .into(),
                ),
            };
            Ok(GrantSpec {
                principal,
                resource: resource.clone(),
                privilege: row.get("privilege"),
            })
        })
        .collect::<Result<Vec<_>, DatabaseIntegrityError>>()
        .map_err(Into::into)
}

/// Deletes `specs`, skipping grants that do not exist, and returns those removed.
async fn delete_grants(
    specs: &[GrantSpec],
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let mut removed = Vec::new();
    for (resource, group) in group_by_resource(specs) {
        removed.extend(delete_grants_on_resource(resource, group, conn).await?);
    }
    Ok(removed)
}

/// Applies a grant diff: deletes first, then inserts, so a diff revoking and re-granting the
/// same privilege ends granted.
pub(crate) async fn apply_grants(
    writes: &[GrantSpec],
    deletes: &[GrantSpec],
    conn: &mut MySqlConnection,
) -> Result<AppliedGrants, ApplyGrantsStoreError> {
    lock_resources(writes, deletes, conn).await?;
    let removed = delete_grants(deletes, conn).await?;
    let created = insert_grants(writes, conn).await?;
    Ok(AppliedGrants { created, removed })
}

/// Deletes every grant held by the user and returns them. Users are soft-deleted, so the
/// foreign key never cascades: a returning user would otherwise regain access.
pub(crate) async fn delete_grants_for_user(
    user_id: &UserId,
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {GRANT_COLUMNS} FROM grant_assignment ga
         LEFT JOIN tabular tab ON tab.warehouse_id = ga.warehouse_id AND tab.tabular_id = ga.tabular_id
         WHERE ga.principal_type = 'user' AND ga.user_id = ?
         FOR UPDATE"
    )))
    .bind(user_id.to_string())
    .fetch_all(&mut *conn)
    .await
    .map_err(map_write_error)?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    sqlx::query("DELETE FROM grant_assignment WHERE principal_type = 'user' AND user_id = ?")
        .bind(user_id.to_string())
        .execute(&mut *conn)
        .await
        .map_err(map_write_error)?;
    rows.iter()
        .map(|row| GrantAssignmentRow::from_row(row)?.into_spec())
        .collect::<Result<Vec<_>, DatabaseIntegrityError>>()
        .map_err(Into::into)
}

/// The grants as listing rows, with `resource` for all of them if they share it.
pub(crate) fn rows_into_grants(
    rows: &[MySqlRow],
    resource: Option<&GrantResource>,
) -> Result<Vec<GrantRow>, CatalogBackendError> {
    rows.iter()
        .map(|row| {
            GrantAssignmentRow::from_row(row)
                .and_then(|grant| grant.into_row(resource.cloned()))
                .map_err(CatalogBackendError::new_unexpected)
        })
        .collect()
}

/// The decoded keyset position and page size of a listing.
#[derive(Clone, Copy)]
pub(crate) struct PageBounds {
    pub(crate) created_at: Option<DateTime<Utc>>,
    pub(crate) id: Option<Uuid>,
    pub(crate) page_size: i64,
}

impl PageBounds {
    fn of(
        lakekeeper::api::iceberg::v1::PaginationQuery {
            page_size,
            page_token,
        }: lakekeeper::api::iceberg::v1::PaginationQuery,
    ) -> Result<Self, lakekeeper::service::ListGrantsStoreError> {
        use lakekeeper::service::InvalidPaginationToken;

        let page_size = lakekeeper::CONFIG.page_size_or_pagination_default(page_size);
        let token: Option<PaginateToken<Uuid>> = page_token
            .as_option()
            .map(PaginateToken::try_from)
            .transpose()?;
        let (created_at, id) = match token {
            Some(PaginateToken::V1(V1PaginateToken { created_at, id })) => {
                (Some(created_at), Some(id))
            }
            // A subtree token pins a snapshot this listing has no use for.
            Some(PaginateToken::V2(_)) => {
                return Err(InvalidPaginationToken::new(
                    "This token belongs to a subtree listing",
                    page_token.as_option().unwrap_or_default(),
                )
                .into());
            }
            None => (None, None),
        };
        Ok(Self {
            created_at,
            id,
            page_size,
        })
    }

    /// Pushes the keyset condition and the order and limit.
    pub(crate) fn push(self, query: &mut sqlx::QueryBuilder<sqlx::MySql>) {
        if let (Some(created_at), Some(id)) = (self.created_at, self.id) {
            let created_at = created_at.naive_utc();
            query.push(" AND (ga.created_at > ").push_bind(created_at);
            query.push(" OR (ga.created_at = ").push_bind(created_at);
            query.push(" AND ga.grant_id > ").push_bind(id).push("))");
        }
        query
            .push(" ORDER BY ga.created_at, ga.grant_id LIMIT ")
            .push_bind(self.page_size);
    }
}

/// Pushes `AND` the principal condition, for a user or a role; nothing for `None`.
fn push_principal(query: &mut sqlx::QueryBuilder<sqlx::MySql>, principal: Option<&UserOrRoleId>) {
    match principal {
        Some(UserOrRoleId::User(user_id)) => {
            query
                .push(" AND ga.principal_type = 'user' AND ga.user_id = ")
                .push_bind(user_id.to_string())
                .push(" AND ga.role_id IS NULL");
        }
        Some(UserOrRoleId::Role(role_id)) => {
            query
                .push(" AND ga.principal_type = 'role' AND ga.role_id = ")
                .push_bind(**role_id)
                .push(" AND ga.user_id IS NULL");
        }
        None => {}
    }
}

/// Pushes the condition locating the grants on exactly `resource`.
fn push_resource(query: &mut sqlx::QueryBuilder<sqlx::MySql>, resource: &GrantResource) {
    let columns = ResourceColumns::of(resource);
    query
        .push("ga.resource_type = ")
        .push_bind(StoredResourceType::of(resource).as_str());
    if let Some(project_id) = columns.project_id {
        query.push(" AND ga.project_id = ").push_bind(project_id);
    }
    if let Some(id) = columns.warehouse_id {
        query.push(" AND ga.warehouse_id = ").push_bind(id);
    }
    if let Some(id) = columns.namespace_id {
        query.push(" AND ga.namespace_id = ").push_bind(id);
    }
    if let Some(id) = columns.tabular_id {
        query.push(" AND ga.tabular_id = ").push_bind(id);
    }
    if let Some(id) = columns.tag_definition_id {
        query.push(" AND ga.tag_definition_id = ").push_bind(id);
    }
}

/// Direct grants matching `filter`, keyset-paginated on `(created_at, grant_id)`.
///
/// Naming one resource lists its grants, also on a soft-deleted tabular: undrop restores
/// them. Principal and project listings resolve each grant's project through the resource
/// tables and leave out grants on soft-deleted tabulars and server grants.
pub(crate) async fn list_grants(
    filter: &lakekeeper::service::authz::GrantFilter,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> Result<
    lakekeeper::service::authz::ListGrantsResultPage,
    lakekeeper::service::ListGrantsStoreError,
> {
    use lakekeeper::service::authz::{GrantFilter, ListGrantsResultPage};

    let page = PageBounds::of(pagination)?;
    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(format!(
        "SELECT {GRANT_COLUMNS} FROM grant_assignment ga
         LEFT JOIN tabular tab ON tab.warehouse_id = ga.warehouse_id AND tab.tabular_id = ga.tabular_id"
    ));
    let on_resource = match filter {
        GrantFilter::ByResource {
            resource,
            principal,
        } => {
            query.push(" WHERE ");
            push_resource(&mut query, resource);
            // A tabular named by the wrong kind lists nothing.
            if let Some(kind) = tabular_kind_of(resource) {
                query.push(" AND tab.typ = ").push_bind(kind.as_str());
            }
            push_principal(&mut query, principal.as_ref());
            Some(resource)
        }
        GrantFilter::ByPrincipal {
            principal,
            project_id,
        } => {
            push_project_scope(&mut query, project_id);
            push_principal(&mut query, Some(principal));
            None
        }
        GrantFilter::ByProject(project_id) => {
            push_project_scope(&mut query, project_id);
            None
        }
    };
    page.push(&mut query);
    let rows = query.build().fetch_all(conn).await.map_err(backend_error)?;
    let next_page_token = rows.last().map(|row| {
        PaginateToken::V1(V1PaginateToken::<Uuid> {
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
            id: row.get::<Hyphenated, _>("grant_id").into_uuid(),
        })
        .to_string()
    });
    Ok(ListGrantsResultPage {
        grants: rows_into_grants(&rows, on_resource)?,
        next_page_token,
    })
}

/// Pushes ` WHERE` the condition of the grants in the project: through the warehouse, the
/// project or the tag definition, without grants on soft-deleted tabulars.
fn push_project_scope(query: &mut sqlx::QueryBuilder<sqlx::MySql>, project_id: &ProjectId) {
    query
        .push(
            " LEFT JOIN warehouse w ON w.warehouse_id = ga.warehouse_id
              LEFT JOIN tag_definition td ON td.tag_definition_id = ga.tag_definition_id
              WHERE (ga.tabular_id IS NULL OR tab.deleted_at IS NULL)
              AND (w.project_id = ",
        )
        .push_bind(project_id.to_string())
        .push(" OR (ga.resource_type = 'project' AND ga.project_id = ")
        .push_bind(project_id.to_string())
        .push(") OR (ga.resource_type = 'tag' AND td.project_id = ")
        .push_bind(project_id.to_string())
        .push("))");
}

/// Every grant held by any of `principals` on any of `resources`, unordered. `principals` must
/// be the effective set and `resources` the resolved chain; this returns exactly what is asked.
/// Each grant echoes the caller's resource entry, so a tabular keeps the kind asked with, and
/// grants on soft-deleted tabulars are included.
pub(crate) async fn list_grants_on_resources(
    principals: &[UserOrRoleId],
    resources: &[GrantResource],
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantSpec>, lakekeeper::service::ListGrantsStoreError> {
    if principals.is_empty() || resources.is_empty() {
        return Ok(Vec::new());
    }
    // Keyed by the stored columns: a tabular id can exist in two warehouses.
    let mut by_columns: std::collections::HashMap<String, &GrantResource> =
        std::collections::HashMap::new();
    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
        "SELECT ga.grant_id, ga.principal_type, ga.user_id, ga.role_id, ga.privilege,
             ga.resource_type, ga.project_id, ga.warehouse_id, ga.namespace_id, ga.tabular_id,
             ga.tag_definition_id, ga.created_at, NULL AS tabular_typ
         FROM grant_assignment ga WHERE (FALSE",
    );
    for resource in resources {
        by_columns.insert(resource_lock_key(resource), resource);
        query.push(" OR (");
        push_resource(&mut query, resource);
        query.push(")");
    }
    query.push(") AND (FALSE");
    for principal in principals {
        query.push(" OR (TRUE");
        push_principal(&mut query, Some(principal));
        query.push(")");
    }
    query.push(")");
    let rows = query.build().fetch_all(conn).await.map_err(backend_error)?;
    rows.iter()
        .filter_map(|row| {
            let grant = match GrantAssignmentRow::from_row(row) {
                Ok(grant) => grant,
                Err(e) => return Some(Err(e.into())),
            };
            let key = format!(
                "{}|{}|{}|{}|{}|{}",
                grant.resource_type.as_str(),
                grant.project_id.as_deref().unwrap_or_default(),
                grant
                    .warehouse_id
                    .map(|i| i.to_string())
                    .unwrap_or_default(),
                grant
                    .namespace_id
                    .map(|i| i.to_string())
                    .unwrap_or_default(),
                grant.tabular_id.map(|i| i.to_string()).unwrap_or_default(),
                grant
                    .tag_definition_id
                    .map(|i| i.to_string())
                    .unwrap_or_default(),
            );
            let resource = (*by_columns.get(&key)?).clone();
            Some(grant.into_spec_on(resource).map_err(Into::into))
        })
        .collect()
}

/// Pushes the condition that a grant is held by one of the principals with one of the
/// privileges.
fn push_held(
    query: &mut sqlx::QueryBuilder<sqlx::MySql>,
    principals: &[UserOrRoleId],
    privileges: &[&str],
) {
    query.push(" AND (FALSE");
    for principal in principals {
        query.push(" OR (TRUE");
        push_principal(query, Some(principal));
        query.push(")");
    }
    query.push(") AND ga.privilege IN (");
    let mut separated = query.separated(", ");
    for privilege in privileges {
        separated.push_bind(privilege.to_string());
    }
    query.push(")");
}

async fn exists(
    query: &mut sqlx::QueryBuilder<sqlx::MySql>,
    conn: &mut MySqlConnection,
) -> Result<bool, lakekeeper::service::ListGrantsStoreError> {
    Ok(query
        .build_query_scalar::<bool>()
        .fetch_one(conn)
        .await
        .map_err(backend_error)?)
}

/// The entries of `containers` with a live object strictly below them on which one of
/// `principals` holds one of `privileges` directly.
pub(crate) async fn list_containers_with_grants_below(
    principals: &[UserOrRoleId],
    containers: &[GrantResource],
    privileges: &[&str],
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantResource>, lakekeeper::service::ListGrantsStoreError> {
    if principals.is_empty() || containers.is_empty() || privileges.is_empty() {
        return Ok(Vec::new());
    }
    // A namespace grant joins no tabular and passes; a tabular grant passes if live.
    let live =
        "LEFT JOIN tabular t ON t.warehouse_id = ga.warehouse_id AND t.tabular_id = ga.tabular_id";
    let mut below = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for container in containers {
        if !seen.insert(resource_lock_key(container)) {
            continue;
        }
        let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "SELECT EXISTS (SELECT 1 FROM grant_assignment ga ",
        );
        let found = match container {
            GrantResource::Project(project_id) => {
                // Namespace and tabular grants in a warehouse of the project, or warehouse
                // grants on one.
                query
                    .push(live)
                    .push(" INNER JOIN warehouse w ON w.warehouse_id = ga.warehouse_id WHERE w.project_id = ")
                    .push_bind(project_id.to_string())
                    .push(
                        " AND (ga.resource_type = 'warehouse'
                             OR (ga.namespace_name IS NOT NULL AND t.deleted_at IS NULL))",
                    );
                push_held(&mut query, principals, privileges);
                query.push(")");
                exists(&mut query, conn).await?
            }
            GrantResource::Warehouse(warehouse_id) => {
                query
                    .push(live)
                    .push(" WHERE ga.warehouse_id = ")
                    .push_bind(**warehouse_id)
                    .push(" AND ga.namespace_name IS NOT NULL AND t.deleted_at IS NULL");
                push_held(&mut query, principals, privileges);
                query.push(")");
                exists(&mut query, conn).await?
            }
            GrantResource::Namespace {
                warehouse_id,
                namespace_id,
            } => {
                // The path of the container is read by the statement that looks for the grants,
                // so a move of the namespace that commits meanwhile cannot leave it with the path
                // the namespace had before. A namespace that is gone has no grants below it.
                let below = crate::namespace::below_path_pattern("root.namespace_path");
                query
                    .push(live)
                    .push(
                        " INNER JOIN namespace root ON root.warehouse_id = ga.warehouse_id
                             AND root.namespace_id = ",
                    )
                    .push_bind(**namespace_id)
                    .push(" WHERE ga.warehouse_id = ")
                    .push_bind(**warehouse_id)
                    .push(format!(
                        " AND ((ga.resource_type = 'namespace'
                                 AND ga.namespace_name LIKE {below})
                             OR (ga.resource_type = 'tabular' AND t.deleted_at IS NULL
                                 AND (ga.namespace_name = root.namespace_path
                                     OR ga.namespace_name LIKE {below})))"
                    ));
                push_held(&mut query, principals, privileges);
                query.push(")");
                exists(&mut query, conn).await?
            }
            GrantResource::Server
            | GrantResource::Table { .. }
            | GrantResource::View { .. }
            | GrantResource::GenericTable { .. }
            | GrantResource::Tag(_) => continue,
        };
        if found {
            below.push(container.clone());
        }
    }
    Ok(below)
}

/// A subtree page's bounds: the keyset floor plus the ceiling the token pins.
pub(crate) struct SubtreeBounds {
    pub(crate) page: PageBounds,
    /// The walk's ceiling, when a token carries one. `None` on page one.
    pub(crate) ceiling: Option<DateTime<Utc>>,
}

impl SubtreeBounds {
    /// One snapshot per walk: a `created_before` that disagrees with the token's ceiling is
    /// refused; changing the window means starting a new listing.
    pub(crate) fn of(
        pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
        created_before: Option<DateTime<Utc>>,
    ) -> Result<Self, lakekeeper::service::ListGrantsStoreError> {
        use lakekeeper::service::InvalidPaginationToken;

        let page_size = lakekeeper::CONFIG.page_size_or_pagination_default(pagination.page_size);
        let token: Option<PaginateToken<Uuid>> = pagination
            .page_token
            .as_option()
            .map(PaginateToken::try_from)
            .transpose()?;
        let (created_at, id, ceiling) = match token {
            Some(PaginateToken::V2(V2PaginateToken {
                created_at,
                id,
                ceiling,
            })) => {
                // At the token's precision: echoing the `as-of` given is no change.
                if created_before
                    .map(to_token_precision)
                    .is_some_and(|explicit| explicit != ceiling)
                {
                    return Err(InvalidPaginationToken::new(
                        "The page token pins `created-before`; start a new listing to change it",
                        pagination.page_token.as_option().unwrap_or_default(),
                    )
                    .into());
                }
                (Some(created_at), Some(id), Some(ceiling))
            }
            Some(PaginateToken::V1(_)) => {
                return Err(InvalidPaginationToken::new(
                    "This token does not belong to a subtree listing",
                    pagination.page_token.as_option().unwrap_or_default(),
                )
                .into());
            }
            None => (None, None, None),
        };
        Ok(Self {
            page: PageBounds {
                created_at,
                id,
                page_size,
            },
            ceiling,
        })
    }
}

/// The ceiling a subtree operation runs under: the caller's, or the database clock.
pub(crate) async fn resolve_ceiling(
    created_before: Option<DateTime<Utc>>,
    conn: &mut MySqlConnection,
) -> Result<DateTime<Utc>, CatalogBackendError> {
    if let Some(ceiling) = created_before {
        return Ok(ceiling);
    }
    let now: chrono::NaiveDateTime = sqlx::query_scalar("SELECT UTC_TIMESTAMP(6)")
        .fetch_one(conn)
        .await
        .map_err(backend_error)?;
    Ok(now.and_utc())
}

/// Pushes the ids of the namespaces of the subtree rooted at `root`, the root included. The path
/// of the root is read by the statement itself: a move of the root that commits meanwhile cannot
/// leave the statement with the path the root had before.
fn push_subtree(
    query: &mut sqlx::QueryBuilder<sqlx::MySql>,
    warehouse_id: WarehouseId,
    root: NamespaceId,
) {
    let below_root = crate::namespace::below_path_pattern("root.namespace_path");
    query
        .push(
            "(SELECT sub.namespace_id FROM namespace root
              INNER JOIN namespace sub ON sub.warehouse_id = root.warehouse_id
                  AND (sub.namespace_id = root.namespace_id
                      OR sub.namespace_path LIKE ",
        )
        .push(below_root)
        .push(")\n WHERE root.warehouse_id = ")
        .push_bind(*warehouse_id)
        .push(" AND root.namespace_id = ")
        .push_bind(*root)
        .push(")");
}

/// How many namespaces the subtree rooted at `namespace_id` spans, the root included.
pub(crate) async fn count_subtree_namespaces(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    conn: &mut MySqlConnection,
) -> Result<u64, lakekeeper::service::ListGrantsStoreError> {
    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new("SELECT COUNT(*) FROM ");
    push_subtree(&mut query, warehouse_id, namespace_id);
    query.push(" subtree");
    let count: i64 = query
        .build_query_scalar()
        .fetch_one(conn)
        .await
        .map_err(backend_error)?;
    Ok(u64::try_from(count).unwrap_or_default())
}

/// A subtree read's failure: its own time bound elapsing, or another database error.
fn map_subtree_read(err: sqlx::Error) -> lakekeeper::service::ListGrantsStoreError {
    use lakekeeper::service::SubtreeGrantReadTimeout;

    let number = err
        .as_database_error()
        .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(sqlx::mysql::MySqlDatabaseError::number);
    // 1969: `max_statement_time` exceeded.
    if number == Some(1969) {
        return SubtreeGrantReadTimeout::new().into();
    }
    backend_error(err).into()
}

/// The direct grants under `root` matching `filter`, at or before `ceiling`, one page. Each
/// statement may run 10 seconds: a backstop under the caller's namespace-count bound.
async fn select_grants_under(
    root: lakekeeper::service::authz::SubtreeGrantRoot,
    filter: &lakekeeper::service::authz::SubtreeGrantFilter,
    ceiling: DateTime<Utc>,
    page: PageBounds,
    conn: &mut MySqlConnection,
) -> Result<Vec<MySqlRow>, lakekeeper::service::ListGrantsStoreError> {
    use lakekeeper::service::authz::{ResourceType, SubtreeGrantRoot};

    let warehouse_id = root.warehouse_id();
    let root_namespace = match root {
        SubtreeGrantRoot::Namespace { namespace_id, .. } => Some(namespace_id),
        SubtreeGrantRoot::Warehouse { .. } => None,
    };
    // An empty kind list named only kinds no tabular can be: the tabular arm matches nothing.
    let tabular_kinds: Option<Vec<&str>> = filter.tabular_types().map(|kinds| {
        kinds
            .into_iter()
            .filter_map(|kind| match kind {
                ResourceType::Table => Some("table"),
                ResourceType::View => Some("view"),
                ResourceType::GenericTable => Some("generic-table"),
                _ => None,
            })
            .collect()
    });
    let match_tabulars = tabular_kinds.as_ref().is_none_or(|kinds| !kinds.is_empty());
    // The warehouse's own grants only when asked for: everything under a warehouse must not
    // include the grant that made the caller its administrator.
    let match_warehouses =
        root_namespace.is_none() && filter.include_root_level && filter.matches_warehouses();

    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(format!(
        "SET STATEMENT max_statement_time = 10 FOR SELECT {GRANT_COLUMNS} FROM grant_assignment ga
         LEFT JOIN tabular tab ON tab.warehouse_id = ga.warehouse_id AND tab.tabular_id = ga.tabular_id
         WHERE ga.warehouse_id = "
    ));
    query.push_bind(*warehouse_id).push(" AND (FALSE");
    if filter.matches_namespaces() {
        query.push(" OR (ga.resource_type = 'namespace'");
        if let Some(namespace_id) = root_namespace {
            query.push(" AND ga.namespace_id IN ");
            push_subtree(&mut query, warehouse_id, namespace_id);
            if !filter.include_root_level {
                query
                    .push(" AND ga.namespace_id <> ")
                    .push_bind(*namespace_id);
            }
        }
        query.push(")");
    }
    if match_tabulars {
        query.push(" OR (ga.resource_type = 'tabular' AND tab.tabular_id IS NOT NULL");
        if let Some(namespace_id) = root_namespace {
            query.push(" AND tab.namespace_id IN ");
            push_subtree(&mut query, warehouse_id, namespace_id);
        }
        if let Some(kinds) = &tabular_kinds {
            query.push(" AND tab.typ IN (");
            let mut separated = query.separated(", ");
            for kind in kinds {
                separated.push_bind(*kind);
            }
            query.push(")");
        }
        if !filter.include_soft_deleted {
            query.push(" AND tab.deleted_at IS NULL");
        }
        query.push(")");
    }
    if match_warehouses {
        query.push(" OR ga.resource_type = 'warehouse'");
    }
    query.push(")");
    if !filter.privileges.is_empty() {
        query.push(" AND ga.privilege IN (");
        let mut separated = query.separated(", ");
        for privilege in &filter.privileges {
            separated.push_bind(privilege.clone());
        }
        query.push(")");
    }
    push_principal(&mut query, filter.principal.as_ref());
    query
        .push(" AND ga.created_at <= ")
        .push_bind(ceiling.naive_utc());
    page.push(&mut query);
    query
        .build()
        .fetch_all(conn)
        .await
        .map_err(map_subtree_read)
}

/// One page of the direct grants under `root`, at or before `as_of`, which the emitted token
/// pins for every later page of the walk.
pub(crate) async fn list_grants_in_subtree(
    root: lakekeeper::service::authz::SubtreeGrantRoot,
    filter: &lakekeeper::service::authz::SubtreeGrantFilter,
    page: PageBounds,
    as_of: DateTime<Utc>,
    conn: &mut MySqlConnection,
) -> Result<
    lakekeeper::service::authz::ListSubtreeGrantsResultPage,
    lakekeeper::service::ListGrantsStoreError,
> {
    use lakekeeper::service::authz::ListSubtreeGrantsResultPage;

    let rows = select_grants_under(root, filter, as_of, page, conn).await?;
    let next_page_token = rows.last().map(|row| {
        PaginateToken::V2(V2PaginateToken::<Uuid> {
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
            id: row.get::<Hyphenated, _>("grant_id").into_uuid(),
            ceiling: as_of,
        })
        .to_string()
    });
    Ok(ListSubtreeGrantsResultPage {
        grants: rows_into_grants(&rows, None)?,
        next_page_token,
        as_of,
    })
}

/// The grants one revoke call would remove, up to `limit`, and whether more remain. A revoke
/// reaches into the recycle bin: an undrop restores a table with its grants.
pub(crate) async fn select_subtree_grant_candidates(
    root: lakekeeper::service::authz::SubtreeGrantRoot,
    filter: &lakekeeper::service::authz::SubtreeGrantFilter,
    limit: usize,
    conn: &mut MySqlConnection,
) -> Result<
    lakekeeper::service::authz::GrantRevokeCandidates,
    lakekeeper::service::ListGrantsStoreError,
> {
    use lakekeeper::service::authz::{
        GrantCandidate, GrantRevokeCandidates, GrantRowId, SubtreeGrantFilter,
    };

    let filter = SubtreeGrantFilter {
        include_soft_deleted: true,
        ..filter.clone()
    };
    let as_of = resolve_ceiling(filter.created_before, conn).await?;
    // One row past the bound tells the caller more remain.
    let bounds = PageBounds {
        created_at: None,
        id: None,
        page_size: i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX),
    };
    let rows = select_grants_under(root, &filter, as_of, bounds, conn).await?;
    let has_more = rows.len() > limit;
    let candidates = rows
        .iter()
        .take(limit)
        .map(|row| {
            let grant = GrantAssignmentRow::from_row(row)?;
            let grant_id = grant.grant_id;
            grant.into_row(None).map(|grant| GrantCandidate {
                row: GrantRowId::from(grant_id),
                grant,
            })
        })
        .collect::<Result<Vec<_>, DatabaseIntegrityError>>()
        .map_err(CatalogBackendError::new_unexpected)?;
    Ok(GrantRevokeCandidates {
        candidates,
        has_more,
        as_of,
    })
}

/// Removes exactly the candidates still under `root`, locked in `grant_id` order, and reports
/// what went. Membership is re-checked under the lock: a tabular renamed into another namespace
/// meanwhile is no longer under a namespace root.
pub(crate) async fn revoke_grant_candidates(
    root: lakekeeper::service::authz::SubtreeGrantRoot,
    candidates: &[lakekeeper::service::authz::GrantCandidate],
    conn: &mut MySqlConnection,
) -> Result<Vec<GrantSpec>, lakekeeper::service::RevokeSubtreeGrantsStoreError> {
    use lakekeeper::service::authz::SubtreeGrantRoot;

    if candidates.is_empty() {
        return Ok(Vec::new());
    }
    let map_err = |err: sqlx::Error| -> lakekeeper::service::RevokeSubtreeGrantsStoreError {
        let number = err
            .as_database_error()
            .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(sqlx::mysql::MySqlDatabaseError::number);
        if matches!(number, Some(1205 | 1213)) {
            GrantLockTimeout::new().into()
        } else {
            backend_error(err).into()
        }
    };
    let warehouse_id = root.warehouse_id();
    let ids = ids_json(candidates.iter().map(|candidate| *candidate.row));
    let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(format!(
        "{BOUNDED}SELECT {GRANT_COLUMNS} FROM grant_assignment ga
         LEFT JOIN tabular tab ON tab.warehouse_id = ga.warehouse_id AND tab.tabular_id = ga.tabular_id
         WHERE ga.grant_id IN (SELECT id FROM JSON_TABLE("
    ));
    query
        .push_bind(ids)
        .push(", '$[*]' COLUMNS (id CHAR(36) PATH '$')) j) AND ga.warehouse_id = ")
        .push_bind(*warehouse_id);
    if let SubtreeGrantRoot::Namespace { namespace_id, .. } = root {
        // The tabular's current namespace, which a rename moves.
        query.push(" AND COALESCE(tab.namespace_id, ga.namespace_id) IN ");
        push_subtree(&mut query, warehouse_id, namespace_id);
    }
    query.push(" ORDER BY ga.grant_id FOR UPDATE");
    let rows = query.build().fetch_all(&mut *conn).await.map_err(map_err)?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let victims: Vec<Uuid> = rows
        .iter()
        .map(|row| row.get::<Hyphenated, _>("grant_id").into_uuid())
        .collect();
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "{BOUNDED}DELETE FROM grant_assignment
         WHERE grant_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)"
    )))
    .bind(ids_json(victims))
    .execute(conn)
    .await
    .map_err(map_err)?;
    rows.iter()
        .map(|row| GrantAssignmentRow::from_row(row)?.into_spec())
        .collect::<Result<Vec<_>, DatabaseIntegrityError>>()
        .map_err(|e| CatalogBackendError::new_unexpected(e).into())
}
