//! Role assignments (user → role), role memberships (role → role) and their provider syncs.
//!
//! Lock order, shared by every writer here and by `delete_user` and role deletes: users (by
//! id), then roles, then assignment rows, then sync records.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use lakekeeper::{
    ProjectId,
    service::{
        AddRoleMembersError, AddRoleMembersResult, AddUserRoleAssignmentsError,
        AddUserRoleAssignmentsResult, ArcProjectId, AssignedRole, AssignedUser,
        CatalogBackendError, CatalogRoleForAssignment, CatalogUserRoleAssignmentUser,
        DatabaseIntegrityError, ListRoleMembersResult, ListUserRoleAssignmentsResult, NoSyncRecord,
        RemoveRoleMembersError, RemoveRoleMembersResult, RemoveUserRoleAssignmentsError,
        RemoveUserRoleAssignmentsResult, RoleAssignmentUserNotFound, RoleDeletedDuringSync, RoleId,
        RoleIdNotFoundInProject, RoleIdent, RoleMembershipCycle, RoleMembershipDepthExceeded,
        RoleMembershipLockTimeout, RoleNameAlreadyExists, RoleNotManuallyAssignable,
        RoleProviderId, SyncFor, SyncRoleMembersError, SyncRoleMembersResult,
        SyncUserRoleAssignmentsError, SyncUserRoleAssignmentsResult, UniqueMembers, UniqueRoles,
        UserProviderSyncInfo, authn::UserId,
    },
};
use sqlx::{AssertSqlSafe, Connection as _, MySqlConnection, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

use crate::{
    dbutils::{backend_error, constraint, user_id_from_db},
    namespace::ids_json,
    pagination::{PaginateToken, V1PaginateToken},
    user::{UserRow, last_updated_with_db, lock_users, user_type_db, user_write},
};

/// `IN` over the JSON array of ids bound at its place.
const IN_IDS: &str = "IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) ji)";
/// `IN` over the JSON array of strings bound at its place.
const IN_STRINGS: &str = "IN (SELECT s COLLATE utf8mb4_nopad_bin
    FROM JSON_TABLE(?, '$[*]' COLUMNS (s VARCHAR(255) PATH '$')) js)";

fn strings_json(values: &[String]) -> String {
    serde_json::to_string(values).unwrap_or_default()
}

fn uuid_of(row: &MySqlRow, column: &str) -> Uuid {
    row.get::<Hyphenated, _>(column).into_uuid()
}

/// A role-name conflict as [`RoleNameAlreadyExists`], else a backend error.
fn role_upsert_error<E>(e: sqlx::Error) -> E
where
    E: From<RoleNameAlreadyExists> + From<CatalogBackendError>,
{
    if e.as_database_error()
        .is_some_and(|db| db.is_unique_violation())
        && constraint(&e) == Some("unique_role_name_in_project")
    {
        let message = e.as_database_error().map(|db| db.message().to_string());
        return RoleNameAlreadyExists::new()
            .append_detail(message.unwrap_or_default())
            .into();
    }
    backend_error(e).into()
}

/// [`role_upsert_error`] for the user-centric sync: a role deleted after it was read fails the
/// assignment's foreign key.
fn user_sync_error(e: sqlx::Error) -> SyncUserRoleAssignmentsError {
    if e.as_database_error()
        .is_some_and(|db| db.is_foreign_key_violation())
        && constraint(&e) == Some("role_assignment_role_id_fkey")
    {
        return RoleDeletedDuringSync::new().into();
    }
    role_upsert_error(e)
}

fn assigned_users(
    ids: impl IntoIterator<Item = String>,
) -> Result<Vec<AssignedUser>, DatabaseIntegrityError> {
    ids.into_iter()
        .map(|id| {
            user_id_from_db(&id).map(|user_id| AssignedUser {
                user_id: Arc::new(user_id),
            })
        })
        .collect()
}

/// Upserts a role of a provider: a new role is named `<source_id> in Provider <provider_id>`
/// unless a name is given; an existing one keeps what is not given, and an empty description
/// clears it. Returns its id and whether an existing role changed.
async fn upsert_provider_role(
    project_id: &str,
    provider_id: &str,
    source_id: &str,
    name: Option<&str>,
    description: Option<&str>,
    conn: &mut MySqlConnection,
) -> Result<(Uuid, bool), sqlx::Error> {
    let given_description = |existing: Option<String>| match description {
        None => existing,
        Some("") => None,
        Some(description) => Some(description.to_string()),
    };
    // The insert fails on a duplicate when another transaction creates the role between the
    // lookup and the insert; it waits for that transaction first, so the second lookup finds the
    // role.
    for attempt in 0..2 {
        if let Some(existing) =
            crate::role::lock_role_by_ident(project_id, provider_id, source_id, conn).await?
        {
            let id = uuid_of(&existing, "id");
            let existing_name: String = existing.get("name");
            let existing_description: Option<String> = existing.get("description");
            let new_name = name.map_or_else(|| existing_name.clone(), ToString::to_string);
            let new_description = given_description(existing_description.clone());
            if new_name == existing_name && new_description == existing_description {
                return Ok((id, false));
            }
            sqlx::query("UPDATE role SET name = ?, description = ? WHERE id = ?")
                .bind(new_name)
                .bind(new_description)
                .bind(id)
                .execute(&mut *conn)
                .await?;
            return Ok((id, true));
        }
        let id = Uuid::now_v7();
        let inserted = sqlx::query(
            "INSERT INTO role (id, name, description, source_id, provider_id, project_id)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(id)
        .bind(name.map_or_else(
            || format!("{source_id} in Provider {provider_id}"),
            ToString::to_string,
        ))
        .bind(given_description(None))
        .bind(source_id)
        .bind(provider_id)
        .bind(project_id)
        .execute(&mut *conn)
        .await;
        match inserted {
            Ok(_) => return Ok((id, false)),
            Err(e)
                if attempt == 0
                    && e.as_database_error()
                        .is_some_and(|d| d.is_unique_violation()) => {}
            Err(e) => return Err(e),
        }
    }
    Err(sqlx::Error::RowNotFound)
}

/// Writes a provider's view of a user: what is not given keeps the stored value, an empty email
/// clears it, a new user is human unless typed. `restore` also undeletes a deleted user; else a
/// deleted user is left alone. Returns `Some(created)` if the row was written.
async fn upsert_provider_user(
    user: &CatalogUserRoleAssignmentUser<'_>,
    existing: Option<&UserRow>,
    restore: bool,
    conn: &mut MySqlConnection,
) -> Result<Option<bool>, sqlx::Error> {
    let id = user.user_id.to_string();
    let email = |existing: Option<&str>| match user.email {
        None => existing.map(ToString::to_string),
        Some("") => None,
        Some(email) => Some(email.to_string()),
    };
    let Some(existing) = existing else {
        let inserted = sqlx::query(
            "INSERT INTO users (id, name, email, last_updated_with, user_type)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(&id)
        .bind(user.name)
        .bind(email(None))
        .bind(last_updated_with_db(user.updated_with))
        .bind(user_type_db(user.user_type.unwrap_or(
            lakekeeper::api::management::v1::user::UserType::Human,
        )))
        .execute(&mut *conn)
        .await;
        return match inserted {
            Ok(_) => Ok(Some(true)),
            // Another transaction created the user since it was read; it has committed, because
            // the insert waited for it. The user is merged as an existing one.
            Err(e)
                if e.as_database_error()
                    .is_some_and(|d| d.is_unique_violation()) =>
            {
                let Some(created) = lock_users(std::slice::from_ref(&id), conn)
                    .await?
                    .remove(&id)
                else {
                    return Err(e);
                };
                update_provider_user(user, &created, restore, conn).await
            }
            Err(e) => Err(e),
        };
    };
    update_provider_user(user, existing, restore, conn).await
}

/// The update half of [`upsert_provider_user`]: merges what the provider gives into the stored
/// row. Returns `Some(false)` if the row changed.
async fn update_provider_user(
    user: &CatalogUserRoleAssignmentUser<'_>,
    existing: &UserRow,
    restore: bool,
    conn: &mut MySqlConnection,
) -> Result<Option<bool>, sqlx::Error> {
    let id = user.user_id.to_string();
    let email = |existing: Option<&str>| match user.email {
        None => existing.map(ToString::to_string),
        Some("") => None,
        Some(email) => Some(email.to_string()),
    };
    if existing.is_deleted() && !restore {
        return Ok(None);
    }
    let name = user.name.or(existing.name());
    let new_email = email(existing.email());
    let user_type = user.user_type.unwrap_or(existing.user_type());
    let changed = name != existing.name()
        || new_email.as_deref() != existing.email()
        || user_type != existing.user_type()
        || existing.is_deleted();
    if !changed {
        return Ok(None);
    }
    sqlx::query(
        "UPDATE users SET name = ?, email = ?, last_updated_with = ?, user_type = ?,
             deleted_at = NULL
         WHERE id = ?",
    )
    .bind(name)
    .bind(new_email)
    .bind(last_updated_with_db(user.updated_with))
    .bind(user_type_db(user_type))
    .bind(&id)
    .execute(conn)
    .await?;
    Ok(Some(false))
}

/// Makes the members of the role with `role`'s ident exactly `members`: upserts the role and
/// the users, removes the other members and adds the missing ones. Deleted users stay deleted
/// and get no assignment.
pub(crate) async fn sync_role_members_by_ident(
    project_id: &ProjectId,
    role: &CatalogRoleForAssignment<'_>,
    members: UniqueMembers<'_, '_>,
    conn: &mut MySqlConnection,
) -> Result<SyncRoleMembersResult, SyncRoleMembersError> {
    let backend = |e: sqlx::Error| SyncRoleMembersError::from(backend_error(e));
    // Written and returned at the stored precision.
    let synced_at = chrono::SubsecRound::trunc_subsecs(chrono::Utc::now(), 6);
    let user_ids: Vec<String> = members.iter().map(|m| m.user_id.to_string()).collect();

    // Users first, in id order. The locked rows are what the lifecycle events report as before.
    let mut before = lock_users(&user_ids, conn).await.map_err(backend)?;
    let (role_id, role_updated) = upsert_provider_role(
        project_id.as_str(),
        role.ident.provider_id().as_str(),
        role.ident.source_id().as_str(),
        role.name,
        role.description,
        conn,
    )
    .await
    .map_err(role_upsert_error::<SyncRoleMembersError>)?;

    let mut written = Vec::new();
    let mut ordered: Vec<&CatalogUserRoleAssignmentUser<'_>> = members.iter().collect();
    ordered.sort_by_key(|m| m.user_id.to_string());
    for member in ordered {
        let id = member.user_id.to_string();
        if let Some(created) = upsert_provider_user(member, before.get(&id), false, conn)
            .await
            .map_err(backend)?
        {
            written.push((id, created));
        }
    }

    // A member that another transaction created and deleted after the first read is a deleted
    // user now: it gets no assignment. The rows are locked by this transaction by now.
    let deleted_ids: HashSet<String> = lock_users(&user_ids, conn)
        .await
        .map_err(backend)?
        .into_iter()
        .filter(|(_, user)| user.is_deleted())
        .map(|(id, _)| id)
        .collect();

    let current: Vec<String> =
        sqlx::query_scalar("SELECT user_id FROM role_assignment WHERE role_id = ? FOR UPDATE")
            .bind(role_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(backend)?;
    let wanted: HashSet<&String> = user_ids.iter().collect();
    let removed: Vec<String> = current
        .iter()
        .filter(|id| !wanted.contains(id))
        .cloned()
        .collect();
    if !removed.is_empty() {
        // `AssertSqlSafe`: only constants are interpolated.
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM role_assignment WHERE role_id = ? AND user_id {IN_STRINGS}"
        )))
        .bind(role_id)
        .bind(strings_json(&removed))
        .execute(&mut *conn)
        .await
        .map_err(backend)?;
    }
    let current: HashSet<&String> = current.iter().collect();
    let added: Vec<String> = user_ids
        .iter()
        .filter(|id| !current.contains(id) && !deleted_ids.contains(*id))
        .cloned()
        .collect();
    for user_id in &added {
        sqlx::query("INSERT INTO role_assignment (user_id, role_id) VALUES (?, ?)")
            .bind(user_id)
            .bind(role_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
    }
    sqlx::query(
        "INSERT INTO role_members_sync (role_id, synced_at) VALUES (?, ?)
         ON DUPLICATE KEY UPDATE synced_at = VALUES(synced_at)",
    )
    .bind(role_id)
    .bind(synced_at.naive_utc())
    .execute(&mut *conn)
    .await
    .map_err(backend)?;

    let written_ids: Vec<String> = written.iter().map(|(id, _)| id.clone()).collect();
    let mut after = lock_users(&written_ids, conn).await.map_err(backend)?;
    let mut user_writes = Vec::with_capacity(written.len());
    for (id, created) in written {
        let row = after.remove(&id).ok_or_else(|| {
            DatabaseIntegrityError::new(format!("user `{id}` written by the sync is missing"))
        })?;
        if let Some(write) = user_write(created, row, before.remove(&id))
            .map_err(|e| backend_error_from_model(&e))?
        {
            user_writes.push(write);
        }
    }

    let mut skipped: Vec<String> = deleted_ids.into_iter().collect();
    skipped.sort();
    Ok(SyncRoleMembersResult {
        role_id: RoleId::new(role_id),
        added: assigned_users(added)?,
        removed: assigned_users(removed)?,
        skipped_deleted: assigned_users(skipped)?,
        synced_at,
        user_writes,
        role_updated,
    })
}

fn backend_error_from_model(e: &lakekeeper::service::IcebergErrorResponse) -> CatalogBackendError {
    CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(e.error.message.clone()))
}

/// Makes the roles of `provider_id` the user is assigned to in the project exactly `roles`:
/// upserts the user and the roles, removes the other assignments of the provider, adds the
/// missing ones and records the sync. For [`SyncFor::OtherUser`] the user must be live and have
/// a sync record, else [`NoSyncRecord`], with nothing written.
pub(crate) async fn sync_user_role_assignments_by_provider(
    user: &CatalogUserRoleAssignmentUser<'_>,
    sync_for: SyncFor,
    project_id: &ProjectId,
    provider_id: &RoleProviderId,
    roles: UniqueRoles<'_, '_>,
    conn: &mut MySqlConnection,
) -> Result<SyncUserRoleAssignmentsResult, SyncUserRoleAssignmentsError> {
    let synced_at = chrono::SubsecRound::trunc_subsecs(chrono::Utc::now(), 6);
    let id = user.user_id.to_string();
    let before = lock_users(std::slice::from_ref(&id), conn)
        .await
        .map_err(user_sync_error)?
        .remove(&id);

    if sync_for == SyncFor::OtherUser {
        let live = before.as_ref().is_some_and(|user| !user.is_deleted());
        let has_record: bool = live
            && sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM role_assignment_sync
                     WHERE user_id = ? AND project_id = ? AND provider_id = ?)",
            )
            .bind(&id)
            .bind(project_id.as_str())
            .bind(provider_id.as_str())
            .fetch_one(&mut *conn)
            .await
            .map_err(user_sync_error)?;
        if !has_record {
            return Err(NoSyncRecord::new().into());
        }
    }

    let sync = UserSync::builder()
        .user(user)
        .sync_for(sync_for)
        .project_id(project_id)
        .provider_id(provider_id)
        .roles(&roles)
        .synced_at(synced_at)
        .before(before.as_ref())
        .build();
    let written = match sync_for {
        SyncFor::Caller => write_user_assignments(&sync, conn).await?,
        // The record can be gone when it is refreshed; the savepoint keeps `NoSyncRecord`
        // write-free.
        SyncFor::OtherUser => {
            let mut savepoint = conn.begin().await.map_err(user_sync_error)?;
            let written = write_user_assignments(&sync, &mut savepoint).await;
            if written.is_ok() {
                savepoint.commit().await.map_err(user_sync_error)?;
            } else {
                savepoint.rollback().await.map_err(user_sync_error)?;
            }
            written?
        }
    };

    let user_write = match written.user_created {
        None => None,
        Some(created) => {
            let after = lock_users(std::slice::from_ref(&id), conn)
                .await
                .map_err(user_sync_error)?
                .remove(&id)
                .ok_or_else(|| {
                    DatabaseIntegrityError::new(format!(
                        "user `{id}` written by the sync is missing"
                    ))
                })?;
            user_write(created, after, before).map_err(|e| backend_error_from_model(&e))?
        }
    };

    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());
    let mut role_ids_by_source = written.role_ids_by_source;
    let requested_roles = roles
        .iter()
        .filter_map(|r| {
            role_ids_by_source
                .remove(r.ident.source_id().as_str())
                .map(|role_id| AssignedRole {
                    role_id: RoleId::new(role_id),
                    role_ident: Arc::clone(r.ident),
                    project_id: Arc::clone(&arc_project_id),
                })
        })
        .collect();
    let all_assignments = list_role_assignments_for_user(user.user_id, conn).await?;
    Ok(SyncUserRoleAssignmentsResult {
        added: written.added_ids.into_iter().map(RoleId::new).collect(),
        removed: written.removed_ids.into_iter().map(RoleId::new).collect(),
        requested_roles,
        synced_at,
        all_roles: all_assignments.roles,
        provider_sync_times: all_assignments.provider_sync_times,
        user_write,
        updated_roles: written
            .updated_role_ids
            .into_iter()
            .map(RoleId::new)
            .collect(),
    })
}

/// The writes of the user-centric sync.
struct UserAssignmentWrites {
    added_ids: Vec<Uuid>,
    removed_ids: Vec<Uuid>,
    role_ids_by_source: HashMap<String, Uuid>,
    /// Whether the user was created (`Some(true)`) or changed (`Some(false)`).
    user_created: Option<bool>,
    /// The existing roles whose name or description changed.
    updated_role_ids: Vec<Uuid>,
}

/// The inputs of one user-centric sync.
#[derive(typed_builder::TypedBuilder)]
struct UserSync<'a, 'r> {
    user: &'a CatalogUserRoleAssignmentUser<'a>,
    sync_for: SyncFor,
    project_id: &'a ProjectId,
    provider_id: &'a RoleProviderId,
    roles: &'a UniqueRoles<'r, 'r>,
    synced_at: chrono::DateTime<chrono::Utc>,
    before: Option<&'a UserRow>,
}

async fn write_user_assignments(
    sync: &UserSync<'_, '_>,
    conn: &mut MySqlConnection,
) -> Result<UserAssignmentWrites, SyncUserRoleAssignmentsError> {
    let UserSync {
        user,
        sync_for,
        project_id,
        provider_id,
        roles,
        synced_at,
        before,
    } = *sync;
    let id = user.user_id.to_string();
    let user_created = upsert_provider_user(user, before, true, conn)
        .await
        .map_err(user_sync_error)?;

    // Roles in source id order.
    let mut ordered: Vec<&CatalogRoleForAssignment<'_>> = roles.iter().collect();
    ordered.sort_by_key(|r| r.ident.source_id().as_str().to_string());
    let mut role_ids_by_source = HashMap::with_capacity(ordered.len());
    let mut updated_role_ids = Vec::new();
    for role in ordered {
        let (role_id, updated) = upsert_provider_role(
            project_id.as_str(),
            provider_id.as_str(),
            role.ident.source_id().as_str(),
            role.name,
            role.description,
            conn,
        )
        .await
        .map_err(user_sync_error)?;
        if updated {
            updated_role_ids.push(role_id);
        }
        role_ids_by_source.insert(role.ident.source_id().as_str().to_string(), role_id);
    }
    let wanted: HashSet<Uuid> = role_ids_by_source.values().copied().collect();

    let current: Vec<Uuid> = sqlx::query_scalar::<_, Hyphenated>(
        "SELECT ra.role_id FROM role_assignment ra
         INNER JOIN role r ON r.id = ra.role_id
         WHERE ra.user_id = ? AND r.provider_id = ? AND r.project_id = ?
         FOR UPDATE",
    )
    .bind(&id)
    .bind(provider_id.as_str())
    .bind(project_id.as_str())
    .fetch_all(&mut *conn)
    .await
    .map_err(user_sync_error)?
    .into_iter()
    .map(Hyphenated::into_uuid)
    .collect();
    let removed_ids: Vec<Uuid> = current
        .iter()
        .filter(|r| !wanted.contains(r))
        .copied()
        .collect();
    if !removed_ids.is_empty() {
        // `AssertSqlSafe`: only constants are interpolated.
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM role_assignment WHERE user_id = ? AND role_id {IN_IDS}"
        )))
        .bind(&id)
        .bind(ids_json(removed_ids.iter().copied()))
        .execute(&mut *conn)
        .await
        .map_err(user_sync_error)?;
    }
    let current: HashSet<Uuid> = current.into_iter().collect();
    let mut added_ids: Vec<Uuid> = wanted.difference(&current).copied().collect();
    added_ids.sort_unstable();
    for role_id in &added_ids {
        sqlx::query("INSERT INTO role_assignment (user_id, role_id) VALUES (?, ?)")
            .bind(&id)
            .bind(role_id)
            .execute(&mut *conn)
            .await
            .map_err(user_sync_error)?;
    }

    if sync_for == SyncFor::Caller {
        sqlx::query(
            "INSERT INTO role_assignment_sync (user_id, project_id, provider_id, synced_at)
             VALUES (?, ?, ?, ?)
             ON DUPLICATE KEY UPDATE synced_at = VALUES(synced_at)",
        )
        .bind(&id)
        .bind(project_id.as_str())
        .bind(provider_id.as_str())
        .bind(synced_at.naive_utc())
        .execute(&mut *conn)
        .await
        .map_err(user_sync_error)?;
    } else {
        // Locked, so a concurrent role delete either expired it before or waits.
        let exists = sqlx::query(
            "SELECT user_id FROM role_assignment_sync
             WHERE user_id = ? AND project_id = ? AND provider_id = ? FOR UPDATE",
        )
        .bind(&id)
        .bind(project_id.as_str())
        .bind(provider_id.as_str())
        .fetch_optional(&mut *conn)
        .await
        .map_err(user_sync_error)?;
        if exists.is_none() {
            return Err(NoSyncRecord::new().into());
        }
        sqlx::query(
            "UPDATE role_assignment_sync SET synced_at = ?
             WHERE user_id = ? AND project_id = ? AND provider_id = ?",
        )
        .bind(synced_at.naive_utc())
        .bind(&id)
        .bind(project_id.as_str())
        .bind(provider_id.as_str())
        .execute(&mut *conn)
        .await
        .map_err(user_sync_error)?;
    }

    Ok(UserAssignmentWrites {
        added_ids,
        removed_ids,
        role_ids_by_source,
        user_created,
        updated_role_ids,
    })
}

fn assigned_role(row: &MySqlRow) -> AssignedRole {
    AssignedRole {
        role_id: RoleId::new(uuid_of(row, "role_id")),
        role_ident: Arc::new(RoleIdent::from_db_unchecked(
            row.get::<String, _>("provider_id"),
            row.get::<String, _>("source_id"),
        )),
        project_id: Arc::new(ProjectId::from_db_unchecked(
            row.get::<String, _>("project_id"),
        )),
    }
}

/// The user's effective roles (direct and through nesting) with the user's provider sync
/// times, including providers synced without a role.
pub(crate) async fn list_role_assignments_for_user(
    user_id: &UserId,
    conn: &mut MySqlConnection,
) -> Result<ListUserRoleAssignmentsResult, CatalogBackendError> {
    let id = user_id.to_string();
    // One statement: the roles and the sync times are read together, so a sync that commits
    // meanwhile cannot pair roles of one state with the sync time of another.
    let rows = sqlx::query(
        "WITH RECURSIVE effective_roles (role_id) AS (
                 SELECT role_id FROM role_assignment WHERE user_id = ?
             UNION
                 SELECT rm.parent_role_id FROM role_membership rm
                 INNER JOIN effective_roles er ON rm.member_role_id = er.role_id
         )
         SELECT 'role' AS kind, r.id AS role_id, r.source_id, r.provider_id, r.project_id,
             NULL AS synced_at
         FROM effective_roles er INNER JOIN role r ON r.id = er.role_id
         UNION ALL
         SELECT 'sync', NULL, NULL, provider_id, project_id, synced_at
         FROM role_assignment_sync WHERE user_id = ?",
    )
    .bind(&id)
    .bind(&id)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    let mut roles = Vec::new();
    let mut provider_sync_times = Vec::new();
    for row in &rows {
        if row.get::<String, _>("kind") == "role" {
            roles.push(assigned_role(row));
        } else {
            provider_sync_times.push(UserProviderSyncInfo {
                project_id: Arc::new(ProjectId::from_db_unchecked(
                    row.get::<String, _>("project_id"),
                )),
                provider_id: RoleProviderId::new_unchecked(row.get::<String, _>("provider_id")),
                synced_at: row.get::<chrono::NaiveDateTime, _>("synced_at").and_utc(),
            });
        }
    }
    Ok(ListUserRoleAssignmentsResult {
        roles,
        provider_sync_times,
    })
}

/// The roles the user is assigned to directly, in every project.
pub(crate) async fn list_direct_role_assignments_for_user(
    user_id: &UserId,
    conn: &mut MySqlConnection,
) -> Result<Vec<AssignedRole>, CatalogBackendError> {
    Ok(sqlx::query(
        "SELECT r.id AS role_id, r.source_id, r.provider_id, r.project_id
         FROM role_assignment ra INNER JOIN role r ON r.id = ra.role_id
         WHERE ra.user_id = ?",
    )
    .bind(user_id.to_string())
    .fetch_all(conn)
    .await
    .map_err(backend_error)?
    .iter()
    .map(assigned_role)
    .collect())
}

/// Every role each of `role_ids` is a member of, transitively, without the role itself. Every
/// seed has an entry.
pub(crate) async fn list_role_ancestors(
    role_ids: &[RoleId],
    conn: &mut MySqlConnection,
) -> Result<HashMap<RoleId, Vec<AssignedRole>>, CatalogBackendError> {
    let mut by_seed: HashMap<RoleId, Vec<AssignedRole>> = role_ids
        .iter()
        .map(|role_id| (*role_id, Vec::new()))
        .collect();
    if role_ids.is_empty() {
        return Ok(by_seed);
    }
    // `UNION` ends the walk on a cycle too.
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "WITH RECURSIVE ancestors (seed, role_id) AS (
                 SELECT member_role_id, parent_role_id FROM role_membership
                 WHERE member_role_id {IN_IDS}
             UNION
                 SELECT a.seed, rm.parent_role_id FROM role_membership rm
                 INNER JOIN ancestors a ON rm.member_role_id = a.role_id
         )
         SELECT a.seed, r.id AS role_id, r.source_id, r.provider_id, r.project_id
         FROM ancestors a INNER JOIN role r ON r.id = a.role_id"
    )))
    .bind(ids_json(role_ids.iter().map(|id| **id)))
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    for row in &rows {
        by_seed
            .entry(RoleId::new(uuid_of(row, "seed")))
            .or_default()
            .push(assigned_role(row));
    }
    Ok(by_seed)
}

/// The role with its direct user members and the time of its last member sync.
async fn role_members(
    filter: &str,
    bind: impl FnOnce(
        sqlx::query::Query<'_, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    ) -> sqlx::query::Query<'_, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    conn: &mut MySqlConnection,
) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
    // `AssertSqlSafe`: only the caller's constant filter is interpolated.
    let sql = format!(
        "SELECT r.id AS role_id, r.source_id, r.provider_id, r.project_id, ra.user_id,
             rms.synced_at
         FROM role r
         LEFT JOIN role_assignment ra ON ra.role_id = r.id
         LEFT JOIN role_members_sync rms ON rms.role_id = r.id
         WHERE {filter}"
    );
    let rows = bind(sqlx::query(AssertSqlSafe(sql)))
        .fetch_all(conn)
        .await
        .map_err(backend_error)?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let role = assigned_role(first);
    let members = assigned_users(
        rows.iter()
            .filter_map(|row| row.get::<Option<String>, _>("user_id")),
    )
    .map_err(CatalogBackendError::new_unexpected)?;
    Ok(Some(ListRoleMembersResult {
        role_id: role.role_id,
        project_id: role.project_id,
        role_ident: role.role_ident,
        members,
        last_synced_at: first
            .get::<Option<chrono::NaiveDateTime>, _>("synced_at")
            .map(|t| t.and_utc()),
    }))
}

pub(crate) async fn list_role_assignments_for_role(
    role_id: RoleId,
    conn: &mut MySqlConnection,
) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
    role_members("r.id = ?", |q| q.bind(*role_id), conn).await
}

pub(crate) async fn list_role_assignments_for_role_by_ident(
    project_id: &ProjectId,
    role_ident: &RoleIdent,
    conn: &mut MySqlConnection,
) -> Result<Option<ListRoleMembersResult>, CatalogBackendError> {
    let project_id = project_id.to_string();
    let provider_id = role_ident.provider_id().as_str().to_string();
    let source_id = role_ident.source_id().as_str().to_string();
    role_members(
        "r.project_id = ? AND r.provider_id = ? AND r.source_id = ?",
        |q| q.bind(project_id).bind(provider_id).bind(source_id),
        conn,
    )
    .await
}

/// A wait for a membership lock that timed out, or a deadlock, as the retryable
/// [`RoleMembershipLockTimeout`].
fn lock_timeout(project_id: &ArcProjectId) -> impl FnOnce(sqlx::Error) -> AddRoleMembersError {
    let project_id = project_id.clone();
    move |e| {
        let number = e
            .as_database_error()
            .and_then(|db| db.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(sqlx::mysql::MySqlDatabaseError::number);
        // 1205: lock wait timeout. 1213: deadlock.
        if matches!(number, Some(1205 | 1213)) {
            RoleMembershipLockTimeout::new(project_id).into()
        } else {
            backend_error(e).into()
        }
    }
}

fn managed(provider: &RoleProviderId) -> bool {
    provider.is_lakekeeper() || provider.is_system()
}

/// Adds role members to `parent_role_id`. Membership writes of a project serialize on its row
/// of `role_membership_lock`, so two adds cannot together close a cycle. Rejects a member that
/// is the parent or already its ancestor, and an edge that makes a nesting chain longer than
/// `max_depth`. Returns the members newly added.
pub(crate) async fn add_role_members(
    project_id: &ArcProjectId,
    parent_role_id: RoleId,
    member_role_ids: &[RoleId],
    max_depth: usize,
    conn: &mut MySqlConnection,
) -> Result<AddRoleMembersResult, AddRoleMembersError> {
    // A bounded wait: a stuck lock fails fast with a retryable error.
    sqlx::query(
        "SET STATEMENT innodb_lock_wait_timeout = 3 FOR
         INSERT INTO role_membership_lock (project_id) VALUES (?)
         ON DUPLICATE KEY UPDATE project_id = project_id",
    )
    .bind(project_id.as_str())
    .execute(&mut *conn)
    .await
    .map_err(lock_timeout(project_id))?;

    let mut seen = HashSet::with_capacity(member_role_ids.len());
    let members: Vec<RoleId> = member_role_ids
        .iter()
        .filter(|r| seen.insert(***r))
        .copied()
        .collect();
    let mut wanted: Vec<Uuid> = members.iter().map(|r| **r).collect();
    wanted.push(*parent_role_id);
    // A concurrent delete of a role waits until this transaction ends.
    // `AssertSqlSafe`: only constants are interpolated.
    let provider_by_id: HashMap<Uuid, String> = sqlx::query(AssertSqlSafe(format!(
        "SET STATEMENT innodb_lock_wait_timeout = 3 FOR
         SELECT id, provider_id FROM role WHERE project_id = ? AND id {IN_IDS} LOCK IN SHARE MODE"
    )))
    .bind(project_id.as_str())
    .bind(ids_json(wanted))
    .fetch_all(&mut *conn)
    .await
    .map_err(lock_timeout(project_id))?
    .iter()
    .map(|row| (uuid_of(row, "id"), row.get::<String, _>("provider_id")))
    .collect();
    let validate = |role_id: RoleId| -> Result<(), AddRoleMembersError> {
        let Some(provider) = provider_by_id.get(&*role_id) else {
            return Err(RoleIdNotFoundInProject::new(role_id, project_id.clone()).into());
        };
        let provider = RoleProviderId::new_unchecked(provider.clone());
        if !managed(&provider) {
            return Err(RoleNotManuallyAssignable::new(role_id, provider).into());
        }
        Ok(())
    };
    validate(parent_role_id)?;
    if members.is_empty() {
        return Ok(AddRoleMembersResult { added: Vec::new() });
    }
    for member in &members {
        validate(*member)?;
    }

    if let Some(member) = members.iter().find(|m| ***m == *parent_role_id) {
        return Err(RoleMembershipCycle::new(parent_role_id, *member).into());
    }
    let members_json = ids_json(members.iter().map(|m| **m));
    // `AssertSqlSafe`: only constants are interpolated.
    let cycle: Option<Hyphenated> = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH RECURSIVE ancestors (role_id) AS (
                 SELECT parent_role_id FROM role_membership WHERE member_role_id = ?
             UNION
                 SELECT rm.parent_role_id FROM role_membership rm
                 INNER JOIN ancestors a ON rm.member_role_id = a.role_id
         )
         SELECT role_id FROM ancestors WHERE role_id {IN_IDS} LIMIT 1"
    )))
    .bind(*parent_role_id)
    .bind(&members_json)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| AddRoleMembersError::from(backend_error(e)))?;
    if let Some(member) = cycle {
        return Err(
            RoleMembershipCycle::new(parent_role_id, RoleId::new(member.into_uuid())).into(),
        );
    }

    // The longest chain through a new edge `parent -> member` is the longest chain above the
    // parent, plus one, plus the longest below the member. Cycles are ruled out, so both walks
    // end; the depth guards bound them anyway.
    let max_depth_bound = i64::try_from(max_depth).unwrap_or(i64::MAX);
    // `AssertSqlSafe`: only constants are interpolated.
    let too_deep: Option<Hyphenated> = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH RECURSIVE
         up (role_id, d) AS (
                 SELECT CAST(? AS UUID), 0
             UNION ALL
                 SELECT rm.parent_role_id, up.d + 1 FROM role_membership rm
                 INNER JOIN up ON rm.member_role_id = up.role_id
                 WHERE up.d < ?
         ),
         down (seed, role_id, d) AS (
                 SELECT id, id, 0 FROM role WHERE id {IN_IDS}
             UNION ALL
                 SELECT down.seed, rm.member_role_id, down.d + 1 FROM role_membership rm
                 INNER JOIN down ON rm.parent_role_id = down.role_id
                 WHERE down.d < ?
         )
         SELECT down.seed FROM down
         GROUP BY down.seed
         HAVING (SELECT MAX(d) FROM up) + 1 + MAX(down.d) > ?
         LIMIT 1"
    )))
    .bind(parent_role_id.to_string())
    .bind(max_depth_bound)
    .bind(&members_json)
    .bind(max_depth_bound)
    .bind(max_depth_bound)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| AddRoleMembersError::from(backend_error(e)))?;
    if let Some(member) = too_deep {
        return Err(RoleMembershipDepthExceeded::new(
            parent_role_id,
            RoleId::new(member.into_uuid()),
            max_depth,
        )
        .into());
    }

    // Edges already present are skipped. The role version is not bumped: effective-role
    // freshness comes from cache invalidation.
    // `AssertSqlSafe`: only constants are interpolated.
    let existing: HashSet<Uuid> = sqlx::query_scalar::<_, Hyphenated>(AssertSqlSafe(format!(
        "SELECT member_role_id FROM role_membership
         WHERE parent_role_id = ? AND member_role_id {IN_IDS} FOR UPDATE"
    )))
    .bind(*parent_role_id)
    .bind(&members_json)
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| AddRoleMembersError::from(backend_error(e)))?
    .into_iter()
    .map(Hyphenated::into_uuid)
    .collect();
    let mut added = Vec::new();
    for member in members.iter().filter(|m| !existing.contains(&***m)) {
        sqlx::query("INSERT INTO role_membership (parent_role_id, member_role_id) VALUES (?, ?)")
            .bind(*parent_role_id)
            .bind(**member)
            .execute(&mut *conn)
            .await
            .map_err(|e| AddRoleMembersError::from(backend_error(e)))?;
        added.push(*member);
    }
    Ok(AddRoleMembersResult { added })
}

/// Removes role members of `parent_role_id` and returns those that were members. A remove
/// cannot create a cycle, so it takes no membership lock.
pub(crate) async fn remove_role_members(
    parent_role_id: RoleId,
    member_role_ids: &[RoleId],
    conn: &mut MySqlConnection,
) -> Result<RemoveRoleMembersResult, RemoveRoleMembersError> {
    if member_role_ids.is_empty() {
        return Ok(RemoveRoleMembersResult {
            removed: Vec::new(),
        });
    }
    let members_json = ids_json(member_role_ids.iter().map(|m| **m));
    // `AssertSqlSafe`: only constants are interpolated.
    let removed: Vec<RoleId> = sqlx::query_scalar::<_, Hyphenated>(AssertSqlSafe(format!(
        "SELECT member_role_id FROM role_membership
         WHERE parent_role_id = ? AND member_role_id {IN_IDS} FOR UPDATE"
    )))
    .bind(*parent_role_id)
    .bind(&members_json)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .into_iter()
    .map(|id| RoleId::new(id.into_uuid()))
    .collect();
    if !removed.is_empty() {
        // `AssertSqlSafe`: only constants are interpolated.
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM role_membership WHERE parent_role_id = ? AND member_role_id {IN_IDS}"
        )))
        .bind(*parent_role_id)
        .bind(&members_json)
        .execute(conn)
        .await
        .map_err(backend_error)?;
    }
    Ok(RemoveRoleMembersResult { removed })
}

/// Assigns users to a catalog-managed role of the project and returns those newly assigned.
/// Fails without writing if the role is not in the project or not managed, or a user is missing
/// or deleted.
pub(crate) async fn add_user_role_assignments(
    project_id: &ArcProjectId,
    role_id: RoleId,
    user_ids: &[UserId],
    conn: &mut MySqlConnection,
) -> Result<AddUserRoleAssignmentsResult, AddUserRoleAssignmentsError> {
    let backend = |e: sqlx::Error| AddUserRoleAssignmentsError::from(backend_error(e));
    let ids: Vec<String> = user_ids.iter().map(ToString::to_string).collect();
    // Users, then the role, so a concurrent user or role delete cannot leave a dangling
    // assignment: the user foreign key is satisfied by a deleted user.
    // `AssertSqlSafe`: only constants are interpolated.
    let live: HashSet<String> = sqlx::query(AssertSqlSafe(format!(
        "SELECT id, deleted_at IS NULL AS live FROM users WHERE id {IN_STRINGS}
         ORDER BY id LOCK IN SHARE MODE"
    )))
    .bind(strings_json(&ids))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?
    .iter()
    .filter(|row| row.get::<bool, _>("live"))
    .map(|row| row.get("id"))
    .collect();
    let provider: Option<String> = sqlx::query_scalar(
        "SELECT provider_id FROM role WHERE id = ? AND project_id = ? FOR UPDATE",
    )
    .bind(*role_id)
    .bind(project_id.as_str())
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend)?;
    let Some(provider) = provider else {
        return Err(RoleIdNotFoundInProject::new(role_id, project_id.clone()).into());
    };
    let provider = RoleProviderId::new_unchecked(provider);
    if !managed(&provider) {
        return Err(RoleNotManuallyAssignable::new(role_id, provider).into());
    }
    if let Some((missing, _)) = user_ids
        .iter()
        .zip(&ids)
        .find(|(_, id)| !live.contains(*id))
    {
        return Err(RoleAssignmentUserNotFound::new(missing.clone()).into());
    }
    // `AssertSqlSafe`: only constants are interpolated.
    let existing: HashSet<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT user_id FROM role_assignment WHERE role_id = ? AND user_id {IN_STRINGS} FOR UPDATE"
    )))
    .bind(*role_id)
    .bind(strings_json(&ids))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend)?
    .into_iter()
    .collect();
    let mut added = Vec::new();
    for (user_id, id) in user_ids.iter().zip(&ids) {
        if existing.contains(id) {
            continue;
        }
        sqlx::query("INSERT INTO role_assignment (user_id, role_id) VALUES (?, ?)")
            .bind(id)
            .bind(*role_id)
            .execute(&mut *conn)
            .await
            .map_err(backend)?;
        added.push(user_id.clone());
    }
    Ok(AddUserRoleAssignmentsResult { added })
}

/// Removes user assignments of the role and returns the users that were assigned.
pub(crate) async fn remove_user_role_assignments(
    role_id: RoleId,
    user_ids: &[UserId],
    conn: &mut MySqlConnection,
) -> Result<RemoveUserRoleAssignmentsResult, RemoveUserRoleAssignmentsError> {
    if user_ids.is_empty() {
        return Ok(RemoveUserRoleAssignmentsResult {
            removed: Vec::new(),
        });
    }
    let ids: Vec<String> = user_ids.iter().map(ToString::to_string).collect();
    // `AssertSqlSafe`: only constants are interpolated.
    let assigned: HashSet<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT user_id FROM role_assignment WHERE role_id = ? AND user_id {IN_STRINGS} FOR UPDATE"
    )))
    .bind(*role_id)
    .bind(strings_json(&ids))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .into_iter()
    .collect();
    if !assigned.is_empty() {
        // `AssertSqlSafe`: only constants are interpolated.
        sqlx::query(AssertSqlSafe(format!(
            "DELETE FROM role_assignment WHERE role_id = ? AND user_id {IN_STRINGS}"
        )))
        .bind(*role_id)
        .bind(strings_json(&ids))
        .execute(conn)
        .await
        .map_err(backend_error)?;
    }
    Ok(RemoveUserRoleAssignmentsResult {
        removed: user_ids
            .iter()
            .zip(&ids)
            .filter(|(_, id)| assigned.contains(*id))
            .map(|(user_id, _)| user_id.clone())
            .collect(),
    })
}

/// The users whose effective roles change when role-membership edges with these member
/// endpoints are added or removed: those assigned to a member or to a role below one.
pub(crate) async fn affected_users_for_membership_edges(
    member_role_ids: &[Uuid],
    conn: &mut MySqlConnection,
) -> Result<Vec<UserId>, CatalogBackendError> {
    if member_role_ids.is_empty() {
        return Ok(Vec::new());
    }
    // `AssertSqlSafe`: only constants are interpolated.
    let rows: Vec<String> = sqlx::query_scalar(AssertSqlSafe(format!(
        "WITH RECURSIVE descendants (role_id) AS (
                 SELECT id FROM role WHERE id {IN_IDS}
             UNION
                 SELECT rm.member_role_id FROM role_membership rm
                 INNER JOIN descendants d ON rm.parent_role_id = d.role_id
         )
         SELECT DISTINCT user_id FROM role_assignment
         WHERE role_id IN (SELECT role_id FROM descendants)"
    )))
    .bind(ids_json(member_role_ids.iter().copied()))
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    rows.iter()
        .map(|id| user_id_from_db(id))
        .collect::<Result<Vec<_>, _>>()
        .map_err(CatalogBackendError::new_unexpected)
}

/// Deletes the users' sync records for the provider in the project, so the provider syncs them
/// again on their next request.
pub(crate) async fn expire_role_assignment_syncs(
    project_id: &ProjectId,
    provider_id: &RoleProviderId,
    user_ids: &[UserId],
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if user_ids.is_empty() {
        return Ok(());
    }
    let ids: Vec<String> = user_ids.iter().map(ToString::to_string).collect();
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM role_assignment_sync
         WHERE project_id = ? AND provider_id = ? AND user_id {IN_STRINGS}"
    )))
    .bind(project_id.as_str())
    .bind(provider_id.as_str())
    .bind(strings_json(&ids))
    .execute(conn)
    .await
    .map_err(backend_error)?;
    Ok(())
}

fn membership_entry(row: &MySqlRow) -> lakekeeper::service::RoleMembershipEntry {
    lakekeeper::service::RoleMembershipEntry {
        role_id: RoleId::new(uuid_of(row, "id")),
        role_ident: Arc::new(RoleIdent::from_db_unchecked(
            row.get::<String, _>("provider_id"),
            row.get::<String, _>("source_id"),
        )),
        name: row.get("name"),
        created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
    }
}

/// The direct members (`Members`) or parents (`MemberOf`) of a role.
pub(crate) async fn list_role_memberships(
    role_id: RoleId,
    direction: lakekeeper::service::RoleMembershipDirection,
    conn: &mut MySqlConnection,
) -> Result<Vec<lakekeeper::service::RoleMembershipEntry>, CatalogBackendError> {
    use lakekeeper::service::RoleMembershipDirection;

    let sql = match direction {
        RoleMembershipDirection::Members => {
            "SELECT r.id, r.source_id, r.provider_id, r.name, rm.created_at
             FROM role_membership rm INNER JOIN role r ON r.id = rm.member_role_id
             WHERE rm.parent_role_id = ? ORDER BY rm.member_role_id"
        }
        RoleMembershipDirection::MemberOf => {
            "SELECT r.id, r.source_id, r.provider_id, r.name, rm.created_at
             FROM role_membership rm INNER JOIN role r ON r.id = rm.parent_role_id
             WHERE rm.member_role_id = ? ORDER BY rm.parent_role_id"
        }
    };
    Ok(sqlx::query(sql)
        .bind(*role_id)
        .fetch_all(conn)
        .await
        .map_err(backend_error)?
        .iter()
        .map(membership_entry)
        .collect())
}

/// `(created_at, member_type, member_id)` of a role-members page token. The id half carries the
/// member type, so a token minted on a user row resumes into the role rows.
fn member_page_token(
    page_token: &lakekeeper::api::iceberg::v1::PageToken,
) -> lakekeeper::service::Result<Option<(chrono::NaiveDateTime, String, String)>> {
    use lakekeeper::service::InvalidPaginationToken;

    match page_token
        .as_option()
        .map(PaginateToken::<String>::try_from)
        .transpose()?
    {
        Some(PaginateToken::V1(V1PaginateToken { created_at, id })) => {
            let (member_type, member_id) = id.split_once(':').ok_or_else(|| {
                InvalidPaginationToken::new("Invalid role-members page token payload", &id)
            })?;
            Ok(Some((
                created_at.naive_utc(),
                member_type.to_string(),
                member_id.to_string(),
            )))
        }
        Some(PaginateToken::V2(_)) => {
            Err(InvalidPaginationToken::new("This token belongs to a subtree listing", "").into())
        }
        None => Ok(None),
    }
}

fn want_members(type_filter: Option<lakekeeper::service::RoleMemberKind>) -> (bool, bool) {
    use lakekeeper::service::RoleMemberKind;
    match type_filter {
        None => (true, true),
        Some(RoleMemberKind::User) => (true, false),
        Some(RoleMemberKind::Role) => (false, true),
    }
}

/// A page of role members from rows of `(created_at, member_type, member_id, user_name,
/// user_email, user_type, role_provider_id, role_source_id, role_name)`.
fn members_page(
    rows: &[MySqlRow],
) -> lakekeeper::service::Result<lakekeeper::service::ListCatalogRoleMembersPage> {
    use lakekeeper::service::{
        CatalogRoleMember, ErrorModel, ListCatalogRoleMembersPage, RoleMembershipEntry,
        UserMembershipEntry,
    };

    let mut members = Vec::with_capacity(rows.len());
    for row in rows {
        let member_type: String = row.get("member_type");
        let member_id: String = row.get("member_id");
        let created_at = row.get::<chrono::NaiveDateTime, _>("created_at").and_utc();
        let member = match member_type.as_str() {
            "user" => CatalogRoleMember::User(UserMembershipEntry {
                user_id: user_id_from_db(&member_id).map_err(|e| {
                    ErrorModel::internal(
                        "Stored role member has an unparseable user id",
                        "RoleMemberUserIdInvalid",
                        Some(Box::new(e)),
                    )
                })?,
                name: row.get("user_name"),
                email: row.get("user_email"),
                user_type: crate::user::user_type_from_db_value(row.get("user_type"))?,
            }),
            "role" => {
                let missing = |field: &str| {
                    ErrorModel::internal(
                        format!("Stored role member is missing its {field}"),
                        "RoleMemberIdentityMissing",
                        None,
                    )
                };
                CatalogRoleMember::Role(RoleMembershipEntry {
                    role_id: RoleId::new(Uuid::parse_str(&member_id).map_err(|e| {
                        ErrorModel::internal(
                            "Stored role member has an unparseable role id",
                            "RoleMemberRoleIdInvalid",
                            Some(Box::new(e)),
                        )
                    })?),
                    role_ident: Arc::new(RoleIdent::from_db_unchecked(
                        row.get::<Option<String>, _>("role_provider_id")
                            .ok_or_else(|| missing("provider_id"))?,
                        row.get::<Option<String>, _>("role_source_id")
                            .ok_or_else(|| missing("source_id"))?,
                    )),
                    name: row
                        .get::<Option<String>, _>("role_name")
                        .ok_or_else(|| missing("name"))?,
                    created_at,
                })
            }
            other => {
                return Err(ErrorModel::internal(
                    format!("Unexpected role member type '{other}'"),
                    "RoleMemberTypeInvalid",
                    None,
                )
                .into());
            }
        };
        members.push(member);
    }
    let next_page_token = rows.last().map(|row| {
        PaginateToken::V1(V1PaginateToken {
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
            id: format!(
                "{}:{}",
                row.get::<String, _>("member_type"),
                row.get::<String, _>("member_id")
            ),
        })
        .to_string()
    });
    Ok(ListCatalogRoleMembersPage {
        members,
        next_page_token,
    })
}

/// The keyset condition and order of a role-members page, after the `m` rows.
const MEMBERS_PAGE_TAIL: &str = "WHERE ? IS NULL
         OR (m.created_at, m.member_type, m.member_id) > (?, ? COLLATE utf8mb4_nopad_bin, ? COLLATE utf8mb4_nopad_bin)
     ORDER BY m.created_at, m.member_type, m.member_id
     LIMIT ?";

/// Direct members of `role_id` in the project: assigned users and member roles, one listing
/// keyset-paginated on `(created_at, member_type, member_id)`.
pub(crate) async fn list_direct_role_members_page(
    project_id: &ProjectId,
    role_id: RoleId,
    type_filter: Option<lakekeeper::service::RoleMemberKind>,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<lakekeeper::service::ListCatalogRoleMembersPage> {
    let page_size = lakekeeper::CONFIG.page_size_or_pagination_default(pagination.page_size);
    let (want_users, want_roles) = want_members(type_filter);
    let token = member_page_token(&pagination.page_token)?;
    let (token_ts, token_type, token_id) = token
        .map(|(a, b, c)| (Some(a), Some(b), Some(c)))
        .unwrap_or_default();
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT m.* FROM (
             SELECT ra.created_at, 'user' COLLATE utf8mb4_nopad_bin AS member_type,
                 ra.user_id COLLATE utf8mb4_nopad_bin AS member_id,
                 u.name AS user_name, u.email AS user_email, u.user_type,
                 NULL AS role_provider_id, NULL AS role_source_id, NULL AS role_name
             FROM role_assignment ra
             INNER JOIN role r ON r.id = ra.role_id
             INNER JOIN users u ON u.id = ra.user_id
             WHERE ra.role_id = ? AND r.project_id = ? AND ?
           UNION ALL
             SELECT rm.created_at, 'role' COLLATE utf8mb4_nopad_bin,
                 CAST(rm.member_role_id AS CHAR) COLLATE utf8mb4_nopad_bin,
                 NULL, NULL, NULL, r.provider_id, r.source_id, r.name
             FROM role_membership rm
             INNER JOIN role r ON r.id = rm.member_role_id
             WHERE rm.parent_role_id = ? AND r.project_id = ? AND ?
         ) m
         {MEMBERS_PAGE_TAIL}"
    )))
    .bind(*role_id)
    .bind(project_id.as_str())
    .bind(want_users)
    .bind(*role_id)
    .bind(project_id.as_str())
    .bind(want_roles)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_type)
    .bind(token_id)
    .bind(page_size)
    .fetch_all(conn)
    .await
    .map_err(|e| crate::dbutils::error_model(e, "Error listing the members of a role"))?;
    members_page(&rows)
}

/// Transitive members of `role_id` in the project: users assigned to it or to a role below it,
/// and the roles below it. A member reachable on several paths is listed once. Keyset-paginated
/// on the member's own creation time, which an edge removal cannot move.
pub(crate) async fn list_transitive_role_members_page(
    project_id: &ProjectId,
    role_id: RoleId,
    type_filter: Option<lakekeeper::service::RoleMemberKind>,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<lakekeeper::service::ListCatalogRoleMembersPage> {
    let page_size = lakekeeper::CONFIG.page_size_or_pagination_default(pagination.page_size);
    let (want_users, want_roles) = want_members(type_filter);
    let token = member_page_token(&pagination.page_token)?;
    let (token_ts, token_type, token_id) = token
        .map(|(a, b, c)| (Some(a), Some(b), Some(c)))
        .unwrap_or_default();
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "WITH RECURSIVE descendants (role_id) AS (
                 SELECT id FROM role WHERE id = ?
             UNION
                 SELECT rm.member_role_id FROM role_membership rm
                 INNER JOIN descendants d ON rm.parent_role_id = d.role_id
         )
         SELECT m.* FROM (
             SELECT DISTINCT u.created_at, 'user' COLLATE utf8mb4_nopad_bin AS member_type,
                 u.id COLLATE utf8mb4_nopad_bin AS member_id,
                 u.name AS user_name, u.email AS user_email, u.user_type,
                 NULL AS role_provider_id, NULL AS role_source_id, NULL AS role_name
             FROM role_assignment ra
             INNER JOIN role r ON r.id = ra.role_id
             INNER JOIN users u ON u.id = ra.user_id
             WHERE ra.role_id IN (SELECT role_id FROM descendants) AND r.project_id = ? AND ?
           UNION ALL
             SELECT r.created_at, 'role' COLLATE utf8mb4_nopad_bin,
                 CAST(r.id AS CHAR) COLLATE utf8mb4_nopad_bin,
                 NULL, NULL, NULL, r.provider_id, r.source_id, r.name
             FROM descendants d INNER JOIN role r ON r.id = d.role_id
             WHERE d.role_id <> ? AND r.project_id = ? AND ?
         ) m
         {MEMBERS_PAGE_TAIL}"
    )))
    .bind(*role_id)
    .bind(project_id.as_str())
    .bind(want_users)
    .bind(*role_id)
    .bind(project_id.as_str())
    .bind(want_roles)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_type)
    .bind(token_id)
    .bind(page_size)
    .fetch_all(conn)
    .await
    .map_err(|e| {
        crate::dbutils::error_model(e, "Error listing the transitive members of a role")
    })?;
    members_page(&rows)
}

/// The membership identity of the users: unknown and deleted ones are absent. The raw name,
/// without the placeholder for a nameless user.
pub(crate) async fn list_user_membership_entries(
    user_ids: &[UserId],
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<Vec<lakekeeper::service::UserMembershipEntry>> {
    use lakekeeper::service::{ErrorModel, UserMembershipEntry};

    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    let ids: Vec<String> = user_ids.iter().map(ToString::to_string).collect();
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT id, name, email, user_type FROM users WHERE id {IN_STRINGS} AND deleted_at IS NULL"
    )))
    .bind(strings_json(&ids))
    .fetch_all(conn)
    .await
    .map_err(|e| crate::dbutils::error_model(e, "Error fetching user membership identities"))?;
    rows.iter()
        .map(|row| {
            Ok(UserMembershipEntry {
                user_id: user_id_from_db(&row.get::<String, _>("id")).map_err(|e| {
                    ErrorModel::internal(
                        "Stored user has an unparseable id",
                        "UserIdInvalid",
                        Some(Box::new(e)),
                    )
                })?,
                name: row.get("name"),
                email: row.get("email"),
                user_type: crate::user::user_type_from_db_value(row.get("user_type"))?,
            })
        })
        .collect()
}

/// A page of role entries keyset-paginated on `(created_at, role id)`; `sql` takes the leading
/// binds, then `(token_ts, token_ts, token_ts, token_id, page_size)`.
async fn roles_page(
    sql: String,
    leading: Vec<String>,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    message: &str,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<lakekeeper::service::ListRolesPage> {
    use lakekeeper::service::ListRolesPage;

    let page_size = lakekeeper::CONFIG.page_size_or_pagination_default(pagination.page_size);
    let token = pagination
        .page_token
        .as_option()
        .map(PaginateToken::<Uuid>::try_from)
        .transpose()?;
    let (token_ts, token_id): (_, Option<&Uuid>) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();
    let token_ts = token_ts.map(|ts| ts.naive_utc());
    // `AssertSqlSafe`: the callers pass constant SQL.
    let mut query = sqlx::query(AssertSqlSafe(sql));
    for value in leading {
        query = query.bind(value);
    }
    let entries: Vec<_> = query
        .bind(token_ts)
        .bind(token_ts)
        .bind(token_ts)
        .bind(token_id.copied())
        .bind(page_size)
        .fetch_all(conn)
        .await
        .map_err(|e| crate::dbutils::error_model(e, message))?
        .iter()
        .map(membership_entry)
        .collect();
    let next_page_token = entries
        .last()
        .map(|e: &lakekeeper::service::RoleMembershipEntry| {
            PaginateToken::V1(V1PaginateToken {
                created_at: e.created_at,
                id: *e.role_id,
            })
            .to_string()
        });
    Ok(ListRolesPage {
        entries,
        next_page_token,
    })
}

const KEYSET: &str = "(? IS NULL OR k.created_at > ? OR (k.created_at = ? AND k.id > ?))
     ORDER BY k.created_at, k.id
     LIMIT ?";

async fn live_user_exists(
    user_id: &UserId,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<bool> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM users WHERE id = ? AND deleted_at IS NULL)")
        .bind(user_id.to_string())
        .fetch_one(conn)
        .await
        .map_err(|e| {
            crate::dbutils::error_model(e, "Error checking whether the user exists").into()
        })
}

/// The roles the user is assigned to directly in the project, by assignment time. `None` if the
/// user does not exist: an empty page is checked, also after the first, since a page token does
/// not prove the user still exists.
pub(crate) async fn list_direct_user_roles_page(
    project_id: &ProjectId,
    user_id: &UserId,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<Option<lakekeeper::service::ListRolesPage>> {
    let page = roles_page(
        format!(
            "SELECT k.* FROM (
                 SELECT r.id, r.source_id, r.provider_id, r.name, ra.created_at
                 FROM role_assignment ra INNER JOIN role r ON r.id = ra.role_id
                 WHERE ra.user_id = ? AND r.project_id = ?
             ) k
             WHERE {KEYSET}"
        ),
        vec![user_id.to_string(), project_id.to_string()],
        pagination,
        "Error listing the roles a user is assigned to",
        conn,
    )
    .await?;
    if !page.entries.is_empty() || live_user_exists(user_id, conn).await? {
        return Ok(Some(page));
    }
    Ok(None)
}

/// Every role the user holds in the project, directly or through nesting, by the role's
/// creation time. `None` if the user does not exist.
pub(crate) async fn list_transitive_user_roles_page(
    project_id: &ProjectId,
    user_id: &UserId,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<Option<lakekeeper::service::ListRolesPage>> {
    let page = roles_page(
        format!(
            "WITH RECURSIVE effective_roles (role_id) AS (
                     SELECT role_id FROM role_assignment WHERE user_id = ?
                 UNION
                     SELECT rm.parent_role_id FROM role_membership rm
                     INNER JOIN effective_roles er ON rm.member_role_id = er.role_id
             )
             SELECT k.* FROM (
                 SELECT r.id, r.source_id, r.provider_id, r.name, r.created_at
                 FROM effective_roles er INNER JOIN role r ON r.id = er.role_id
                 WHERE r.project_id = ?
             ) k
             WHERE {KEYSET}"
        ),
        vec![user_id.to_string(), project_id.to_string()],
        pagination,
        "Error listing the transitive roles of a user",
        conn,
    )
    .await?;
    if !page.entries.is_empty() || live_user_exists(user_id, conn).await? {
        return Ok(Some(page));
    }
    Ok(None)
}

/// The roles `role_id` is a direct member of in the project, by membership time.
pub(crate) async fn list_direct_role_member_of_page(
    project_id: &ProjectId,
    role_id: RoleId,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<lakekeeper::service::ListRolesPage> {
    roles_page(
        format!(
            "SELECT k.* FROM (
                 SELECT r.id, r.source_id, r.provider_id, r.name, rm.created_at
                 FROM role_membership rm INNER JOIN role r ON r.id = rm.parent_role_id
                 WHERE rm.member_role_id = ? AND r.project_id = ?
             ) k
             WHERE {KEYSET}"
        ),
        vec![role_id.to_string(), project_id.to_string()],
        pagination,
        "Error listing the parents of a role",
        conn,
    )
    .await
}

/// Every role `role_id` belongs to in the project, transitively, without itself, by the role's
/// creation time.
pub(crate) async fn list_transitive_role_member_of_page(
    project_id: &ProjectId,
    role_id: RoleId,
    pagination: lakekeeper::api::iceberg::v1::PaginationQuery,
    conn: &mut MySqlConnection,
) -> lakekeeper::service::Result<lakekeeper::service::ListRolesPage> {
    roles_page(
        format!(
            "WITH RECURSIVE ancestors (role_id) AS (
                     SELECT id FROM role WHERE id = ?
                 UNION
                     SELECT rm.parent_role_id FROM role_membership rm
                     INNER JOIN ancestors a ON rm.member_role_id = a.role_id
             )
             SELECT k.* FROM (
                 SELECT r.id, r.source_id, r.provider_id, r.name, r.created_at
                 FROM ancestors a INNER JOIN role r ON r.id = a.role_id
                 WHERE r.project_id = ? AND a.role_id <> ?
             ) k
             WHERE {KEYSET}"
        ),
        vec![
            role_id.to_string(),
            project_id.to_string(),
            role_id.to_string(),
        ],
        pagination,
        "Error listing the transitive roles a role belongs to",
        conn,
    )
    .await
}
