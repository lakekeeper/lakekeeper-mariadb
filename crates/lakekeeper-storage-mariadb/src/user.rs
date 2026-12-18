use lakekeeper::{
    CONFIG,
    api::{
        iceberg::v1::PaginationQuery,
        management::v1::user::{
            ListUsersResponse, SearchUser, SearchUserResponse, User, UserLastUpdatedWith, UserType,
        },
    },
    service::{
        CreateOrUpdateUserResponse, DatabaseIntegrityError, DeletedUser, Result, RoleId, UserId,
        UserUpsertMode,
    },
};
use sqlx::{MySqlConnection, Row, mysql::MySqlRow};
use uuid::fmt::Hyphenated;

use crate::{
    dbutils::{constraint, error_model},
    pagination::{PaginateToken, V1PaginateToken},
};

const USER_COLUMNS: &str = "id, name, email, last_updated_with, user_type, created_at, updated_at, deleted_at IS NOT NULL AS deleted";

fn user_type_to_db(user_type: UserType) -> &'static str {
    match user_type {
        UserType::Application => "application",
        UserType::Human => "human",
    }
}

fn user_type_from_db(value: &str) -> std::result::Result<UserType, DatabaseIntegrityError> {
    match value {
        "application" => Ok(UserType::Application),
        "human" => Ok(UserType::Human),
        _ => Err(DatabaseIntegrityError::new(format!(
            "Unknown user type `{value}`"
        ))),
    }
}

fn last_updated_with_to_db(value: UserLastUpdatedWith) -> &'static str {
    match value {
        UserLastUpdatedWith::CreateEndpoint => "create-endpoint",
        UserLastUpdatedWith::ConfigCallCreation => "config-call-creation",
        UserLastUpdatedWith::UpdateEndpoint => "update-endpoint",
        UserLastUpdatedWith::RoleProvider => "role-provider",
    }
}

fn last_updated_with_from_db(
    value: &str,
) -> std::result::Result<UserLastUpdatedWith, DatabaseIntegrityError> {
    match value {
        "create-endpoint" => Ok(UserLastUpdatedWith::CreateEndpoint),
        "config-call-creation" => Ok(UserLastUpdatedWith::ConfigCallCreation),
        "update-endpoint" => Ok(UserLastUpdatedWith::UpdateEndpoint),
        "role-provider" => Ok(UserLastUpdatedWith::RoleProvider),
        _ => Err(DatabaseIntegrityError::new(format!(
            "Unknown user update source `{value}`"
        ))),
    }
}

/// Display name for a user. A role-provider stub has no name yet (`name IS NULL`); the
/// placeholder is rendered at read time.
fn display_user_name(id: &str, name: Option<String>) -> String {
    name.unwrap_or_else(|| format!("Nameless User with id {id}"))
}

#[derive(Debug, Clone)]
pub(crate) struct UserRow {
    id: String,
    name: Option<String>,
    email: Option<String>,
    last_updated_with: UserLastUpdatedWith,
    user_type: UserType,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
    deleted: bool,
}

impl UserRow {
    pub(crate) fn from_row(row: &MySqlRow) -> std::result::Result<Self, DatabaseIntegrityError> {
        Ok(Self {
            id: row.get("id"),
            name: row.get("name"),
            email: row.get("email"),
            last_updated_with: last_updated_with_from_db(row.get("last_updated_with"))?,
            user_type: user_type_from_db(row.get("user_type"))?,
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
            updated_at: row
                .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
                .map(|t| t.and_utc()),
            deleted: row.get("deleted"),
        })
    }

    /// The columns a user lifecycle event reports a change of. `last_updated_with` moving on
    /// its own is no change.
    fn identity(&self) -> (Option<&str>, Option<&str>, UserType, bool) {
        (
            self.name.as_deref(),
            self.email.as_deref(),
            self.user_type,
            self.deleted,
        )
    }

    pub(crate) fn into_user(self) -> Result<User> {
        Ok(User {
            name: display_user_name(&self.id, self.name),
            id: self.id.try_into()?,
            email: self.email,
            user_type: self.user_type,
            last_updated_with: self.last_updated_with,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

fn integrity(e: DatabaseIntegrityError) -> lakekeeper::service::IcebergErrorResponse {
    lakekeeper::service::ErrorModel::from(lakekeeper::service::CatalogBackendError::new_unexpected(
        e,
    ))
    .into()
}

/// The user row, locked for the rest of the transaction.
async fn lock_user(
    id: &str,
    conn: &mut MySqlConnection,
) -> std::result::Result<Option<UserRow>, sqlx::Error> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {USER_COLUMNS} FROM users WHERE id = ? FOR UPDATE"
    )))
    .bind(id)
    .fetch_optional(conn)
    .await?;
    row.map(|row| UserRow::from_row(&row))
        .transpose()
        .map_err(|e| sqlx::Error::Decode(Box::new(e)))
}

pub(crate) async fn list_users(
    filter_user_id: Option<Vec<UserId>>,
    filter_name: Option<String>,
    PaginationQuery {
        page_token,
        page_size,
    }: PaginationQuery,
    conn: &mut MySqlConnection,
) -> Result<ListUsersResponse> {
    let page_size = CONFIG.page_size_or_pagination_default(page_size);
    let filter_name = filter_name.unwrap_or_default();
    let token = page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;
    let (token_ts, token_id): (_, Option<&String>) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();
    let user_ids: Option<Vec<String>> =
        filter_user_id.map(|ids| ids.into_iter().map(|id| id.to_string()).collect());

    // The name filter matches the stored name, case-insensitively. A nameless role-provider stub
    // has no name to match: it is listed unfiltered or by id, never by a name search.
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {USER_COLUMNS} FROM users
         WHERE deleted_at IS NULL
         AND (? OR name COLLATE utf8mb4_0900_as_ci LIKE CONCAT('%', ?, '%'))
         AND (? OR id IN (SELECT i COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (i VARCHAR(255) PATH '$')) ji))
         AND (? IS NULL OR created_at > ? OR (created_at = ? AND id > ?))
         ORDER BY created_at, id
         LIMIT ?"
    )))
    .bind(filter_name.is_empty())
    .bind(&filter_name)
    .bind(user_ids.is_none())
    .bind(serde_json::to_string(&user_ids.unwrap_or_default()).unwrap_or_default())
    .bind(token_ts.map(|t| t.naive_utc()))
    .bind(token_ts.map(|t| t.naive_utc()))
    .bind(token_ts.map(|t| t.naive_utc()))
    .bind(token_id)
    .bind(page_size)
    .fetch_all(conn)
    .await
    .map_err(|e| error_model(e, "Error fetching users"))?;
    let users: Vec<User> = rows
        .iter()
        .map(|row| UserRow::from_row(row).map_err(integrity)?.into_user())
        .collect::<Result<_>>()?;
    let next_page_token = users.last().map(|u| {
        PaginateToken::V1(V1PaginateToken {
            created_at: u.created_at,
            id: u.id.clone(),
        })
        .to_string()
    });
    Ok(ListUsersResponse {
        users,
        next_page_token,
    })
}

/// Soft-deletes a user (scrubs name and email, sets `deleted_at`) and removes the user's role
/// assignments and provider sync records, so a deleted user is a member of no role.
///
/// Acts only on an active user: returns `None` if there is none with this id, also when the user
/// is deleted already, which keeps the original `deleted_at`. Takes its locks in the order of the
/// role-assignment writers: the user row, then the assignments, then the sync records.
pub(crate) async fn delete_user(
    id: UserId,
    conn: &mut MySqlConnection,
) -> Result<Option<DeletedUser>> {
    let id = id.to_string();
    let map_err = |e: sqlx::Error| error_model(e, "Error deleting user");
    // The row as it is before the delete scrubs it: the identity the lifecycle event reports.
    let before = lock_user(&id, conn).await.map_err(map_err)?;

    let affected_roles: Vec<Hyphenated> =
        sqlx::query_scalar("SELECT role_id FROM role_assignment WHERE user_id = ? FOR UPDATE")
            .bind(&id)
            .fetch_all(&mut *conn)
            .await
            .map_err(map_err)?;
    sqlx::query("DELETE FROM role_assignment WHERE user_id = ?")
        .bind(&id)
        .execute(&mut *conn)
        .await
        .map_err(map_err)?;
    sqlx::query("DELETE FROM role_assignment_sync WHERE user_id = ?")
        .bind(&id)
        .execute(&mut *conn)
        .await
        .map_err(map_err)?;

    let Some(before) = before.filter(|before| !before.deleted) else {
        return Ok(None);
    };
    sqlx::query(
        "UPDATE users SET deleted_at = UTC_TIMESTAMP(6), name = 'Deleted User', email = NULL
         WHERE id = ?",
    )
    .bind(&id)
    .execute(&mut *conn)
    .await
    .map_err(map_err)?;
    Ok(Some(DeletedUser {
        user: before.into_user()?,
        affected_roles: affected_roles
            .into_iter()
            .map(|id| RoleId::new(id.into_uuid()))
            .collect(),
    }))
}

/// Upserts a user and reports what the write did: created, updated with the row as it was
/// before, or unchanged.
///
/// Locks the row first, like `delete_user` and the role-provider syncs, so the row read before
/// the write is the row the write replaces. With [`UserUpsertMode::BackfillUnnamedStub`] an
/// existing user is only written while it is an unnamed role-provider stub, and a missing email
/// keeps the stub's.
pub(crate) async fn create_or_update_user(
    id: &UserId,
    name: &str,
    email: Option<&str>,
    last_updated_with: UserLastUpdatedWith,
    user_type: UserType,
    mode: UserUpsertMode,
    conn: &mut MySqlConnection,
) -> Result<CreateOrUpdateUserResponse> {
    let id = id.to_string();
    let backfill_only = matches!(mode, UserUpsertMode::BackfillUnnamedStub);
    let map_err = |e: sqlx::Error| error_model(e, "Error creating or updating user");

    // Twice at most: a user created concurrently after the first read is read again, locked.
    for _ in 0..2 {
        let before = lock_user(&id, conn).await.map_err(map_err)?;
        let Some(before) = before else {
            let inserted = sqlx::query(
                "INSERT INTO users (id, name, email, last_updated_with, user_type)
                 VALUES (?, ?, ?, ?, ?)",
            )
            .bind(&id)
            .bind(name)
            .bind(email)
            .bind(last_updated_with_to_db(last_updated_with))
            .bind(user_type_to_db(user_type))
            .execute(&mut *conn)
            .await;
            match inserted {
                Ok(_) => {
                    let user = lock_user(&id, conn)
                        .await
                        .map_err(map_err)?
                        .ok_or_else(|| {
                            integrity(DatabaseIntegrityError::new("Created user not found"))
                        })?;
                    return Ok(CreateOrUpdateUserResponse::Created(user.into_user()?));
                }
                Err(e) if constraint(&e) == Some("PRIMARY") => continue,
                Err(e) => return Err(map_err(e).into()),
            }
        };

        let applies = !backfill_only
            || (before.name.is_none()
                && before.last_updated_with == UserLastUpdatedWith::RoleProvider);
        if applies {
            let email = if backfill_only {
                email.or(before.email.as_deref())
            } else {
                email
            };
            sqlx::query(
                "UPDATE users SET name = ?, email = ?, last_updated_with = ?, user_type = ?,
                     deleted_at = NULL
                 WHERE id = ?",
            )
            .bind(name)
            .bind(email)
            .bind(last_updated_with_to_db(last_updated_with))
            .bind(user_type_to_db(user_type))
            .bind(&id)
            .execute(&mut *conn)
            .await
            .map_err(map_err)?;
        }
        let user = lock_user(&id, conn)
            .await
            .map_err(map_err)?
            .ok_or_else(|| integrity(DatabaseIntegrityError::new("Updated user not found")))?;
        if before.identity() == user.identity() {
            return Ok(CreateOrUpdateUserResponse::Unchanged(user.into_user()?));
        }
        return Ok(CreateOrUpdateUserResponse::Updated {
            user: user.into_user()?,
            previous: Some(before.into_user()?),
        });
    }
    Err(integrity(DatabaseIntegrityError::new(
        "User was created and removed concurrently twice",
    )))
}

/// The user with the id, then users whose name or email contains the term (case-insensitive),
/// earliest match first. Up to 10.
pub(crate) async fn search_user(
    search_term: &str,
    conn: &mut MySqlConnection,
) -> Result<SearchUserResponse> {
    let rows = sqlx::query(
        "SELECT id, name, email, user_type FROM (
             SELECT id, name, email, user_type, 0 AS rnk, 0 AS pos, 0 AS len
             FROM users WHERE id = ? AND deleted_at IS NULL
             UNION ALL
             SELECT id, name, email, user_type, 1,
                 LOCATE(?, CONCAT(COALESCE(name, ''), ' ', COALESCE(email, ''))
                     COLLATE utf8mb4_0900_as_ci),
                 CHAR_LENGTH(CONCAT(COALESCE(name, ''), ' ', COALESCE(email, '')))
             FROM users
             WHERE id <> ? AND deleted_at IS NULL
             AND CONCAT(COALESCE(name, ''), ' ', COALESCE(email, ''))
                 COLLATE utf8mb4_0900_as_ci LIKE CONCAT('%', ?, '%')
         ) ranked
         ORDER BY rnk, pos, len, id
         LIMIT 10",
    )
    .bind(search_term)
    .bind(search_term)
    .bind(search_term)
    .bind(search_term)
    .fetch_all(conn)
    .await
    .map_err(|e| error_model(e, "Error searching user"))?;
    let users = rows
        .iter()
        .map(|row| {
            let id: String = row.get("id");
            Ok(SearchUser {
                name: display_user_name(&id, row.get("name")),
                id: id.try_into()?,
                user_type: user_type_from_db(row.get("user_type")).map_err(integrity)?,
                email: row.get("email"),
            })
        })
        .collect::<Result<_>>()?;
    Ok(SearchUserResponse { users })
}

/// What a write did to one user row: `None` when it changed none of the columns a user
/// lifecycle event compares. `before` is the row as locked before the write.
pub(crate) fn user_write(
    created: bool,
    after: UserRow,
    before: Option<UserRow>,
) -> Result<Option<lakekeeper::service::UserWrite>> {
    use std::sync::Arc;

    use lakekeeper::service::UserWrite;

    if created {
        return Ok(Some(UserWrite::Created(Arc::new(after.into_user()?))));
    }
    if let Some(previous) = &before
        && previous.identity() == after.identity()
    {
        return Ok(None);
    }
    Ok(Some(UserWrite::Updated {
        user: Arc::new(after.into_user()?),
        previous: before
            .map(|previous| previous.into_user().map(Arc::new))
            .transpose()?,
    }))
}

/// The user rows of `ids`, locked, by id. Locked in id order.
pub(crate) async fn lock_users(
    ids: &[String],
    conn: &mut MySqlConnection,
) -> std::result::Result<std::collections::HashMap<String, UserRow>, sqlx::Error> {
    if ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {USER_COLUMNS} FROM users
         WHERE id IN (SELECT i COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (i VARCHAR(255) PATH '$')) ji)
         ORDER BY id
         FOR UPDATE"
    )))
    .bind(serde_json::to_string(ids).unwrap_or_default())
    .fetch_all(conn)
    .await?;
    rows.iter()
        .map(|row| {
            let user = UserRow::from_row(row).map_err(|e| sqlx::Error::Decode(Box::new(e)))?;
            Ok((user.id.clone(), user))
        })
        .collect()
}

impl UserRow {
    pub(crate) fn is_deleted(&self) -> bool {
        self.deleted
    }

    pub(crate) fn name(&self) -> Option<&str> {
        self.name.as_deref()
    }

    pub(crate) fn email(&self) -> Option<&str> {
        self.email.as_deref()
    }

    pub(crate) fn user_type(&self) -> UserType {
        self.user_type
    }
}

pub(crate) fn user_type_db(user_type: UserType) -> &'static str {
    user_type_to_db(user_type)
}

pub(crate) fn last_updated_with_db(value: UserLastUpdatedWith) -> &'static str {
    last_updated_with_to_db(value)
}

pub(crate) fn user_type_from_db_value(value: &str) -> Result<UserType> {
    user_type_from_db(value).map_err(integrity)
}
