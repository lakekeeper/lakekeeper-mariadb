//! Namespaces. `namespace_name` holds the path as a JSON array; the generated
//! `namespace_path` (its compact JSON, case-insensitive) carries uniqueness and lookups.
//!
//! The ancestor segments of a stored path always equal the parent's stored spelling, so
//! ancestors are found by exact path, computed here, and only a caller's spelling is
//! matched case-insensitively, by the database.

use std::{
    collections::{HashMap, HashSet},
    str::FromStr,
    sync::Arc,
};

use iceberg::TableIdent;
use lakekeeper::{
    CONFIG, WarehouseId,
    api::iceberg::v1::{PaginatedMapping, namespace::NamespaceDropFlags},
    service::{
        CatalogBackendError, CatalogCreateNamespaceError, CatalogGetNamespaceError,
        CatalogListNamespaceError, CatalogListNamespacesResponse, CatalogMoveNamespaceError,
        CatalogNamespaceDropError, CatalogSetNamespaceProtectedError,
        CatalogUpdateNamespacePropertiesError, ChildNamespaceProtected, ChildTabularProtected,
        CreateNamespaceRequest, InternalParseLocationError, InvalidNamespaceIdentifier,
        ListNamespacesQuery, MovedNamespace, Namespace, NamespaceAlreadyExists,
        NamespaceCannotMoveIntoSelf, NamespaceDropInfo, NamespaceHasChildren,
        NamespaceHasRunningTabularExpirations, NamespaceId, NamespaceIdent, NamespaceNotEmpty,
        NamespaceNotFound, NamespacePropertiesSerializationError, NamespaceProtected,
        NamespaceWithParent, SerializationError, TabularId, UpdatedNamespaceProperties,
        WarehouseIdNotFound, storage::join_location, tasks::TaskId,
    },
};
use lakekeeper_io::Location;
use sqlx::{AssertSqlSafe, MySqlConnection, Row, mysql::MySqlRow};

/// A query of the MariaDB driver whose placeholders are still to be bound.
type MySqlQuery<'q> = sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>;
use uuid::{Uuid, fmt::Hyphenated};

use crate::{
    dbutils::{backend_error, json_from_db},
    pagination::{PaginateToken, V1PaginateToken},
};

const NAMESPACE_COLUMNS: &str = "namespace_id, namespace_name, warehouse_id, protected, \
    namespace_properties, created_at, updated_at, version";

/// The compact JSON path MariaDB stores in `namespace_path` for `name`.
pub(crate) fn path_json(name: &[String]) -> String {
    serde_json::to_string(name).unwrap_or_default()
}

/// Escapes `%`, `_` and `\` for a `LIKE` pattern.
fn like_escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

/// SQL for the `LIKE` pattern that matches the stored paths below the namespace whose stored
/// path is the expression `path`: the path without its closing bracket, with `LIKE`
/// metacharacters escaped, followed by a comma.
pub(crate) fn below_path_pattern(path: &str) -> String {
    format!(
        "CONCAT(REPLACE(REPLACE(REPLACE(SUBSTRING({path}, 1, CHAR_LENGTH({path}) - 1), \
         '\\\\', '\\\\\\\\'), '%', '\\\\%'), '_', '\\\\_'), ',%')"
    )
}

/// `LIKE` pattern matching the paths strictly below `name`.
pub(crate) fn descendants_pattern(name: &[String]) -> String {
    let path = path_json(name);
    format!("{},%", like_escape(&path[..path.len() - 1]))
}

/// JSON array of the paths of `name` and all its ancestors.
pub(crate) fn prefixes_json<'a>(names: impl IntoIterator<Item = &'a [String]>) -> String {
    let prefixes: HashSet<String> = names
        .into_iter()
        .flat_map(|name| (1..=name.len()).map(|n| path_json(&name[..n])))
        .collect();
    serde_json::to_string(&prefixes).unwrap_or_default()
}

pub(crate) fn ids_json<T: Copy + Into<Uuid>>(ids: impl IntoIterator<Item = T>) -> String {
    let ids: Vec<String> = ids.into_iter().map(|id| id.into().to_string()).collect();
    serde_json::to_string(&ids).unwrap_or_default()
}

pub(crate) fn ident(
    name: &[String],
    warehouse_id: WarehouseId,
    namespace_id: Option<NamespaceId>,
) -> Result<NamespaceIdent, InvalidNamespaceIdentifier> {
    NamespaceIdent::from_vec(name.to_owned()).map_err(|_| {
        let err = InvalidNamespaceIdentifier::new(warehouse_id, format!("{name:?}"))
            .append_detail("Namespace identifier can't be empty");
        match namespace_id {
            Some(id) => err.with_id(id),
            None => err,
        }
    })
}

#[derive(Debug, Clone)]
struct NamespaceRow {
    namespace_id: NamespaceId,
    name: Vec<String>,
    warehouse_id: WarehouseId,
    protected: bool,
    properties: Option<HashMap<String, String>>,
    created_at: chrono::DateTime<chrono::Utc>,
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
    version: i64,
}

impl NamespaceRow {
    fn from_row(row: &MySqlRow) -> Result<Self, CatalogBackendError> {
        let integrity = CatalogBackendError::new_unexpected;
        Ok(Self {
            namespace_id: row.get::<Hyphenated, _>("namespace_id").into_uuid().into(),
            name: json_from_db(row.get("namespace_name")).map_err(integrity)?,
            warehouse_id: row.get::<Hyphenated, _>("warehouse_id").into_uuid().into(),
            protected: row.get("protected"),
            properties: json_from_db(row.get("namespace_properties")).map_err(integrity)?,
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
            updated_at: row
                .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
                .map(|t| t.and_utc()),
            version: row.get("version"),
        })
    }

    /// `requested` is the caller's spelling of this row's path, if it differs from the
    /// stored one.
    fn with_parent(
        self,
        parent: Option<(NamespaceId, i64)>,
        requested: Option<Vec<String>>,
    ) -> Result<NamespaceWithParent, InvalidNamespaceIdentifier> {
        let requested_ident = requested
            .filter(|requested| *requested != self.name)
            .map(|requested| ident(&requested, self.warehouse_id, None))
            .transpose()?;
        let namespace = Namespace {
            namespace_ident: ident(&self.name, self.warehouse_id, Some(self.namespace_id))?,
            protected: self.protected,
            properties: self.properties.filter(|p| !p.is_empty()),
            namespace_id: self.namespace_id,
            warehouse_id: self.warehouse_id,
            created_at: self.created_at,
            updated_at: self.updated_at,
            version: self.version.into(),
        };
        Ok(NamespaceWithParent {
            namespace: Arc::new(namespace),
            parent: parent.map(|(id, version)| (id, version.into())),
            requested_ident,
        })
    }
}

/// The namespaces of an active warehouse that match `filter` (a condition on the alias `t`,
/// its placeholders bound by `bind_filter`) and all their ancestors, each with its parent
/// among them. Targets and ancestors come from one statement: a concurrent move cannot separate
/// them. With `requested_json`, one row per requested spelling (case-insensitive match) of
/// its path.
async fn rows_with_parents(
    warehouse_id: WarehouseId,
    filter: &str,
    bind_filter: impl for<'q> FnOnce(MySqlQuery<'q>) -> MySqlQuery<'q>,
    requested_json: Option<&str>,
    conn: &mut MySqlConnection,
) -> Result<
    Vec<(
        NamespaceRow,
        Option<(NamespaceId, i64)>,
        Option<Vec<String>>,
    )>,
    CatalogBackendError,
> {
    let requested_join = if requested_json.is_some() {
        "LEFT JOIN JSON_TABLE(?, '$[*]' COLUMNS (req VARCHAR(700) PATH '$')) r
             ON n.namespace_path = r.req COLLATE utf8mb4_uca1400_as_ci"
    } else {
        ""
    };
    let requested_column = if requested_json.is_some() {
        ", r.req"
    } else {
        ""
    };
    // `AssertSqlSafe`: only the caller's constant filter is interpolated. `n` is a target or
    // an ancestor of one: a target below it has a path that starts with the path of `n`.
    let below_n = below_path_pattern("n.namespace_path");
    let mut query = sqlx::query(AssertSqlSafe(format!(
        "SELECT n.namespace_id, n.namespace_name, n.warehouse_id, n.protected,
             n.namespace_properties, n.created_at, n.updated_at, n.version{requested_column}
         FROM namespace n {requested_join}
         WHERE n.warehouse_id = ?
         AND EXISTS (
             SELECT 1 FROM namespace t
             WHERE t.warehouse_id = n.warehouse_id
             AND t.warehouse_id IN (SELECT warehouse_id FROM warehouse WHERE status = 'active')
             AND ({filter})
             AND (t.namespace_id = n.namespace_id
                 OR t.namespace_path LIKE {below_n}))
         ORDER BY n.created_at, n.namespace_id"
    )));
    if let Some(requested_json) = requested_json {
        query = query.bind(requested_json);
    }
    let rows = bind_filter(query.bind(*warehouse_id))
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?;

    let mut namespaces = Vec::with_capacity(rows.len());
    for row in &rows {
        let requested = if requested_json.is_some() {
            row.get::<Option<String>, _>("req")
                .map(|req| json_from_db::<Vec<String>>(&req))
                .transpose()
                .map_err(CatalogBackendError::new_unexpected)?
        } else {
            None
        };
        namespaces.push((NamespaceRow::from_row(row)?, requested));
    }
    let by_name: HashMap<Vec<String>, (NamespaceId, i64)> = namespaces
        .iter()
        .map(|(ns, _)| (ns.name.clone(), (ns.namespace_id, ns.version)))
        .collect();
    Ok(namespaces
        .into_iter()
        .map(|(ns, requested)| {
            let parent = (ns.name.len() > 1)
                .then(|| by_name.get(&ns.name[..ns.name.len() - 1]).copied())
                .flatten();
            (ns, parent, requested)
        })
        .collect())
}

/// One namespace by id, with its parent, as the writers below return it.
async fn read_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    active_only: bool,
    conn: &mut MySqlConnection,
) -> Result<Option<NamespaceWithParent>, CatalogBackendError> {
    let condition = if active_only {
        " AND warehouse_id IN (SELECT warehouse_id FROM warehouse WHERE status = 'active')"
    } else {
        ""
    };
    // `AssertSqlSafe`: only constants are interpolated.
    let Some(row) = sqlx::query(AssertSqlSafe(format!(
        "SELECT {NAMESPACE_COLUMNS} FROM namespace WHERE namespace_id = ?{condition}"
    )))
    .bind(*namespace_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    else {
        return Ok(None);
    };
    let ns = NamespaceRow::from_row(&row)?;
    let parent = if ns.name.len() > 1 {
        sqlx::query("SELECT namespace_id, version FROM namespace WHERE warehouse_id = ? AND namespace_path = ?")
            .bind(*warehouse_id)
            .bind(path_json(&ns.name[..ns.name.len() - 1]))
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend_error)?
            .map(|p| {
                (
                    NamespaceId::from(p.get::<Hyphenated, _>("namespace_id").into_uuid()),
                    p.get::<i64, _>("version"),
                )
            })
    } else {
        None
    };
    ns.with_parent(parent, None)
        .map(Some)
        .map_err(CatalogBackendError::new_unexpected)
}

pub(crate) async fn get_namespaces_by_id(
    warehouse_id: WarehouseId,
    namespace_ids: &[NamespaceId],
    conn: &mut MySqlConnection,
) -> Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError> {
    rows_with_parents(
        warehouse_id,
        ID_FILTER,
        {
            let ids = ids_json(namespace_ids.iter().copied());
            move |q| q.bind(ids)
        },
        None,
        conn,
    )
    .await?
    .into_iter()
    .map(|(ns, parent, _)| ns.with_parent(parent, None).map_err(Into::into))
    .collect()
}

/// Targets given by their ids.
const ID_FILTER: &str =
    "t.namespace_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)";

pub(crate) async fn get_namespaces_by_name(
    warehouse_id: WarehouseId,
    namespaces: &[&NamespaceIdent],
    conn: &mut MySqlConnection,
) -> Result<Vec<NamespaceWithParent>, CatalogGetNamespaceError> {
    let requested: Vec<&[String]> = namespaces.iter().map(|ns| ns.as_ref().as_slice()).collect();
    let requested_paths: Vec<String> = requested.iter().map(|name| path_json(name)).collect();
    let requested_paths = serde_json::to_string(&requested_paths)
        .map_err(|e| SerializationError::new("namespace", e))?;
    // Each requested spelling of each level, kept apart: the caller maps the spelling it
    // asked about back to an id.
    let requested_prefixes = prefixes_json(requested.iter().copied());
    rows_with_parents(
        warehouse_id,
        "t.namespace_path IN (SELECT p COLLATE utf8mb4_uca1400_as_ci
             FROM JSON_TABLE(?, '$[*]' COLUMNS (p VARCHAR(700) PATH '$')) j)",
        move |q| q.bind(requested_paths),
        Some(&requested_prefixes),
        conn,
    )
    .await?
    .into_iter()
    .map(|(ns, parent, requested)| ns.with_parent(parent, requested).map_err(Into::into))
    .collect()
}

pub(crate) async fn list_namespaces(
    warehouse_id: WarehouseId,
    ListNamespacesQuery {
        page_token,
        page_size,
        parent,
        return_uuids: _,
        return_protection_status: _,
    }: &ListNamespacesQuery,
    conn: &mut MySqlConnection,
) -> Result<CatalogListNamespacesResponse, CatalogListNamespaceError> {
    let page_size = CONFIG.page_size_or_pagination_max(*page_size);
    let parent = parent.as_ref().filter(|p| !p.is_empty());
    let token: Option<PaginateToken<Uuid>> = page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;
    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();

    let parent_filter = if parent.is_some() {
        "AND n.namespace_path LIKE ? ESCAPE '\\\\'"
    } else {
        ""
    };
    // The page is the filter of the statement that reads the namespaces above it: a move or a
    // deletion that commits meanwhile cannot make the page and its ancestors disagree.
    let page_filter = format!(
        "t.namespace_id IN (SELECT page.namespace_id FROM (
             SELECT n.namespace_id FROM namespace n
             WHERE n.warehouse_id = ? AND n.depth = ? {parent_filter}
             AND (? IS NULL OR n.created_at > ? OR (n.created_at = ? AND n.namespace_id > ?))
             ORDER BY n.created_at, n.namespace_id
             LIMIT ?) page)"
    );
    let listed_depth = parent.map_or(0, |p| p.len()) + 1;
    let parent_pattern = parent.map(|parent| descendants_pattern(parent.as_ref()));
    let token_ts = token_ts.map(|ts| ts.naive_utc());
    let token_id = token_id.copied();
    let rows = rows_with_parents(
        warehouse_id,
        &page_filter,
        move |q| {
            let q = q
                .bind(*warehouse_id)
                .bind(i64::try_from(listed_depth).unwrap_or(i64::MAX));
            let q = match parent_pattern {
                Some(pattern) => q.bind(pattern),
                None => q,
            };
            q.bind(token_ts)
                .bind(token_ts)
                .bind(token_ts)
                .bind(token_id)
                .bind(page_size)
        },
        None,
        conn,
    )
    .await?;

    let mut parent_namespaces = HashMap::new();
    let mut result = PaginatedMapping::new();
    for (ns, parent, _) in rows {
        // The namespaces of the page are those at the listed depth; what is above them is only
        // their ancestry.
        let listed = ns.name.len() == listed_depth;
        let namespace = ns.with_parent(parent, None)?;
        let namespace_id = namespace.namespace_id();
        if listed {
            let token = PaginateToken::V1(V1PaginateToken {
                id: namespace_id,
                created_at: namespace.created_at(),
            })
            .to_string();
            result.insert(namespace_id, namespace.clone(), token);
        }
        parent_namespaces.insert(namespace_id, namespace);
    }
    Ok(CatalogListNamespacesResponse {
        parent_namespaces,
        namespaces: result,
    })
}

/// Resolves a parent by the caller's spelling (case-insensitively), holds a share lock on it
/// and returns its id and **stored** name. Ancestor segments of a row written under it are
/// taken from that name, never from the caller.
async fn lock_parent_namespace(
    warehouse_id: WarehouseId,
    parent: &NamespaceIdent,
    conn: &mut MySqlConnection,
) -> Result<Option<(NamespaceId, Vec<String>)>, CatalogBackendError> {
    let row = sqlx::query(
        "SELECT namespace_id, namespace_name FROM namespace
         WHERE warehouse_id = ? AND namespace_path = ? LOCK IN SHARE MODE",
    )
    .bind(*warehouse_id)
    .bind(path_json(parent.as_ref()))
    .fetch_optional(conn)
    .await
    .map_err(backend_error)?;
    row.map(|row| {
        Ok((
            NamespaceId::from(row.get::<Hyphenated, _>("namespace_id").into_uuid()),
            json_from_db(row.get("namespace_name")).map_err(CatalogBackendError::new_unexpected)?,
        ))
    })
    .transpose()
}

/// The stored parent spelling plus the caller's leaf: what create and move write.
fn written_name(
    parent: Option<&(NamespaceId, Vec<String>)>,
    requested: &NamespaceIdent,
) -> Vec<String> {
    match parent {
        Some((_, parent_name)) => parent_name
            .iter()
            .cloned()
            .chain(requested.as_ref().last().cloned())
            .collect(),
        None => requested.as_ref().clone(),
    }
}

pub(crate) async fn create_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    request: CreateNamespaceRequest,
    conn: &mut MySqlConnection,
) -> Result<NamespaceWithParent, CatalogCreateNamespaceError> {
    let CreateNamespaceRequest {
        namespace,
        properties,
    } = request;
    let locked_parent = match namespace.parent() {
        Some(parent) => Some(
            lock_parent_namespace(warehouse_id, &parent, conn)
                .await?
                .ok_or_else(|| NamespaceNotFound::new(warehouse_id, parent.clone()))?,
        ),
        None => None,
    };
    let name = written_name(locked_parent.as_ref(), &namespace);
    let properties = serde_json::to_string(&properties).map_err(|e| {
        NamespacePropertiesSerializationError::new(warehouse_id, namespace.clone(), e)
    })?;

    let inserted = sqlx::query(
        "INSERT INTO namespace (warehouse_id, namespace_id, namespace_name, namespace_properties)
         SELECT ?, ?, ?, ? FROM DUAL
         WHERE EXISTS (SELECT 1 FROM warehouse WHERE warehouse_id = ? AND status = 'active')",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .bind(path_json(&name))
    .bind(properties)
    .bind(*warehouse_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| match e.as_database_error() {
        Some(db) if db.is_unique_violation() => CatalogCreateNamespaceError::from(
            NamespaceAlreadyExists::new(warehouse_id, namespace.clone()),
        ),
        Some(db) if db.is_foreign_key_violation() => WarehouseIdNotFound::new(warehouse_id).into(),
        _ => backend_error(e).into(),
    })?
    .rows_affected();
    if inserted == 0 {
        return Err(WarehouseIdNotFound::new(warehouse_id).into());
    }

    Ok(read_namespace(warehouse_id, namespace_id, false, conn)
        .await?
        .ok_or_else(|| WarehouseIdNotFound::new(warehouse_id))?)
}

pub(crate) async fn move_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    destination: &NamespaceIdent,
    force: bool,
    conn: &mut MySqlConnection,
) -> Result<MovedNamespace, CatalogMoveNamespaceError> {
    // Lock the row to move for the rest of the transaction, so a concurrent move, drop or
    // create cannot invalidate the checks below.
    let source = sqlx::query(
        "SELECT n.namespace_id FROM namespace n
         INNER JOIN warehouse w ON n.warehouse_id = w.warehouse_id AND w.status = 'active'
         WHERE n.warehouse_id = ? AND n.namespace_id = ? FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    if source.is_none() {
        return Err(NamespaceNotFound::new(warehouse_id, namespace_id).into());
    }
    let source = read_namespace(warehouse_id, namespace_id, false, conn)
        .await?
        .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?;
    let source_name: Vec<String> = source.namespace_ident().as_ref().clone();
    let previous_parent = source.parent.map(|(id, _)| id);
    let previous_ident = source.canonical_ident().clone();

    // A destination identical to the current path changes nothing; retrying a completed move
    // succeeds without tripping the guards.
    if source_name == destination.as_ref()[..] {
        return Ok(MovedNamespace {
            namespace: source,
            previous_ident,
            previous_parent,
        });
    }
    if source.namespace.protected && !force {
        return Err(NamespaceProtected::new(warehouse_id, namespace_id).into());
    }

    // Moving a namespace with descendants is not supported: only this row is rewritten. A
    // separate statement after the lock above, so a child created meanwhile is seen.
    let has_children: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM namespace
             WHERE warehouse_id = ? AND namespace_path LIKE ? ESCAPE '\\\\')",
    )
    .bind(*warehouse_id)
    .bind(descendants_pattern(&source_name))
    .fetch_one(&mut *conn)
    .await
    .map_err(backend_error)?;
    if has_children {
        return Err(NamespaceHasChildren::new(warehouse_id, namespace_id).into());
    }

    let destination_parent = match destination.parent() {
        Some(parent) => {
            let parent_row = lock_parent_namespace(warehouse_id, &parent, conn)
                .await?
                .ok_or_else(|| NamespaceNotFound::new(warehouse_id, parent.clone()))?;
            if parent_row.0 == namespace_id {
                return Err(NamespaceCannotMoveIntoSelf::new(warehouse_id, namespace_id).into());
            }
            Some(parent_row)
        }
        None => None,
    };
    let name = written_name(destination_parent.as_ref(), destination);
    // A destination that differs only in the casing of its ancestors is the current path.
    if name == source_name {
        return Ok(MovedNamespace {
            namespace: source,
            previous_ident,
            previous_parent,
        });
    }

    // `version` is set here as well as by the trigger, which assigns rather than increments,
    // so it is bumped once, also for a case-only rename.
    sqlx::query(
        "UPDATE namespace SET namespace_name = ?, version = version + 1,
             updated_at = UTC_TIMESTAMP(6)
         WHERE warehouse_id = ? AND namespace_id = ?",
    )
    .bind(path_json(&name))
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| match e.as_database_error() {
        Some(db) if db.is_unique_violation() => CatalogMoveNamespaceError::from(
            NamespaceAlreadyExists::new(warehouse_id, destination.clone()),
        ),
        _ => backend_error(e).into(),
    })?;

    Ok(MovedNamespace {
        namespace: read_namespace(warehouse_id, namespace_id, false, conn)
            .await?
            .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?,
        previous_ident,
        previous_parent,
    })
}

struct DroppedTabular {
    tabular_id: Uuid,
    name: String,
    namespace_id: NamespaceId,
    fs_protocol: String,
    fs_location: String,
    typ: String,
    protected: bool,
    deleted: bool,
}

#[allow(clippy::too_many_lines)] // one ordered sequence of statements: the order is the lock order
pub(crate) async fn drop_namespace(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    NamespaceDropFlags {
        force,
        purge: _purge,
        recursive,
    }: NamespaceDropFlags,
    conn: &mut MySqlConnection,
) -> Result<NamespaceDropInfo, CatalogNamespaceDropError> {
    let not_found = || NamespaceNotFound::new(warehouse_id, namespace_id);
    // The namespace and then its subtree are locked before anything is read from them:
    // `create_namespace` holds a share lock on the parent until it commits, so a child created
    // concurrently is either part of what is read below or waits for this transaction.
    let info = sqlx::query(
        "SELECT namespace_name, protected,
             JSON_UNQUOTE(JSON_EXTRACT(namespace_properties, '$.location')) AS location
         FROM namespace WHERE warehouse_id = ? AND namespace_id = ? FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(not_found)?;
    let name: Vec<String> =
        json_from_db(info.get("namespace_name")).map_err(CatalogBackendError::new_unexpected)?;
    let namespace_ident = ident(&name, warehouse_id, Some(namespace_id))?;

    let children = sqlx::query(
        "SELECT namespace_id, namespace_name, protected,
             JSON_UNQUOTE(JSON_EXTRACT(namespace_properties, '$.location')) AS location
         FROM namespace WHERE warehouse_id = ? AND namespace_path LIKE ? ESCAPE '\\\\' FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(descendants_pattern(&name))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;

    let mut names_by_id: HashMap<NamespaceId, Vec<String>> = HashMap::new();
    names_by_id.insert(namespace_id, name.clone());
    let mut child_namespaces = Vec::with_capacity(children.len());
    let mut has_protected_namespaces = false;
    let mut locations: Vec<(NamespaceId, Option<String>)> =
        vec![(namespace_id, info.get("location"))];
    for child in &children {
        let id = NamespaceId::from(child.get::<Hyphenated, _>("namespace_id").into_uuid());
        has_protected_namespaces |= child.get::<bool, _>("protected");
        names_by_id.insert(
            id,
            json_from_db(child.get("namespace_name"))
                .map_err(CatalogBackendError::new_unexpected)?,
        );
        locations.push((id, child.get("location")));
        child_namespaces.push(id);
    }

    let tabulars: Vec<DroppedTabular> = sqlx::query(
        "SELECT tabular_id, name, namespace_id, fs_protocol, fs_location, typ, protected,
             deleted_at IS NOT NULL AS deleted
         FROM tabular
         WHERE warehouse_id = ? AND (metadata_location IS NOT NULL OR typ = 'generic-table')
         AND namespace_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(ids_json(names_by_id.keys().copied()))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .iter()
    .map(|row| DroppedTabular {
        tabular_id: row.get::<Hyphenated, _>("tabular_id").into_uuid(),
        name: row.get("name"),
        namespace_id: row.get::<Hyphenated, _>("namespace_id").into_uuid().into(),
        fs_protocol: row.get("fs_protocol"),
        fs_location: row.get("fs_location"),
        typ: row.get("typ"),
        protected: row.get("protected"),
        deleted: row.get("deleted"),
    })
    .collect();

    let tasks: Vec<(Uuid, String, String)> = sqlx::query(
        "SELECT task_id, queue_name, status FROM task
         WHERE warehouse_id = ? AND entity_type IN ('table', 'view', 'generic-table')
         AND entity_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(ids_json(tabulars.iter().map(|t| t.tabular_id)))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .iter()
    .map(|row| {
        (
            row.get::<Hyphenated, _>("task_id").into_uuid(),
            row.get("queue_name"),
            row.get("status"),
        )
    })
    .collect();

    let live_tabulars = tabulars.iter().filter(|t| !t.deleted).count();
    let deleted_tabulars = tabulars.len() - live_tabulars;
    if !recursive && (!tabulars.is_empty() || !child_namespaces.is_empty()) {
        return Err(
            NamespaceNotEmpty::new(warehouse_id, namespace_ident.clone())
                .append_detail(format!(
                    "Contains {live_tabulars} tables/views/generic tables, {deleted_tabulars} \
                 soft-deleted tables/views/generic tables and {} child namespaces.",
                    child_namespaces.len()
                ))
                .append_detail("Use 'recursive' flag to delete all content.")
                .into(),
        );
    }
    if !force && info.get::<bool, _>("protected") {
        return Err(NamespaceProtected::new(warehouse_id, namespace_ident.clone()).into());
    }
    if !force && has_protected_namespaces {
        return Err(ChildNamespaceProtected::new(warehouse_id, namespace_ident.clone()).into());
    }
    if !force && tabulars.iter().any(|t| t.protected) {
        return Err(ChildTabularProtected::new(warehouse_id, namespace_ident.clone()).into());
    }
    if tasks.iter().any(|(_, queue, status)| {
        status == "running" && (queue == "soft_deletion" || queue == "tabular_expiration")
    }) {
        return Err(NamespaceHasRunningTabularExpirations::new(
            warehouse_id,
            namespace_ident.clone(),
        )
        .into());
    }

    let dropped_ids = ids_json(names_by_id.keys().copied());
    // Namespace rows are locked before tabulars, the order `move_namespace` takes them in.
    let locked = sqlx::query(
        "SELECT namespace_id FROM namespace
         WHERE warehouse_id = ?
         AND namespace_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         AND warehouse_id IN (SELECT warehouse_id FROM warehouse WHERE status = 'active')
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(&dropped_ids)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    if locked.is_empty() {
        return Err(NamespaceNotFound::new(warehouse_id, namespace_ident.clone()).into());
    }
    sqlx::query(
        "DELETE FROM tabular WHERE warehouse_id = ?
         AND namespace_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(&dropped_ids)
    .execute(&mut *conn)
    .await
    .map_err(backend_error)?;
    // A view elsewhere then loads with an empty default namespace. Not filtered by
    // warehouse: older view versions may point at a namespace of another warehouse.
    sqlx::query(
        "UPDATE view_version SET default_namespace_id = NULL
         WHERE default_namespace_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(&dropped_ids)
    .execute(&mut *conn)
    .await
    .map_err(backend_error)?;
    sqlx::query(
        "DELETE FROM namespace WHERE warehouse_id = ?
         AND namespace_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(&dropped_ids)
    .execute(&mut *conn)
    .await
    .map_err(|e| match e.as_database_error() {
        Some(db) if db.is_foreign_key_violation() => CatalogNamespaceDropError::from(
            NamespaceNotEmpty::new(warehouse_id, namespace_ident.clone()),
        ),
        _ => backend_error(e).into(),
    })?;

    let child_tables = tabulars
        .iter()
        .filter(|t| !t.deleted)
        .map(|t| {
            let ns_name = names_by_id
                .get(&t.namespace_id)
                .cloned()
                .unwrap_or_default();
            let ns_ident = ident(&ns_name, warehouse_id, Some(t.namespace_id))?;
            let tabular_id = match t.typ.as_str() {
                "view" => TabularId::View(t.tabular_id.into()),
                "generic-table" => TabularId::GenericTable(t.tabular_id.into()),
                _ => TabularId::Table(t.tabular_id.into()),
            };
            Ok::<_, CatalogNamespaceDropError>((
                tabular_id,
                join_location(&t.fs_protocol, &t.fs_location)
                    .map_err(InternalParseLocationError::from)?,
                TableIdent::new(ns_ident, t.name.clone()),
            ))
        })
        .collect::<Result<Vec<_>, _>>()?;

    locations.sort_by_key(|(id, _)| Uuid::from(*id));
    Ok(NamespaceDropInfo {
        child_namespaces,
        child_tables,
        open_tasks: tasks.into_iter().map(|(id, _, _)| TaskId::from(id)).collect(),
        namespace_locations: locations
            .into_iter()
            .filter_map(|(id, location)| {
                let location = location?;
                match Location::from_str(&location) {
                    Ok(location) => Some((id, location)),
                    Err(e) => {
                        tracing::debug!(
                            "Failed to parse location '{location}' of dropped namespace {id}, skipping its cleanup: {e}"
                        );
                        None
                    }
                }
            })
            .collect(),
    })
}

pub(crate) async fn set_namespace_protected(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    protect: bool,
    conn: &mut MySqlConnection,
) -> Result<NamespaceWithParent, CatalogSetNamespaceProtectedError> {
    sqlx::query(
        "UPDATE namespace SET protected = ? WHERE namespace_id = ?
         AND warehouse_id IN (SELECT warehouse_id FROM warehouse WHERE status = 'active')",
    )
    .bind(protect)
    .bind(*namespace_id)
    .execute(&mut *conn)
    .await
    .map_err(backend_error)?;
    Ok(read_namespace(warehouse_id, namespace_id, true, conn)
        .await?
        .ok_or_else(|| NamespaceNotFound::new(warehouse_id, namespace_id))?)
}

pub(crate) async fn update_namespace_properties(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    updates: &HashMap<String, String>,
    removals: &[String],
    conn: &mut MySqlConnection,
) -> Result<UpdatedNamespaceProperties, CatalogUpdateNamespacePropertiesError> {
    let not_found = || NamespaceNotFound::new(warehouse_id, namespace_id);
    let previous: String = sqlx::query_scalar(
        "SELECT namespace_properties FROM namespace
         WHERE warehouse_id = ? AND namespace_id = ?
         AND warehouse_id IN (SELECT warehouse_id FROM warehouse WHERE status = 'active')
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(not_found)?;
    // A stored JSON `null` counts as no properties.
    let previous: Option<HashMap<String, String>> =
        json_from_db(&previous).map_err(CatalogBackendError::new_unexpected)?;

    let mut properties = previous.clone().unwrap_or_default();
    for key in removals {
        properties.remove(key);
    }
    properties.extend(updates.iter().map(|(k, v)| (k.clone(), v.clone())));
    let properties = serde_json::to_string(&properties)
        .map_err(|e| NamespacePropertiesSerializationError::new(warehouse_id, namespace_id, e))?;

    sqlx::query(
        "UPDATE namespace SET namespace_properties = ? WHERE warehouse_id = ? AND namespace_id = ?",
    )
    .bind(properties)
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .execute(&mut *conn)
    .await
    .map_err(backend_error)?;

    Ok(UpdatedNamespaceProperties {
        namespace: read_namespace(warehouse_id, namespace_id, false, conn)
            .await?
            .ok_or_else(not_found)?,
        previous_properties: previous.filter(|p| !p.is_empty()),
    })
}
