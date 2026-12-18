//! Rows of `tabular`, shared by tables, views and generic tables.

pub(crate) mod generic_table;
pub(crate) mod table;
pub(crate) mod view;

use std::{
    collections::{HashMap, HashSet},
    str::FromStr as _,
};

use chrono::{DateTime, NaiveDateTime, Utc};
use lakekeeper::{
    CONFIG, WarehouseId,
    api::iceberg::v1::{PaginatedMapping, PaginationQuery},
    service::{
        CatalogBackendError, ClearTabularDeletedAtError, ConcurrentUpdateError, CreateTabularError,
        DatabaseIntegrityError, DropTabularError, ExpirationTaskInfo, GenericTableDeletionInfo,
        GenericTabularInfo, GetTabularInfoByLocationError, GetTabularInfoError,
        InternalParseLocationError, InvalidNamespaceIdentifier, ListTabularsError,
        LocationAlreadyTaken, MarkTabularAsDeletedError, NamespaceId,
        ProtectedTabularDeletionWithoutForce, RenameTabularError, SerializationError,
        SetTabularProtectionError, TableDeletionInfo, TableIdent, TableInfo, TabularAlreadyExists,
        TabularHasRunningExpiration, TabularId, TabularIdentBorrowed, TabularListFlags,
        TabularNotFound, ViewDeletionInfo, ViewInfo, ViewOrTableDeletionInfo, ViewOrTableInfo,
        storage::join_location, tasks::TaskId,
    },
};
use lakekeeper_io::Location;
use sqlx::{AssertSqlSafe, MySqlConnection, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};
use xxhash_rust::xxh3::Xxh3Default;

use crate::{
    dbutils::{backend_error, constraint, json_from_db},
    namespace::{ident, ids_json, path_json},
    pagination::{PaginateToken, V1PaginateToken},
};

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum TabularType {
    Table,
    View,
    GenericTable,
}

impl TabularType {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            TabularType::Table => "table",
            TabularType::View => "view",
            TabularType::GenericTable => "generic-table",
        }
    }

    fn from_db(value: &str) -> Result<Self, CatalogBackendError> {
        match value {
            "table" => Ok(TabularType::Table),
            "view" => Ok(TabularType::View),
            "generic-table" => Ok(TabularType::GenericTable),
            _ => Err(CatalogBackendError::new_unexpected(
                DatabaseIntegrityError::new(format!("Unknown tabular type `{value}`")),
            )),
        }
    }
}

impl From<lakekeeper::api::management::v1::TabularType> for TabularType {
    fn from(typ: lakekeeper::api::management::v1::TabularType) -> Self {
        match typ {
            lakekeeper::api::management::v1::TabularType::Table => TabularType::Table,
            lakekeeper::api::management::v1::TabularType::View => TabularType::View,
            lakekeeper::api::management::v1::TabularType::GenericTable => TabularType::GenericTable,
        }
    }
}

impl From<TabularId> for TabularType {
    fn from(id: TabularId) -> Self {
        match id {
            TabularId::Table(_) => TabularType::Table,
            TabularId::View(_) => TabularType::View,
            TabularId::GenericTable(_) => TabularType::GenericTable,
        }
    }
}

impl From<&TabularIdentBorrowed<'_>> for TabularType {
    fn from(ident: &TabularIdentBorrowed<'_>) -> Self {
        match ident {
            TabularIdentBorrowed::Table(_) => TabularType::Table,
            TabularIdentBorrowed::View(_) => TabularType::View,
            TabularIdentBorrowed::GenericTable(_) => TabularType::GenericTable,
        }
    }
}

#[derive(Debug, derive_more::From)]
pub(crate) enum FromTabularRowError {
    InvalidNamespaceIdentifier(InvalidNamespaceIdentifier),
    InternalParseLocationError(InternalParseLocationError),
    CatalogBackendError(CatalogBackendError),
}

macro_rules! from_tabular_row_error {
    ($($error:ty),* $(,)?) => {$(
        impl From<FromTabularRowError> for $error {
            fn from(err: FromTabularRowError) -> Self {
                match err {
                    FromTabularRowError::InvalidNamespaceIdentifier(e) => e.into(),
                    FromTabularRowError::InternalParseLocationError(e) => e.into(),
                    FromTabularRowError::CatalogBackendError(e) => e.into(),
                }
            }
        }
    )*};
}

from_tabular_row_error!(
    GetTabularInfoError,
    CreateTabularError,
    ListTabularsError,
    RenameTabularError,
    ClearTabularDeletedAtError,
    MarkTabularAsDeletedError,
    SetTabularProtectionError,
    GetTabularInfoByLocationError,
    lakekeeper::service::CommitTableTransactionError,
    lakekeeper::service::SearchTabularError,
);

/// Columns of [`TabularRow`], over `tabular t`, `warehouse w` and `namespace n`.
pub(crate) const TABULAR_COLUMNS: &str = "t.tabular_id, t.name AS tabular_name, \
    t.tabular_namespace_name AS namespace_name, t.namespace_id, t.typ, t.metadata_location, \
    t.updated_at, t.protected, t.fs_location, t.fs_protocol, \
    w.version AS warehouse_version, n.version AS namespace_version, \
    COALESCE( \
        (SELECT JSON_OBJECTAGG(p.`key`, p.value) FROM table_properties p \
            WHERE p.warehouse_id = t.warehouse_id AND p.table_id = t.tabular_id), \
        (SELECT JSON_OBJECTAGG(p.`key`, p.value) FROM view_properties p \
            WHERE p.warehouse_id = t.warehouse_id AND p.view_id = t.tabular_id), \
        (SELECT JSON_OBJECTAGG(p.`key`, p.value) FROM generic_table_properties p \
            WHERE p.warehouse_id = t.warehouse_id AND p.generic_table_id = t.tabular_id \
            AND p.value IS NOT NULL)) AS properties";

/// `tabular t` joined to its warehouse `w` and namespace `n`.
pub(crate) const TABULAR_FROM: &str = "tabular t
    INNER JOIN warehouse w ON w.warehouse_id = t.warehouse_id
    INNER JOIN namespace n ON n.warehouse_id = t.warehouse_id AND n.namespace_id = t.namespace_id";

#[derive(Debug)]
pub(crate) struct TabularRow {
    pub(crate) tabular_id: Uuid,
    pub(crate) name: String,
    pub(crate) namespace_name: Vec<String>,
    pub(crate) namespace_id: Uuid,
    pub(crate) typ: TabularType,
    pub(crate) metadata_location: Option<String>,
    pub(crate) updated_at: Option<DateTime<Utc>>,
    pub(crate) protected: bool,
    pub(crate) fs_location: String,
    pub(crate) fs_protocol: String,
    pub(crate) warehouse_version: i64,
    pub(crate) namespace_version: i64,
    /// The properties, read by the statement that read the tabular.
    pub(crate) properties: HashMap<String, String>,
}

impl TabularRow {
    pub(crate) fn from_row(row: &MySqlRow) -> Result<Self, CatalogBackendError> {
        Ok(Self {
            tabular_id: row.get::<Hyphenated, _>("tabular_id").into_uuid(),
            name: row.get("tabular_name"),
            namespace_name: json_from_db(row.get("namespace_name"))
                .map_err(CatalogBackendError::new_unexpected)?,
            namespace_id: row.get::<Hyphenated, _>("namespace_id").into_uuid(),
            typ: TabularType::from_db(row.get("typ"))?,
            metadata_location: row.get("metadata_location"),
            updated_at: row
                .get::<Option<NaiveDateTime>, _>("updated_at")
                .map(|t| t.and_utc()),
            protected: row.get("protected"),
            fs_location: row.get("fs_location"),
            fs_protocol: row.get("fs_protocol"),
            warehouse_version: row.get("warehouse_version"),
            namespace_version: row.get("namespace_version"),
            properties: row
                .get::<Option<String>, _>("properties")
                .map(|properties| json_from_db(&properties))
                .transpose()
                .map_err(CatalogBackendError::new_unexpected)?
                .unwrap_or_default(),
        })
    }

    pub(crate) fn into_info(
        self,
        warehouse_id: WarehouseId,
        properties: HashMap<String, String>,
    ) -> Result<ViewOrTableInfo, FromTabularRowError> {
        let namespace = ident(
            &self.namespace_name,
            warehouse_id,
            Some(self.namespace_id.into()),
        )?;
        let tabular_ident = TableIdent {
            namespace,
            name: self.name,
        };
        let location = join_location(&self.fs_protocol, &self.fs_location)
            .map_err(InternalParseLocationError::from)?;
        let metadata_location = self
            .metadata_location
            .map(|s| Location::from_str(&s))
            .transpose()
            .map_err(InternalParseLocationError::from)?;
        Ok(match self.typ {
            TabularType::Table => ViewOrTableInfo::Table(TableInfo {
                namespace_id: self.namespace_id.into(),
                tabular_ident,
                warehouse_id,
                tabular_id: self.tabular_id.into(),
                protected: self.protected,
                metadata_location,
                updated_at: self.updated_at,
                location,
                properties,
                namespace_version: self.namespace_version.into(),
                warehouse_version: self.warehouse_version.into(),
            }),
            TabularType::View => ViewOrTableInfo::View(ViewInfo {
                namespace_id: self.namespace_id.into(),
                tabular_ident,
                warehouse_id,
                tabular_id: self.tabular_id.into(),
                protected: self.protected,
                metadata_location,
                updated_at: self.updated_at,
                location,
                properties,
                namespace_version: self.namespace_version.into(),
                warehouse_version: self.warehouse_version.into(),
            }),
            TabularType::GenericTable => ViewOrTableInfo::GenericTable(GenericTabularInfo {
                namespace_id: self.namespace_id.into(),
                tabular_ident,
                warehouse_id,
                tabular_id: self.tabular_id.into(),
                protected: self.protected,
                metadata_location,
                updated_at: self.updated_at,
                location,
                properties,
                namespace_version: self.namespace_version.into(),
                warehouse_version: self.warehouse_version.into(),
            }),
        })
    }
}

/// `rows` as infos, with their properties.
fn with_properties(
    warehouse_id: WarehouseId,
    rows: Vec<TabularRow>,
) -> Result<Vec<ViewOrTableInfo>, FromTabularRowError> {
    // A tabular requested under several spellings has several rows, each with the properties.
    rows.into_iter()
        .map(|row| {
            let props = row.properties.clone();
            row.into_info(warehouse_id, props)
        })
        .collect()
}

/// One tabular by id, with its properties, in any state and any warehouse status.
async fn read_tabular(
    warehouse_id: WarehouseId,
    tabular_id: Uuid,
    conn: &mut MySqlConnection,
) -> Result<Option<ViewOrTableInfo>, FromTabularRowError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
         WHERE t.warehouse_id = ? AND t.tabular_id = ?"
    )))
    .bind(*warehouse_id)
    .bind(tabular_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    let Some(row) = row else {
        return Ok(None);
    };
    let row = TabularRow::from_row(&row)?;
    Ok(with_properties(warehouse_id, vec![row])?.pop())
}

pub(crate) async fn get_tabular_infos_by_ids(
    warehouse_id: WarehouseId,
    tabulars: &[TabularId],
    list_flags: TabularListFlags,
    conn: &mut MySqlConnection,
) -> Result<Vec<ViewOrTableInfo>, GetTabularInfoError> {
    if tabulars.is_empty() {
        return Ok(Vec::new());
    }
    let requested: Vec<serde_json::Value> = tabulars
        .iter()
        .map(
            |t| serde_json::json!({"id": (**t).to_string(), "typ": TabularType::from(*t).as_str()}),
        )
        .collect();
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
         INNER JOIN JSON_TABLE(?, '$[*]' COLUMNS (
             id CHAR(36) PATH '$.id', typ VARCHAR(16) PATH '$.typ')) q
             ON t.tabular_id = q.id AND t.typ = q.typ
         WHERE t.warehouse_id = ? AND w.status = 'active'
         AND (t.deleted_at IS NULL OR ?)
         AND (t.metadata_location IS NOT NULL OR ? OR t.typ = 'generic-table')"
    )))
    .bind(serde_json::Value::Array(requested).to_string())
    .bind(*warehouse_id)
    .bind(list_flags.include_deleted)
    .bind(list_flags.include_staged)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    let rows = rows
        .iter()
        .map(TabularRow::from_row)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(with_properties(warehouse_id, rows)?)
}

/// The returned tabulars carry the spelling (name and namespace) of the input identifiers, which
/// match the stored ones case-insensitively. Querying `table1` and `TABLE1` returns two entries
/// for the same table.
///
/// Dropped tabulars keep their names, so with `include_deleted` several tabulars can match one
/// identifier. The map then holds the live tabular, or the most recently dropped one if no live
/// tabular matches.
pub(crate) async fn get_tabular_infos_by_idents(
    warehouse_id: WarehouseId,
    tabulars: &[TabularIdentBorrowed<'_>],
    list_flags: TabularListFlags,
    conn: &mut MySqlConnection,
) -> Result<HashMap<TableIdent, ViewOrTableInfo>, GetTabularInfoError> {
    if tabulars.is_empty() {
        return Ok(HashMap::new());
    }
    let requested: Vec<serde_json::Value> = tabulars
        .iter()
        .enumerate()
        .map(|(idx, t)| {
            let TableIdent { namespace, name } = t.as_table_ident();
            serde_json::json!({
                "idx": idx,
                "ns": path_json(namespace.as_ref()),
                "name": name,
                "typ": TabularType::from(t).as_str(),
            })
        })
        .collect();
    let requested = serde_json::to_string(&requested)
        .map_err(|e| SerializationError::new("tabular identifiers", e))?;
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS}, q.idx FROM {TABULAR_FROM}
         INNER JOIN JSON_TABLE(?, '$[*]' COLUMNS (
             idx INT PATH '$.idx', ns VARCHAR(700) PATH '$.ns',
             name VARCHAR(255) PATH '$.name', typ VARCHAR(16) PATH '$.typ')) q
             ON t.tabular_namespace_name = q.ns COLLATE utf8mb4_0900_as_ci
             AND t.name = q.name COLLATE utf8mb4_0900_as_ci
             AND t.typ = q.typ
         WHERE t.warehouse_id = ? AND w.status = 'active'
         AND (t.deleted_at IS NULL OR ?)
         AND (t.metadata_location IS NOT NULL OR ? OR t.typ = 'generic-table')
         ORDER BY q.idx, t.deleted_at IS NOT NULL, t.deleted_at DESC"
    )))
    .bind(requested)
    .bind(*warehouse_id)
    .bind(list_flags.include_deleted)
    .bind(list_flags.include_staged)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;

    let mut seen = HashSet::new();
    let mut selected = Vec::new();
    for row in &rows {
        let idx: i32 = row.get("idx");
        if !seen.insert(idx) {
            continue;
        }
        let requested = usize::try_from(idx)
            .ok()
            .and_then(|idx| tabulars.get(idx))
            .map(TabularIdentBorrowed::as_table_ident)
            .ok_or_else(|| {
                CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
                    "Tabular lookup returned unknown index {idx}"
                )))
            })?;
        let mut tabular = TabularRow::from_row(row)?;
        tabular
            .namespace_name
            .clone_from(requested.namespace.as_ref());
        tabular.name.clone_from(&requested.name);
        selected.push(tabular);
    }
    Ok(with_properties(warehouse_id, selected)?
        .into_iter()
        .map(|info| (info.tabular_ident().clone(), info))
        .collect())
}

pub(crate) struct CreateTabular<'a> {
    pub(crate) id: Uuid,
    pub(crate) name: &'a str,
    pub(crate) namespace_id: Uuid,
    pub(crate) warehouse_id: Uuid,
    pub(crate) typ: TabularType,
    pub(crate) metadata_location: Option<&'a Location>,
    pub(crate) location: &'a Location,
}

/// Lock keys covering `location` and every path above it inside its bucket, given the partial
/// locations from [`get_partial_fs_locations`].
///
/// Two locations collide only when one is a path prefix of the other, so locking a location
/// together with its prefixes makes any two colliding creates share a key and serialize. The bare
/// authority is left out: no tabular sits at it, and it would serialize every create in a bucket.
///
/// Sorted and deduplicated so that transactions take overlapping sets in the same order. `xxh3`
/// because every replica and version must compute the same value; a collision only makes two
/// unrelated creates wait for each other.
fn location_lock_keys(warehouse_id: Uuid, partial_locations: &[String]) -> Vec<i64> {
    let mut keys: Vec<i64> = partial_locations
        .iter()
        .filter(|location| location.contains('/'))
        .map(|location| {
            let mut hasher = Xxh3Default::new();
            hasher.update(warehouse_id.as_bytes());
            hasher.update(&[0]);
            hasher.update(location.as_bytes());
            i64::from_ne_bytes(hasher.digest().to_ne_bytes())
        })
        .collect();
    keys.sort_unstable();
    keys.dedup();
    keys
}

/// The value the `fs_location` column holds for `location`.
pub(crate) fn fs_location_of(location: &Location) -> &str {
    location.authority_and_path().trim_end_matches('/')
}

pub(crate) fn get_partial_fs_locations(
    location: &Location,
) -> Result<Vec<String>, InternalParseLocationError> {
    location
        .partial_locations()
        .into_iter()
        .map(|l| {
            let location = Location::from_str(l)?;
            Ok(fs_location_of(&location).to_string())
        })
        .collect()
}

/// Errors with `LocationAlreadyTaken` if any other tabular in `warehouse_id` occupies `location`,
/// sits under it, or contains it, or if a queued or running purge task will delete such a
/// location.
///
/// No index on `fs_location` is unique, so this check is on its own. Concurrent callers at
/// colliding locations serialize on the rows of `tabular_location_lock`, and the check, a
/// read-committed read after the lock wait, then sees the holder's committed row.
///
/// Runs on create and on every view commit: a view can move to a new location.
pub(crate) async fn ensure_location_available(
    warehouse_id: Uuid,
    self_tabular_id: Uuid,
    location: &Location,
    conn: &mut MySqlConnection,
) -> Result<(), CreateTabularError> {
    let partial_locations = get_partial_fs_locations(location)?;
    let lock_keys = location_lock_keys(warehouse_id, &partial_locations);
    if !lock_keys.is_empty() {
        let lock_keys =
            serde_json::to_string(&lock_keys).map_err(CatalogBackendError::new_unexpected)?;
        sqlx::query(
            "INSERT INTO tabular_location_lock (warehouse_id, lock_key)
             SELECT ?, k FROM JSON_TABLE(?, '$[*]' COLUMNS (k BIGINT PATH '$')) j ORDER BY k
             ON DUPLICATE KEY UPDATE lock_key = lock_key",
        )
        .bind(warehouse_id)
        .bind(lock_keys)
        .execute(&mut *conn)
        .await
        .map_err(|e| {
            backend_error(e).append_detail("Error locking the location for a conflict check")
        })?;
    }

    // The descendant half is the byte range `[X/, X0)`, '0' being the byte after '/': every
    // location under X falls in it and nothing else does.
    let fs_location = fs_location_of(location);
    let partial_locations =
        serde_json::to_string(&partial_locations).map_err(CatalogBackendError::new_unexpected)?;
    let conflict = sqlx::query(
        "SELECT
             EXISTS (
                 SELECT 1 FROM tabular
                 WHERE warehouse_id = ? AND tabular_id <> ?
                 AND fs_location IN (SELECT p COLLATE utf8mb4_nopad_bin
                     FROM JSON_TABLE(?, '$[*]' COLUMNS (p TEXT PATH '$')) j)
             ) OR EXISTS (
                 SELECT 1 FROM tabular
                 WHERE warehouse_id = ? AND tabular_id <> ?
                 AND fs_location >= CONCAT(?, '/') AND fs_location < CONCAT(?, '0')
             ) AS taken,
             EXISTS (
                 SELECT 1 FROM (
                     SELECT TRIM(TRAILING '/' FROM SUBSTRING(l, LOCATE('://', l) + 3))
                         COLLATE utf8mb4_nopad_bin AS p
                     FROM (
                         SELECT JSON_UNQUOTE(JSON_EXTRACT(task_data, '$.tabular_location')) AS l
                         FROM task WHERE warehouse_id = ? AND queue_name = 'tabular_purge'
                     ) purge_locations
                 ) purge_locations
                 WHERE p IN (SELECT p COLLATE utf8mb4_nopad_bin
                     FROM JSON_TABLE(?, '$[*]' COLUMNS (p TEXT PATH '$')) j)
                 OR (p >= CONCAT(?, '/') AND p < CONCAT(?, '0'))
             ) AS purging",
    )
    .bind(warehouse_id)
    .bind(self_tabular_id)
    .bind(&partial_locations)
    .bind(warehouse_id)
    .bind(self_tabular_id)
    .bind(fs_location)
    .bind(fs_location)
    .bind(warehouse_id)
    .bind(&partial_locations)
    .bind(fs_location)
    .bind(fs_location)
    .fetch_one(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Error checking for conflicting locations"))?;
    if conflict.get::<bool, _>("taken") {
        return Err(LocationAlreadyTaken::new(location.clone()).into());
    }
    if conflict.get::<bool, _>("purging") {
        return Err(LocationAlreadyTaken::purge_pending(location.clone()).into());
    }
    Ok(())
}

pub(crate) async fn create_tabular(
    CreateTabular {
        id,
        name,
        namespace_id,
        warehouse_id,
        typ,
        metadata_location,
        location,
    }: CreateTabular<'_>,
    conn: &mut MySqlConnection,
) -> Result<ViewOrTableInfo, CreateTabularError> {
    ensure_location_available(warehouse_id, id, location, conn).await?;

    let not_found = || {
        CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(format!(
            "Namespace {namespace_id} of the new tabular was not found"
        )))
    };
    // Read first, then insert with `VALUES`: an `INSERT ... SELECT` holds a read view, and the
    // statistics trigger's locking read of `warehouse_statistics` then fails (1020) once a
    // concurrent create in the warehouse has changed the row. The share lock keeps the path.
    let namespace_path: String = sqlx::query_scalar(
        "SELECT namespace_path FROM namespace
         WHERE namespace_id = ? AND warehouse_id = ? LOCK IN SHARE MODE",
    )
    .bind(namespace_id)
    .bind(warehouse_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(not_found)?;
    sqlx::query(
        "INSERT INTO tabular (tabular_id, name, namespace_id, tabular_namespace_name, warehouse_id,
             typ, metadata_location, fs_protocol, fs_location)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(id)
    .bind(name)
    .bind(namespace_id)
    .bind(namespace_path)
    .bind(warehouse_id)
    .bind(typ.as_str())
    .bind(metadata_location.map(Location::as_str))
    .bind(location.scheme())
    .bind(fs_location_of(location))
    .execute(&mut *conn)
    .await
    .map_err(|e| match constraint(&e) {
        Some("unique_name_per_namespace_id" | "PRIMARY") => {
            CreateTabularError::from(TabularAlreadyExists::new())
        }
        _ => backend_error(e).into(),
    })?;
    // A new tabular has no properties yet.
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
         WHERE t.warehouse_id = ? AND t.tabular_id = ?"
    )))
    .bind(warehouse_id)
    .bind(id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(not_found)?;
    Ok(TabularRow::from_row(&row)?.into_info(warehouse_id.into(), HashMap::new())?)
}

struct Deletion {
    created_at: DateTime<Utc>,
    deleted_at: Option<DateTime<Utc>>,
    expiration_task: Option<ExpirationTaskInfo>,
}

impl Deletion {
    fn from_row(row: &MySqlRow) -> Self {
        let task_id = row
            .get::<Option<Hyphenated>, _>("deletion_task_id")
            .map(Hyphenated::into_uuid);
        let scheduled_for = row
            .get::<Option<NaiveDateTime>, _>("deletion_scheduled_for")
            .map(|t| t.and_utc());
        Self {
            created_at: row.get::<NaiveDateTime, _>("created_at").and_utc(),
            deleted_at: row
                .get::<Option<NaiveDateTime>, _>("deleted_at")
                .map(|t| t.and_utc()),
            expiration_task: task_id
                .zip(scheduled_for)
                .map(|(task_id, expiration_date)| ExpirationTaskInfo {
                    task_id: task_id.into(),
                    expiration_date,
                }),
        }
    }

    fn with_info(self, info: ViewOrTableInfo) -> ViewOrTableDeletionInfo {
        let Self {
            created_at,
            deleted_at,
            expiration_task,
        } = self;
        match info {
            ViewOrTableInfo::Table(tabular) => TableDeletionInfo {
                tabular,
                expiration_task,
                deleted_at,
                created_at,
            }
            .into(),
            ViewOrTableInfo::View(tabular) => ViewDeletionInfo {
                tabular,
                expiration_task,
                deleted_at,
                created_at,
            }
            .into(),
            ViewOrTableInfo::GenericTable(tabular) => GenericTableDeletionInfo {
                tabular,
                expiration_task,
                deleted_at,
                created_at,
            }
            .into(),
        }
    }
}

/// Rows with their deletion columns, as infos with their properties.
fn deletion_infos(
    warehouse_id: WarehouseId,
    rows: &[MySqlRow],
) -> Result<Vec<ViewOrTableDeletionInfo>, FromTabularRowError> {
    let mut tabulars = Vec::with_capacity(rows.len());
    for row in rows {
        tabulars.push((TabularRow::from_row(row)?, Deletion::from_row(row)));
    }
    tabulars
        .into_iter()
        .map(|(tabular, deletion)| {
            let props = tabular.properties.clone();
            Ok(deletion.with_info(tabular.into_info(warehouse_id, props)?))
        })
        .collect()
}

const DELETION_COLUMNS: &str = "t.created_at, t.deleted_at, \
    tt.scheduled_for AS deletion_scheduled_for, tt.task_id AS deletion_task_id";

const DELETION_TASK_JOIN: &str = "LEFT JOIN task tt ON t.tabular_id = tt.entity_id
    AND tt.entity_type IN ('table', 'view', 'generic-table')
    AND tt.queue_name IN ('soft_deletion', 'tabular_expiration')
    AND tt.warehouse_id = t.warehouse_id AND tt.project_id = w.project_id";

pub(crate) async fn list_tabulars(
    warehouse_id: WarehouseId,
    namespace_id: Option<NamespaceId>,
    list_flags: TabularListFlags,
    typ: Option<TabularType>,
    pagination_query: PaginationQuery,
    conn: &mut MySqlConnection,
) -> Result<PaginatedMapping<TabularId, ViewOrTableDeletionInfo>, ListTabularsError> {
    let page_size = CONFIG.page_size_or_pagination_max(pagination_query.page_size);
    let token: Option<PaginateToken<Uuid>> = pagination_query
        .page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;
    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();
    let token_ts = token_ts.map(|ts| ts.naive_utc());

    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS}, {DELETION_COLUMNS}
         FROM {TABULAR_FROM}
         {DELETION_TASK_JOIN}
         WHERE t.warehouse_id = ?
         AND (? IS NULL OR t.namespace_id = ?)
         AND w.status = 'active'
         AND (? IS NULL OR t.typ = ?)
         AND (
             (t.deleted_at IS NULL AND (t.metadata_location IS NOT NULL OR t.typ = 'generic-table') AND ?)
             OR (t.deleted_at IS NOT NULL AND ?)
             OR (t.metadata_location IS NULL AND t.typ <> 'generic-table' AND ?)
         )
         AND (? IS NULL OR t.created_at > ? OR (t.created_at = ? AND t.tabular_id > ?))
         ORDER BY t.created_at, t.tabular_id
         LIMIT ?"
    )))
    .bind(*warehouse_id)
    .bind(namespace_id.map(|n| *n))
    .bind(namespace_id.map(|n| *n))
    .bind(typ.map(TabularType::as_str))
    .bind(typ.map(TabularType::as_str))
    .bind(list_flags.include_active)
    .bind(list_flags.include_deleted)
    .bind(list_flags.include_staged)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_id.copied())
    .bind(page_size)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;

    let infos = deletion_infos(warehouse_id, &rows)?;
    let mut tabulars = PaginatedMapping::with_capacity(infos.len());
    for info in infos {
        let tabular_id = info.tabular_id();
        let created_at = info.created_at();
        tabulars.insert(
            tabular_id,
            info,
            PaginateToken::V1(V1PaginateToken {
                created_at,
                id: tabular_id,
            })
            .to_string(),
        );
    }
    Ok(tabulars)
}

/// Rename a tabular, possibly into another namespace.
///
/// Both namespaces are given by id, as the caller resolved and authorized them, and both are
/// enforced: the tabular must still be in `source_namespace_id` under its source name, and the
/// destination namespace must still bear the destination's namespace name. A rename that lost a
/// race fails instead of acting on whatever the winner left behind.
///
/// An occupied destination name is reported by the `unique_name_per_namespace_id` key. A
/// soft-deleted namesake does not block the rename.
pub(crate) async fn rename_tabular(
    warehouse_id: WarehouseId,
    source_id: TabularId,
    source_namespace_id: NamespaceId,
    destination_namespace_id: NamespaceId,
    source: &TableIdent,
    destination: &TableIdent,
    conn: &mut MySqlConnection,
) -> Result<ViewOrTableInfo, RenameTabularError> {
    let not_found = |detail: &str| {
        RenameTabularError::from(
            TabularNotFound::new(warehouse_id, source_id).append_detail(detail),
        )
    };
    let same_namespace = source_namespace_id == destination_namespace_id;
    let detail = if same_namespace {
        "The source tabular could not be found under the given namespace and name, \
         or the destination namespace no longer bears the name given for it."
    } else {
        "Either the destination namespace under the name given for it, or the \
         source tabular under the given namespace and name, could not be found."
    };

    let tabular = sqlx::query(
        "SELECT tabular_id FROM tabular
         WHERE tabular_id = ? AND warehouse_id = ? AND typ = ?
         AND (metadata_location IS NOT NULL OR typ = 'generic-table')
         AND deleted_at IS NULL AND namespace_id = ? AND name = ?
         FOR UPDATE",
    )
    .bind(*source_id)
    .bind(*warehouse_id)
    .bind(TabularType::from(source_id).as_str())
    .bind(*source_namespace_id)
    .bind(&source.name)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    if tabular.is_none() {
        return Err(not_found(detail));
    }

    let destination_path: Option<String> = sqlx::query_scalar(
        "SELECT namespace_path FROM namespace
         WHERE warehouse_id = ? AND namespace_id = ? AND namespace_path = ?
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(*destination_namespace_id)
    .bind(path_json(destination.namespace.as_ref()))
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    let Some(destination_path) = destination_path else {
        return Err(not_found(detail));
    };
    if !same_namespace {
        let source_namespace = sqlx::query(
            "SELECT namespace_id FROM namespace
             WHERE warehouse_id = ? AND namespace_id = ? FOR UPDATE",
        )
        .bind(*warehouse_id)
        .bind(*source_namespace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend_error)?;
        if source_namespace.is_none() {
            return Err(not_found(detail));
        }
    }
    let active: Option<i32> =
        sqlx::query_scalar("SELECT 1 FROM warehouse WHERE warehouse_id = ? AND status = 'active'")
            .bind(*warehouse_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(backend_error)?;
    if active.is_none() {
        return Err(not_found(detail));
    }

    sqlx::query(
        "UPDATE tabular SET name = ?, namespace_id = ?, tabular_namespace_name = ?
         WHERE warehouse_id = ? AND tabular_id = ?",
    )
    .bind(&destination.name)
    .bind(*destination_namespace_id)
    .bind(destination_path)
    .bind(*warehouse_id)
    .bind(*source_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| match constraint(&e) {
        Some("unique_name_per_namespace_id") => {
            RenameTabularError::from(TabularAlreadyExists::new())
        }
        _ => backend_error(e).into(),
    })?;

    read_tabular(warehouse_id, *source_id, conn)
        .await?
        .ok_or_else(|| not_found(detail))
}

pub(crate) async fn clear_tabular_deleted_at(
    tabular_ids: &[TabularId],
    warehouse_id: WarehouseId,
    conn: &mut MySqlConnection,
) -> Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
    let undropped = clear_deleted_at(tabular_ids, None, warehouse_id, conn).await?;
    let found_ids: HashSet<Uuid> = undropped.iter().map(|r| *r.tabular_id()).collect();
    if let Some(missing_id) = tabular_ids.iter().find(|id| !found_ids.contains(&***id)) {
        return Err(TabularNotFound::new(warehouse_id, *missing_id).into());
    }
    Ok(undropped)
}

pub(crate) async fn clear_tabular_deleted_at_for_tasks(
    tabular_ids: &[TabularId],
    task_ids: &[TaskId],
    warehouse_id: WarehouseId,
    conn: &mut MySqlConnection,
) -> Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
    clear_deleted_at(tabular_ids, Some(task_ids), warehouse_id, conn).await
}

/// Clears `deleted_at` of `tabular_ids`. With `task_ids`, only of soft-deleted tabulars whose
/// pending soft-deletion task is one of them.
async fn clear_deleted_at(
    tabular_ids: &[TabularId],
    task_ids: Option<&[TaskId]>,
    warehouse_id: WarehouseId,
    conn: &mut MySqlConnection,
) -> Result<Vec<ViewOrTableDeletionInfo>, ClearTabularDeletedAtError> {
    let locked: Vec<Uuid> = sqlx::query_scalar::<_, Hyphenated>(
        "SELECT tabular_id FROM tabular
         WHERE warehouse_id = ?
         AND tabular_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         AND (NOT ? OR deleted_at IS NOT NULL)
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(ids_json(tabular_ids.iter().map(|id| **id)))
    .bind(task_ids.is_some())
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .into_iter()
    .map(Hyphenated::into_uuid)
    .collect();
    if locked.is_empty() {
        return Ok(Vec::new());
    }

    let tasks: Vec<(Uuid, Uuid)> = sqlx::query(
        "SELECT task_id, entity_id FROM task
         WHERE warehouse_id = ? AND entity_type IN ('table', 'view', 'generic-table')
         AND queue_name IN ('soft_deletion', 'tabular_expiration')
         AND entity_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(ids_json(locked.iter().copied()))
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .iter()
    .map(|row| {
        (
            row.get::<Hyphenated, _>("task_id").into_uuid(),
            row.get::<Hyphenated, _>("entity_id").into_uuid(),
        )
    })
    .collect();
    let cleared: Vec<Uuid> = match task_ids {
        None => locked,
        Some(task_ids) => {
            let task_ids: HashSet<Uuid> = task_ids.iter().map(|id| **id).collect();
            let entities: HashSet<Uuid> = tasks
                .iter()
                .filter(|(task_id, _)| task_ids.contains(task_id))
                .map(|(_, entity_id)| *entity_id)
                .collect();
            locked
                .into_iter()
                .filter(|id| entities.contains(id))
                .collect()
        }
    };
    if cleared.is_empty() {
        return Ok(Vec::new());
    }
    let cleared = ids_json(cleared);

    sqlx::query(
        "UPDATE tabular SET deleted_at = NULL
         WHERE warehouse_id = ?
         AND tabular_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)",
    )
    .bind(*warehouse_id)
    .bind(&cleared)
    .execute(&mut *conn)
    .await
    .map_err(|e| {
        tracing::warn!("Error marking tabular as undeleted: {e}");
        match constraint(&e) {
            Some("unique_name_per_namespace_id") => {
                ClearTabularDeletedAtError::from(TabularAlreadyExists::new())
            }
            _ => backend_error(e).into(),
        }
    })?;

    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS}, {DELETION_COLUMNS}
         FROM {TABULAR_FROM}
         {DELETION_TASK_JOIN}
         WHERE t.warehouse_id = ?
         AND t.tabular_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)"
    )))
    .bind(*warehouse_id)
    .bind(&cleared)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    let undropped = deletion_infos(warehouse_id, &rows)?;
    ensure_no_running_expiration(&undropped, warehouse_id, conn).await?;
    Ok(undropped)
}

async fn ensure_no_running_expiration(
    undropped: &[ViewOrTableDeletionInfo],
    warehouse_id: WarehouseId,
    conn: &mut MySqlConnection,
) -> Result<(), ClearTabularDeletedAtError> {
    let running_expiration: Option<Hyphenated> = sqlx::query_scalar(
        "SELECT entity_id FROM task
         WHERE warehouse_id = ?
             AND entity_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) j)
             AND entity_type IN ('table', 'view', 'generic-table')
             AND queue_name IN ('soft_deletion', 'tabular_expiration')
             AND status IN ('running', 'should-stop')
         LIMIT 1",
    )
    .bind(*warehouse_id)
    .bind(ids_json(undropped.iter().map(|t| *t.tabular_id())))
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    if let Some(tabular) = running_expiration
        .and_then(|id| undropped.iter().find(|t| *t.tabular_id() == id.into_uuid()))
    {
        return Err(TabularHasRunningExpiration::new(warehouse_id, tabular.tabular_id()).into());
    }
    Ok(())
}

pub(crate) async fn mark_tabular_as_deleted(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    force: bool,
    delete_date: Option<DateTime<Utc>>,
    conn: &mut MySqlConnection,
) -> Result<ViewOrTableInfo, MarkTabularAsDeletedError> {
    let locked = sqlx::query(
        "SELECT protected FROM tabular WHERE tabular_id = ? AND warehouse_id = ? FOR UPDATE",
    )
    .bind(*tabular_id)
    .bind(*warehouse_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(|| TabularNotFound::new(warehouse_id, tabular_id))?;
    if locked.get::<bool, _>("protected") && !force {
        return Err(ProtectedTabularDeletionWithoutForce::new(warehouse_id, tabular_id).into());
    }
    let info = read_tabular(warehouse_id, *tabular_id, conn)
        .await?
        .ok_or_else(|| TabularNotFound::new(warehouse_id, tabular_id))?;
    sqlx::query("UPDATE tabular SET deleted_at = ? WHERE tabular_id = ? AND warehouse_id = ?")
        .bind(delete_date.unwrap_or_else(Utc::now).naive_utc())
        .bind(*tabular_id)
        .bind(*warehouse_id)
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
    Ok(info)
}

pub(crate) async fn drop_tabular(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    force: bool,
    required_metadata_location: Option<&Location>,
    conn: &mut MySqlConnection,
) -> Result<Location, DropTabularError> {
    // Any warehouse status: API callers require an active warehouse, and expiry also runs in
    // inactive ones.
    let locked = sqlx::query(
        "SELECT protected, metadata_location, fs_protocol, fs_location FROM tabular
         WHERE tabular_id = ? AND warehouse_id = ? AND typ = ?
         FOR UPDATE",
    )
    .bind(*tabular_id)
    .bind(*warehouse_id)
    .bind(TabularType::from(tabular_id).as_str())
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(|| TabularNotFound::new(warehouse_id, tabular_id))?;
    let protected: bool = locked.get("protected");
    let metadata_location: Option<String> = locked.get("metadata_location");
    let fs_protocol: String = locked.get("fs_protocol");
    let fs_location: String = locked.get("fs_location");
    tracing::debug!(
        "Dropping Tabular with ID {tabular_id}. Protected: {protected}, Location: {fs_location:?}, Protocol: {fs_protocol:?}",
    );

    if protected && !force {
        return Err(ProtectedTabularDeletionWithoutForce::new(warehouse_id, tabular_id).into());
    }
    if let Some(required_metadata_location) = required_metadata_location
        && metadata_location != Some(required_metadata_location.to_string())
    {
        return Err(ConcurrentUpdateError::new(warehouse_id, tabular_id).into());
    }
    sqlx::query("DELETE FROM tabular WHERE tabular_id = ? AND warehouse_id = ?")
        .bind(*tabular_id)
        .bind(*warehouse_id)
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
    Ok(join_location(&fs_protocol, &fs_location).map_err(InternalParseLocationError::from)?)
}

pub(crate) async fn set_tabular_protected(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    protected: bool,
    conn: &mut MySqlConnection,
) -> Result<ViewOrTableInfo, SetTabularProtectionError> {
    tracing::debug!(
        "Setting tabular protection for {} ({}) to {}",
        tabular_id,
        tabular_id.typ_str(),
        protected
    );
    let not_found = || TabularNotFound::new(warehouse_id, tabular_id);
    let locked = sqlx::query(
        "SELECT t.tabular_id FROM tabular t
         INNER JOIN warehouse w ON w.warehouse_id = t.warehouse_id AND w.status = 'active'
         WHERE t.warehouse_id = ? AND t.tabular_id = ? AND t.typ = ?
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(*tabular_id)
    .bind(TabularType::from(tabular_id).as_str())
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    if locked.is_none() {
        return Err(not_found().into());
    }
    sqlx::query("UPDATE tabular SET protected = ? WHERE warehouse_id = ? AND tabular_id = ?")
        .bind(protected)
        .bind(*warehouse_id)
        .bind(*tabular_id)
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
    Ok(read_tabular(warehouse_id, *tabular_id, conn)
        .await?
        .ok_or_else(not_found)?)
}

pub(crate) async fn get_tabular_infos_by_s3_location(
    warehouse_id: WarehouseId,
    location: &Location,
    list_flags: TabularListFlags,
    conn: &mut MySqlConnection,
) -> Result<Option<ViewOrTableInfo>, GetTabularInfoByLocationError> {
    let fs_location = fs_location_of(location);
    let partial_locations = get_partial_fs_locations(location)?;
    tracing::trace!(
        "Looking for tabular in warehouse {warehouse_id} at location {location} (partial locations: {partial_locations:?})",
    );
    let partial_locations = serde_json::to_string(&partial_locations)
        .map_err(|e| SerializationError::new("partial locations", e))?;
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
         WHERE t.warehouse_id = ? AND w.status = 'active'
         AND t.fs_location IN (SELECT p COLLATE utf8mb4_nopad_bin
             FROM JSON_TABLE(?, '$[*]' COLUMNS (p TEXT PATH '$')) j)
         AND LENGTH(t.fs_location) <= ?
         AND (t.deleted_at IS NULL OR ?)
         LIMIT 1"
    )))
    .bind(*warehouse_id)
    .bind(partial_locations)
    .bind(
        i64::try_from(fs_location.len())
            .unwrap_or(i64::MAX)
            .saturating_add(1),
    )
    .bind(list_flags.include_deleted)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?;
    let Some(row) = row else {
        tracing::debug!("Tabular at location {location} not found");
        return Ok(None);
    };
    let row = TabularRow::from_row(&row)?;
    if !list_flags.include_staged
        && row.metadata_location.is_none()
        && row.typ != TabularType::GenericTable
    {
        return Ok(None);
    }
    Ok(with_properties(warehouse_id, vec![row])?.pop())
}

/// `namespace.name` of the tabular `t`, lowercased. The stored namespace path is a JSON array of
/// strings: each element is decoded, so quotes and backslashes of a name are the characters of the
/// name, and the elements are joined with dots.
const SEARCH_NAME: &str = "LOWER(CONCAT( \
    (SELECT CAST(GROUP_CONCAT(j.segment ORDER BY j.position SEPARATOR '.') \
         AS CHAR CHARACTER SET utf8mb4) COLLATE utf8mb4_nopad_bin \
     FROM JSON_TABLE(t.tabular_namespace_name, '$[*]' COLUMNS (position FOR ORDINALITY, \
         segment VARCHAR(1024) CHARACTER SET utf8mb4 COLLATE utf8mb4_nopad_bin PATH '$')) j), \
    '.', t.name))";

/// Up to 10 live tabulars of an active warehouse matching `search_term`.
///
/// A term that is an id finds the tabular with that id, or the tabulars of the namespace with
/// that id. Any other term finds the tabulars whose `namespace.name` contains it, upper and lower
/// case alike, closest first: the distance is the share of the name the term leaves uncovered.
pub(crate) async fn search_tabular(
    warehouse_id: WarehouseId,
    search_term: &str,
    conn: &mut MySqlConnection,
) -> Result<
    lakekeeper::service::CatalogSearchTabularResponse,
    lakekeeper::service::SearchTabularError,
> {
    use lakekeeper::service::{CatalogSearchTabularInfo, CatalogSearchTabularResponse};

    let filter = "t.warehouse_id = ? AND w.status = 'active' AND t.deleted_at IS NULL
         AND (t.metadata_location IS NOT NULL OR t.typ = 'generic-table')";
    let (rows, term) = if let Ok(id) = Uuid::try_parse(search_term) {
        // `AssertSqlSafe`: only constants are interpolated.
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
             WHERE {filter} AND (t.tabular_id = ? OR t.namespace_id = ?)
             ORDER BY t.tabular_id = ? DESC LIMIT 10"
        )))
        .bind(*warehouse_id)
        .bind(id)
        .bind(id)
        .bind(id)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?;
        (rows, None)
    } else {
        let term = search_term.to_lowercase();
        if term.is_empty() {
            return Ok(CatalogSearchTabularResponse {
                search_results: Vec::new(),
            });
        }
        // `AssertSqlSafe`: only constants are interpolated.
        let rows = sqlx::query(AssertSqlSafe(format!(
            "SELECT {TABULAR_COLUMNS}, {SEARCH_NAME} AS search_name FROM {TABULAR_FROM}
             WHERE {filter} AND LOCATE(?, {SEARCH_NAME}) > 0
             ORDER BY CHAR_LENGTH(search_name), t.tabular_id LIMIT 10"
        )))
        .bind(*warehouse_id)
        .bind(&term)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?;
        (rows, Some(term))
    };
    let distances: Vec<Option<f32>> = rows
        .iter()
        .map(|row| {
            term.as_ref().map(|term| {
                let name: String = row.get("search_name");
                let covered = term.chars().count() as f64 / name.chars().count().max(1) as f64;
                #[allow(clippy::cast_possible_truncation)] // a share in [0, 1]
                let distance = (1.0 - covered.min(1.0)) as f32;
                distance
            })
        })
        .collect();
    let rows = rows
        .iter()
        .map(TabularRow::from_row)
        .collect::<Result<Vec<_>, _>>()?;
    let infos = with_properties(warehouse_id, rows)?;
    Ok(CatalogSearchTabularResponse {
        search_results: infos
            .into_iter()
            .zip(distances)
            .map(|(tabular, distance)| CatalogSearchTabularInfo { tabular, distance })
            .collect(),
    })
}
