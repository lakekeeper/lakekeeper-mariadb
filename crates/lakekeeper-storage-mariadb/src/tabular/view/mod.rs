mod load;

use std::{
    collections::{HashMap, HashSet},
    str::FromStr as _,
};

use iceberg::spec::{ViewMetadata, ViewRepresentation, ViewVersionRef};
use lakekeeper::{
    WarehouseId,
    service::{
        CatalogBackendError, CommitViewError, ConcurrentUpdateError, ConversionError,
        CreateViewError, CreateViewVersionError, InternalParseLocationError, NamespaceId,
        SerializationError, TabularNotFound, UnexpectedTabularInResponse, ViewId, ViewInfo,
    },
};
use lakekeeper_io::Location;
pub(crate) use load::load_view;
use sqlx::{AssertSqlSafe, MySql, MySqlConnection, QueryBuilder, Row};
use uuid::{Uuid, fmt::Hyphenated};

use super::{
    CreateTabular, TABULAR_COLUMNS, TABULAR_FROM, TabularRow, TabularType, create_tabular,
    ensure_location_available, fs_location_of, table::SchemaFieldBatch,
};
use crate::{dbutils::backend_error, namespace::path_json, normalized_schema::flatten_schema};

/// The only view format version: `view.view_format_version` is `ENUM('v1')`.
fn view_format_version_to_db(version: iceberg::spec::ViewFormatVersion) -> &'static str {
    match version {
        iceberg::spec::ViewFormatVersion::V1 => "v1",
    }
}

pub(crate) async fn create_view(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    metadata_location: &Location,
    conn: &mut MySqlConnection,
    name: &str,
    metadata: &ViewMetadata,
) -> Result<ViewInfo, CreateViewError> {
    let location =
        Location::from_str(metadata.location()).map_err(InternalParseLocationError::from)?;
    let tabular_info = create_tabular(
        CreateTabular {
            id: metadata.uuid(),
            name,
            namespace_id: *namespace_id,
            warehouse_id: *warehouse_id,
            typ: TabularType::View,
            metadata_location: Some(metadata_location),
            location: &location,
        },
        &mut *conn,
    )
    .await?;
    let Some(view_info) = tabular_info.into_view_info() else {
        return Err(UnexpectedTabularInResponse::new()
            .append_detail("Expected created tabular to be of type view")
            .into());
    };

    sqlx::query("INSERT INTO view (warehouse_id, view_id, view_format_version) VALUES (?, ?, ?)")
        .bind(*warehouse_id)
        .bind(metadata.uuid())
        .bind(view_format_version_to_db(metadata.format_version()))
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
    populate_view_metadata(warehouse_id, metadata.uuid(), metadata, conn).await?;
    Ok(with_properties(view_info, metadata))
}

pub(crate) async fn commit_existing_view(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    metadata_location: &Location,
    previous_metadata_location: &Location,
    conn: &mut MySqlConnection,
    metadata: &ViewMetadata,
) -> Result<ViewInfo, CommitViewError> {
    let location =
        Location::from_str(metadata.location()).map_err(InternalParseLocationError::from)?;
    let view_id = ViewId::from(metadata.uuid());

    // Held through the writes below, so a concurrent commit waits here and then fails the
    // location compare.
    let current: Option<String> = sqlx::query_scalar(
        "SELECT metadata_location FROM tabular
         WHERE warehouse_id = ? AND tabular_id = ? AND typ = 'view'
         AND deleted_at IS NULL AND namespace_id = ?
         FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(*view_id)
    .bind(*namespace_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Error locking view row for commit."))?
    .ok_or_else(|| TabularNotFound::new(warehouse_id, view_id))?;
    if current.as_deref() != Some(previous_metadata_location.as_str()) {
        return Err(ConcurrentUpdateError::new(warehouse_id, view_id).into());
    }

    ensure_location_available(*warehouse_id, *view_id, &location, &mut *conn).await?;

    sqlx::query(
        "UPDATE tabular SET metadata_location = ?, fs_protocol = ?, fs_location = ?
         WHERE warehouse_id = ? AND tabular_id = ?",
    )
    .bind(metadata_location.to_string())
    .bind(location.scheme())
    .bind(fs_location_of(&location))
    .bind(*warehouse_id)
    .bind(*view_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| {
        backend_error(e).append_detail("Error updating tabular row during view commit.")
    })?;

    clear_view_metadata(warehouse_id, *view_id, conn).await?;
    populate_view_metadata(warehouse_id, *view_id, metadata, conn).await?;

    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TABULAR_COLUMNS} FROM {TABULAR_FROM}
         WHERE t.warehouse_id = ? AND t.tabular_id = ?"
    )))
    .bind(*warehouse_id)
    .bind(*view_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(|| TabularNotFound::new(warehouse_id, view_id))?;
    let info = TabularRow::from_row(&row)?
        .into_info(warehouse_id, HashMap::new())
        .map_err(|e| match e {
            super::FromTabularRowError::InvalidNamespaceIdentifier(e) => CommitViewError::from(e),
            super::FromTabularRowError::InternalParseLocationError(e) => e.into(),
            super::FromTabularRowError::CatalogBackendError(e) => e.into(),
        })?;
    let Some(view_info) = info.into_view_info() else {
        return Err(UnexpectedTabularInResponse::new()
            .append_detail("Expected committed tabular to be of type view")
            .into());
    };
    Ok(with_properties(view_info, metadata))
}

/// The properties just written, from the metadata.
fn with_properties(mut view_info: ViewInfo, metadata: &ViewMetadata) -> ViewInfo {
    view_info.properties.clone_from(metadata.properties());
    view_info
}

async fn populate_view_metadata(
    warehouse_id: WarehouseId,
    view_id: Uuid,
    metadata: &ViewMetadata,
    conn: &mut MySqlConnection,
) -> Result<(), CreateViewError> {
    // Schemas first: versions reference them; versions are referenced by the rest.
    sync_view_schemas(warehouse_id, view_id, metadata, conn).await?;
    insert_view_versions(warehouse_id, view_id, metadata.versions(), conn).await?;
    insert_view_representations(warehouse_id, view_id, metadata.versions(), conn).await?;
    sqlx::query(
        "INSERT INTO current_view_metadata_version (warehouse_id, view_id, version_id)
         VALUES (?, ?, ?)
         ON DUPLICATE KEY UPDATE version_id = VALUES(version_id)",
    )
    .bind(*warehouse_id)
    .bind(view_id)
    .bind(metadata.current_version_id())
    .execute(&mut *conn)
    .await
    .map_err(|e| backend_error(e).append_detail("Error setting current view metadata version."))?;
    insert_view_version_log(warehouse_id, view_id, metadata.history(), conn).await?;

    let properties: Vec<(&String, &String)> = metadata.properties().iter().collect();
    if !properties.is_empty() {
        let mut query = QueryBuilder::<MySql>::new(
            "INSERT INTO view_properties (warehouse_id, view_id, `key`, value) ",
        );
        query.push_values(&properties, |mut row, (key, value)| {
            row.push_bind(*warehouse_id)
                .push_bind(view_id)
                .push_bind(*key)
                .push_bind(*value);
        });
        query.push(" ON DUPLICATE KEY UPDATE value = VALUES(value)");
        query
            .build()
            .execute(&mut *conn)
            .await
            .map_err(|e| backend_error(e).append_detail("Error setting view properties."))?;
    }
    Ok(())
}

/// Clears what a commit rewrites, except schemas, which [`sync_view_schemas`] reconciles so the
/// column identities of persisting columns survive. Deleting the versions cascades to their
/// representations, log entries and the current version.
async fn clear_view_metadata(
    warehouse_id: WarehouseId,
    view_id: Uuid,
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    sqlx::query("DELETE FROM view_properties WHERE warehouse_id = ? AND view_id = ?")
        .bind(*warehouse_id)
        .bind(view_id)
        .execute(&mut *conn)
        .await
        .map_err(|e| {
            backend_error(e).append_detail("Error clearing view properties before commit.")
        })?;
    sqlx::query("DELETE FROM view_version WHERE warehouse_id = ? AND view_id = ?")
        .bind(*warehouse_id)
        .bind(view_id)
        .execute(&mut *conn)
        .await
        .map_err(|e| {
            backend_error(e).append_detail("Error clearing view versions before commit.")
        })?;
    Ok(())
}

async fn insert_view_version_log(
    warehouse_id: WarehouseId,
    view_id: Uuid,
    log: &[iceberg::spec::ViewVersionLog],
    conn: &mut MySqlConnection,
) -> Result<(), CreateViewError> {
    if log.is_empty() {
        return Ok(());
    }
    let entries = log
        .iter()
        .map(|entry| {
            Ok((
                entry.version_id(),
                entry
                    .timestamp()
                    .map_err(|e| ConversionError::new("view_version_log.timestamp", e))?
                    .naive_utc(),
            ))
        })
        .collect::<Result<Vec<_>, ConversionError>>()?;
    let mut query = QueryBuilder::<MySql>::new(
        "INSERT INTO view_version_log (warehouse_id, view_id, version_id, `timestamp`) ",
    );
    query.push_values(&entries, |mut row, (version_id, timestamp)| {
        row.push_bind(*warehouse_id)
            .push_bind(view_id)
            .push_bind(*version_id)
            .push_bind(*timestamp);
    });
    query
        .build()
        .execute(&mut *conn)
        .await
        .map_err(|e| backend_error(e).append_detail("Error inserting view version log."))?;
    Ok(())
}

/// Makes the stored schemas exactly the metadata's: adds the new ones before removing the old,
/// so a column that persists keeps a field row throughout and its column identity is never
/// reaped and recreated.
async fn sync_view_schemas(
    warehouse_id: WarehouseId,
    view_id: Uuid,
    metadata: &ViewMetadata,
    conn: &mut MySqlConnection,
) -> Result<(), CreateViewError> {
    let existing: HashSet<i32> = sqlx::query_scalar::<_, i32>(
        "SELECT schema_id FROM view_schema WHERE warehouse_id = ? AND view_id = ?",
    )
    .bind(*warehouse_id)
    .bind(view_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?
    .into_iter()
    .collect();
    let desired: HashSet<i32> = metadata.schemas_iter().map(|s| s.schema_id()).collect();

    let mut batch = SchemaFieldBatch::default();
    for schema in metadata.schemas_iter() {
        if existing.contains(&schema.schema_id()) {
            continue;
        }
        sqlx::query("INSERT INTO view_schema (warehouse_id, view_id, schema_id) VALUES (?, ?, ?)")
            .bind(*warehouse_id)
            .bind(view_id)
            .bind(schema.schema_id())
            .execute(&mut *conn)
            .await
            .map_err(backend_error)?;
        let flat = flatten_schema(schema)
            .map_err(|e| ConversionError::new("Failed to flatten view schema", e))?;
        batch.push_schema(*warehouse_id, view_id, schema.schema_id(), flat);
    }
    batch.flush(conn).await?;

    let removed: Vec<i32> = existing.difference(&desired).copied().collect();
    if !removed.is_empty() {
        let removed =
            serde_json::to_string(&removed).map_err(CatalogBackendError::new_unexpected)?;
        // Fields first: their delete trigger removes the column identities no schema uses.
        sqlx::query(
            "DELETE FROM schema_field WHERE warehouse_id = ? AND tabular_id = ?
             AND schema_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id INT PATH '$')) j)",
        )
        .bind(*warehouse_id)
        .bind(view_id)
        .bind(&removed)
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
        sqlx::query(
            "DELETE FROM view_schema WHERE warehouse_id = ? AND view_id = ?
             AND schema_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id INT PATH '$')) j)",
        )
        .bind(*warehouse_id)
        .bind(view_id)
        .bind(&removed)
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
    }
    Ok(())
}

/// The ids of the namespaces in `paths`, by the path as requested: a namespace is found whatever
/// the upper and lower case of the request, and the key keeps the request's spelling. Paths not
/// in the warehouse are absent.
async fn resolve_namespace_paths(
    warehouse_id: WarehouseId,
    paths: &HashSet<Vec<String>>,
    conn: &mut MySqlConnection,
) -> Result<HashMap<Vec<String>, Uuid>, CatalogBackendError> {
    if paths.is_empty() {
        return Ok(HashMap::new());
    }
    let requested: Vec<String> = paths.iter().map(|p| path_json(p)).collect();
    let requested =
        serde_json::to_string(&requested).map_err(CatalogBackendError::new_unexpected)?;
    let rows = sqlx::query(
        "SELECT r.req, n.namespace_id
         FROM JSON_TABLE(?, '$[*]' COLUMNS (req VARCHAR(700) PATH '$')) r
         INNER JOIN namespace n ON n.warehouse_id = ?
             AND n.namespace_path = r.req COLLATE utf8mb4_uca1400_as_ci",
    )
    .bind(requested)
    .bind(*warehouse_id)
    .fetch_all(conn)
    .await
    .map_err(|e| {
        backend_error(e)
            .append_detail("Error resolving default-namespace paths during view commit.")
    })?;
    rows.iter()
        .map(|row| {
            Ok((
                crate::dbutils::json_from_db(row.get("req"))
                    .map_err(CatalogBackendError::new_unexpected)?,
                row.get::<Hyphenated, _>("namespace_id").into_uuid(),
            ))
        })
        .collect()
}

/// Inserts every version. An empty default namespace (some engines send none) and one that is
/// not in the warehouse are stored as `NULL`; loading returns an empty namespace for both.
async fn insert_view_versions<'a>(
    warehouse_id: WarehouseId,
    view_id: Uuid,
    versions: impl IntoIterator<Item = &'a ViewVersionRef>,
    conn: &mut MySqlConnection,
) -> Result<(), CreateViewVersionError> {
    let versions: Vec<&ViewVersionRef> = versions.into_iter().collect();
    if versions.is_empty() {
        return Ok(());
    }
    let unique_ns: HashSet<Vec<String>> = versions
        .iter()
        .map(|v| v.default_namespace().clone().inner())
        .filter(|ns| !ns.is_empty())
        .collect();
    let ns_map = resolve_namespace_paths(warehouse_id, &unique_ns, &mut *conn).await?;

    let rows = versions
        .iter()
        .map(|v| {
            let ns_path = v.default_namespace().clone().inner();
            Ok((
                v.version_id(),
                v.schema_id(),
                v.timestamp()
                    .map_err(|e| ConversionError::new("view_version.timestamp", e))?
                    .naive_utc(),
                ns_map.get(&ns_path).copied(),
                v.default_catalog().cloned(),
                serde_json::to_string(v.summary())
                    .map_err(|e| SerializationError::new("view_version.summary", e))?,
            ))
        })
        .collect::<Result<Vec<_>, CreateViewVersionError>>()?;
    let mut query = QueryBuilder::<MySql>::new(
        "INSERT INTO view_version (warehouse_id, view_id, version_id, schema_id, `timestamp`,
             default_namespace_id, default_catalog, summary) ",
    );
    query.push_values(
        &rows,
        |mut row, (version_id, schema_id, timestamp, namespace_id, catalog, summary)| {
            row.push_bind(*warehouse_id)
                .push_bind(view_id)
                .push_bind(*version_id)
                .push_bind(*schema_id)
                .push_bind(*timestamp)
                .push_bind(*namespace_id)
                .push_bind(catalog.clone())
                .push_bind(summary.clone());
        },
    );
    query
        .build()
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
    Ok(())
}

async fn insert_view_representations<'a>(
    warehouse_id: WarehouseId,
    view_id: Uuid,
    versions: impl IntoIterator<Item = &'a ViewVersionRef>,
    conn: &mut MySqlConnection,
) -> Result<(), CreateViewVersionError> {
    let mut rows = Vec::new();
    for v in versions {
        for rep in v.representations().iter() {
            let ViewRepresentation::Sql(repr) = rep;
            rows.push((v.version_id(), repr.sql.clone(), repr.dialect.clone()));
        }
    }
    if rows.is_empty() {
        return Ok(());
    }
    let mut query = QueryBuilder::<MySql>::new(
        "INSERT INTO view_representation (warehouse_id, view_id, view_version_id, typ, `sql`, dialect) ",
    );
    query.push_values(&rows, |mut row, (version_id, sql, dialect)| {
        row.push_bind(*warehouse_id)
            .push_bind(view_id)
            .push_bind(*version_id)
            .push_bind("sql")
            .push_bind(sql.clone())
            .push_bind(dialect.clone());
    });
    query
        .build()
        .execute(&mut *conn)
        .await
        .map_err(|e| backend_error(e).append_detail("Error inserting view representations."))?;
    Ok(())
}
