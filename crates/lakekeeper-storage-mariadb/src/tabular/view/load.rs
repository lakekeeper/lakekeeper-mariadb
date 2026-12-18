use std::{
    collections::{HashMap, HashSet},
    str::FromStr as _,
    sync::{Arc, LazyLock},
};

use iceberg::{
    NamespaceIdent,
    spec::{
        SqlViewRepresentation, ViewMetadata, ViewMetadataParts, ViewRepresentation,
        ViewRepresentations, ViewVersion, ViewVersionId, ViewVersionLog,
    },
};
use lakekeeper::{
    WarehouseId,
    service::{
        CatalogBackendError, CatalogView, InternalParseLocationError,
        InvalidViewRepresentationsInternal, LoadViewError, NamespaceId,
        RequiredViewComponentMissing, TabularNotFound, ViewId,
        ViewMetadataValidationFailedInternal, storage::join_location,
    },
};
use lakekeeper_io::Location;
use sqlx::{MySqlConnection, Row, mysql::MySqlRow};
use uuid::fmt::Hyphenated;

use crate::{
    dbutils::{backend_error, json_from_db},
    namespace::get_namespaces_by_id,
    normalized_schema::{SchemaFieldRow, assemble_schemas},
};

// Some engines (e.g. Spark) send no default namespace, though the field is required. Such a
// version loads with an empty `NamespaceIdent`, which `from_vec` does not allow.
static EMPTY_NAMESPACE_IDENT: LazyLock<NamespaceIdent> =
    LazyLock::new(|| serde_json::from_value(serde_json::Value::Array(vec![])).unwrap());

fn missing(
    warehouse_id: WarehouseId,
    view_id: ViewId,
    detail: &str,
) -> RequiredViewComponentMissing {
    RequiredViewComponentMissing::new(warehouse_id, view_id).append_detail(detail)
}

async fn view_rows(
    query: &'static str,
    warehouse_id: WarehouseId,
    view_id: ViewId,
    conn: &mut MySqlConnection,
) -> Result<Vec<MySqlRow>, CatalogBackendError> {
    sqlx::query(query)
        .bind(*warehouse_id)
        .bind(*view_id)
        .fetch_all(conn)
        .await
        .map_err(backend_error)
}

/// How often a load starts over when a commit finishes while it reads.
const LOAD_ATTEMPTS: u32 = 5;

/// A load that kept meeting commits.
#[derive(Debug, thiserror::Error)]
#[error("The view changed while it was loaded, {0} times in a row")]
struct ChangedWhileLoading(u32);

/// The metadata location of the view, which every commit of the view replaces.
async fn metadata_location(
    warehouse_id: WarehouseId,
    view_id: ViewId,
    conn: &mut MySqlConnection,
) -> Result<Option<String>, CatalogBackendError> {
    sqlx::query_scalar(
        "SELECT metadata_location FROM tabular WHERE warehouse_id = ? AND tabular_id = ?",
    )
    .bind(*warehouse_id)
    .bind(*view_id)
    .fetch_optional(conn)
    .await
    .map(Option::flatten)
    .map_err(backend_error)
}

/// Loads the view from its stored components.
///
/// The components are read by several statements, and a connection reads the committed state at
/// each of them. A commit replaces the metadata location together with the components, so a
/// load whose view has the same metadata location before and after it read one state; a load
/// that saw a commit finish starts over.
pub(crate) async fn load_view(
    warehouse_id: WarehouseId,
    view_id: ViewId,
    include_deleted: bool,
    conn: &mut MySqlConnection,
) -> Result<CatalogView, LoadViewError> {
    for _ in 0..LOAD_ATTEMPTS {
        let before = metadata_location(warehouse_id, view_id, conn).await?;
        let loaded = load_view_once(warehouse_id, view_id, include_deleted, conn).await?;
        if metadata_location(warehouse_id, view_id, conn).await? == before {
            return Ok(loaded);
        }
    }
    Err(CatalogBackendError::new_unexpected(ChangedWhileLoading(LOAD_ATTEMPTS)).into())
}

#[allow(clippy::too_many_lines)] // one read per component of the view, assembled in order
async fn load_view_once(
    warehouse_id: WarehouseId,
    view_id: ViewId,
    include_deleted: bool,
    conn: &mut MySqlConnection,
) -> Result<CatalogView, LoadViewError> {
    let base = sqlx::query(
        "SELECT v.view_format_version, ta.fs_location, ta.fs_protocol, ta.metadata_location,
             cvv.version_id AS current_version_id, w.version AS warehouse_version
         FROM view v
         INNER JOIN tabular ta ON ta.warehouse_id = v.warehouse_id AND ta.tabular_id = v.view_id
         INNER JOIN warehouse w ON w.warehouse_id = v.warehouse_id
         INNER JOIN current_view_metadata_version cvv
             ON cvv.warehouse_id = v.warehouse_id AND cvv.view_id = v.view_id
         WHERE v.warehouse_id = ? AND v.view_id = ? AND (ta.deleted_at IS NULL OR ?)",
    )
    .bind(*warehouse_id)
    .bind(*view_id)
    .bind(include_deleted)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(|| TabularNotFound::new(warehouse_id, view_id))?;

    let properties: HashMap<String, String> = view_rows(
        "SELECT `key`, value FROM view_properties WHERE warehouse_id = ? AND view_id = ?",
        warehouse_id,
        view_id,
        conn,
    )
    .await?
    .iter()
    .map(|row| (row.get("key"), row.get("value")))
    .collect();

    let version_log = view_rows(
        "SELECT version_id, `timestamp` FROM view_version_log
         WHERE warehouse_id = ? AND view_id = ? ORDER BY `timestamp`, version_id",
        warehouse_id,
        view_id,
        conn,
    )
    .await?
    .iter()
    .map(|row| {
        ViewVersionLog::new(
            row.get("version_id"),
            row.get::<chrono::NaiveDateTime, _>("timestamp")
                .and_utc()
                .timestamp_millis(),
        )
    })
    .collect();

    let mut representations: HashMap<ViewVersionId, Vec<ViewRepresentation>> = HashMap::new();
    for row in view_rows(
        "SELECT view_version_id, typ, `sql`, dialect FROM view_representation
         WHERE warehouse_id = ? AND view_id = ? ORDER BY view_representation_id",
        warehouse_id,
        view_id,
        conn,
    )
    .await?
    {
        let typ: String = row.get("typ");
        if typ != "sql" {
            return Err(
                InvalidViewRepresentationsInternal::new(warehouse_id, view_id)
                    .append_detail(format!("Unknown view representation type `{typ}`"))
                    .into(),
            );
        }
        representations
            .entry(row.get("view_version_id"))
            .or_default()
            .push(ViewRepresentation::Sql(SqlViewRepresentation {
                sql: row.get("sql"),
                dialect: row.get("dialect"),
            }));
    }

    let version_rows = view_rows(
        "SELECT version_id, schema_id, `timestamp`, default_namespace_id, default_catalog, summary
         FROM view_version WHERE warehouse_id = ? AND view_id = ?",
        warehouse_id,
        view_id,
        conn,
    )
    .await?;
    if version_rows.is_empty() {
        return Err(missing(warehouse_id, view_id, "View versions missing").into());
    }
    // The versions of a view mostly share their default namespace: each is looked up once.
    let namespace_ids: Vec<NamespaceId> = version_rows
        .iter()
        .filter_map(|row| row.get::<Option<Hyphenated>, _>("default_namespace_id"))
        .map(|id| NamespaceId::from(id.into_uuid()))
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    let namespaces: HashMap<NamespaceId, NamespaceIdent> = if namespace_ids.is_empty() {
        HashMap::new()
    } else {
        get_namespaces_by_id(warehouse_id, &namespace_ids, conn)
            .await?
            .into_iter()
            .map(|namespace| {
                (
                    namespace.namespace_id(),
                    namespace.namespace_ident().clone(),
                )
            })
            .collect()
    };
    let mut versions = HashMap::with_capacity(version_rows.len());
    for row in &version_rows {
        let version_id: ViewVersionId = row.get("version_id");
        let default_namespace = match row.get::<Option<Hyphenated>, _>("default_namespace_id") {
            None => EMPTY_NAMESPACE_IDENT.clone(),
            Some(id) => {
                let id = NamespaceId::from(id.into_uuid());
                if let Some(namespace) = namespaces.get(&id) {
                    namespace.clone()
                } else {
                    tracing::warn!(
                        "Default namespace id '{id}' not found; returning empty default namespace."
                    );
                    EMPTY_NAMESPACE_IDENT.clone()
                }
            }
        };
        let summary: HashMap<String, String> =
            json_from_db(row.get("summary")).map_err(CatalogBackendError::new_unexpected)?;
        let reps = representations.remove(&version_id).unwrap_or_default();
        let version = ViewVersion::builder()
            .with_timestamp_ms(
                row.get::<chrono::NaiveDateTime, _>("timestamp")
                    .and_utc()
                    .timestamp_millis(),
            )
            .with_version_id(version_id)
            .with_default_namespace(default_namespace)
            .with_default_catalog(row.get("default_catalog"))
            .with_schema_id(row.get("schema_id"))
            .with_summary(summary)
            .with_representations(
                ViewRepresentations::builder()
                    .add_all_representations(reps)
                    .build()
                    .map_err(|e| {
                        InvalidViewRepresentationsInternal::new(warehouse_id, view_id)
                            .append_detail(e.message())
                    })?,
            )
            .build();
        versions.insert(version_id, Arc::new(version));
    }

    let mut schema_rows = Vec::new();
    for row in view_rows(
        "SELECT schema_id, field_id, parent_field_id, ordinal, name, required, doc, type_kind,
             type_params, initial_default, write_default, is_identifier
         FROM schema_field WHERE warehouse_id = ? AND tabular_id = ?
         ORDER BY schema_id, parent_field_id, ordinal",
        warehouse_id,
        view_id,
        conn,
    )
    .await?
    {
        let optional_json = |column: &str| {
            row.get::<Option<String>, _>(column)
                .map(|value| json_from_db(&value))
                .transpose()
                .map_err(CatalogBackendError::new_unexpected)
        };
        schema_rows.push(SchemaFieldRow {
            schema_id: row.get("schema_id"),
            field_id: row.get("field_id"),
            parent_field_id: row.get("parent_field_id"),
            ordinal: row.get("ordinal"),
            name: row.get("name"),
            required: row.get("required"),
            doc: row.get("doc"),
            type_kind: row.get("type_kind"),
            type_params: optional_json("type_params")?,
            initial_default: optional_json("initial_default")?,
            write_default: optional_json("write_default")?,
            is_identifier: row.get("is_identifier"),
        });
    }
    // Every stored schema id, not only the current one: `try_from_parts` validates only the
    // current version's schema, so a schema without fields would otherwise vanish.
    let schema_ids: Vec<i32> = view_rows(
        "SELECT schema_id FROM view_schema WHERE warehouse_id = ? AND view_id = ?",
        warehouse_id,
        view_id,
        conn,
    )
    .await?
    .iter()
    .map(|row| row.get("schema_id"))
    .collect();
    let schemas = assemble_schemas(schema_rows, &schema_ids).map_err(|e| {
        missing(
            warehouse_id,
            view_id,
            &format!("Failed to assemble view schemas from schema_field rows: {e}"),
        )
    })?;

    let format_version: String = base.get("view_format_version");
    if format_version != "v1" {
        return Err(missing(
            warehouse_id,
            view_id,
            &format!("Unknown view format version `{format_version}`"),
        )
        .into());
    }
    let metadata_location: String = base.get("metadata_location");
    let metadata_location =
        Location::from_str(&metadata_location).map_err(InternalParseLocationError::from)?;
    let location = join_location(base.get("fs_protocol"), base.get("fs_location"))
        .map_err(InternalParseLocationError::from)?;
    let metadata = ViewMetadata::try_from_parts(ViewMetadataParts {
        format_version: iceberg::spec::ViewFormatVersion::V1,
        view_uuid: *view_id,
        location: location.to_string(),
        current_version_id: base.get("current_version_id"),
        versions,
        version_log,
        schemas,
        properties,
    })
    .map(Arc::new)
    .map_err(|e| {
        ViewMetadataValidationFailedInternal::new(warehouse_id, view_id).append_detail(e.message())
    })?;

    // A view's schema is its query's output, never empty: no fields means lost rows.
    if metadata.current_schema().as_struct().fields().is_empty() {
        return Err(missing(
            warehouse_id,
            view_id,
            &format!(
                "Current view version {} schema {} has no fields (schema_field rows missing).",
                metadata.current_version_id(),
                metadata.current_schema().schema_id()
            ),
        )
        .into());
    }

    Ok(CatalogView {
        metadata_location,
        warehouse_version: base.get::<i64, _>("warehouse_version").into(),
        metadata,
        location,
    })
}
