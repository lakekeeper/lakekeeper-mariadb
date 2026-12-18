use iceberg::TableIdent;
use lakekeeper::{
    CONFIG, WarehouseId,
    api::iceberg::v1::PaginatedMapping,
    service::{
        CatalogBackendError, CreateGenericTableError, CreateTabularError, DropGenericTableError,
        DropTabularError, GenericTableAlreadyExists, GenericTableCreation, GenericTableFormat,
        GenericTableId, GenericTableInfo, GenericTableListEntry, GenericTableNotFound,
        ListGenericTablesError, LoadGenericTableError, NamespaceId, NamespaceVersion, TabularId,
        WarehouseVersion, storage::join_location,
    },
};
use sqlx::{AssertSqlSafe, MySqlConnection, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

use super::{CreateTabular, TabularType, create_tabular, drop_tabular};
use crate::{
    dbutils::{backend_error, json_from_db},
    namespace::ident,
    pagination::{PaginateToken, V1PaginateToken},
};

const GENERIC_TABLE_SELECT: &str = "SELECT t.tabular_id, w.version AS warehouse_version,
        t.namespace_id, n.version AS namespace_version, t.tabular_namespace_name, t.name,
        gt.format, t.fs_location, t.fs_protocol, t.protected, gt.doc, gt.schema_info,
        gt.statistics,
        (SELECT JSON_OBJECTAGG(p.`key`, p.value) FROM generic_table_properties p
            WHERE p.warehouse_id = t.warehouse_id AND p.generic_table_id = t.tabular_id
            AND p.value IS NOT NULL) AS properties
    FROM tabular t
    INNER JOIN generic_table gt
        ON gt.warehouse_id = t.warehouse_id AND gt.generic_table_id = t.tabular_id
    INNER JOIN warehouse w ON w.warehouse_id = t.warehouse_id AND w.status = 'active'
    INNER JOIN namespace n ON n.namespace_id = t.namespace_id AND n.warehouse_id = t.warehouse_id
    WHERE t.warehouse_id = ? AND t.typ = 'generic-table' AND t.deleted_at IS NULL";

fn optional_json(
    row: &MySqlRow,
    column: &str,
) -> Result<Option<serde_json::Value>, CatalogBackendError> {
    row.get::<Option<String>, _>(column)
        .map(|value| json_from_db(&value))
        .transpose()
        .map_err(CatalogBackendError::new_unexpected)
}

/// The generic table of `row`, from [`GENERIC_TABLE_SELECT`], with its properties.
fn generic_table_info(
    warehouse_id: WarehouseId,
    row: &MySqlRow,
) -> Result<GenericTableInfo, CatalogBackendError> {
    let id = row.get::<Hyphenated, _>("tabular_id").into_uuid();
    let namespace_id = NamespaceId::from(row.get::<Hyphenated, _>("namespace_id").into_uuid());
    let namespace_name: Vec<String> = json_from_db(row.get("tabular_namespace_name"))
        .map_err(CatalogBackendError::new_unexpected)?;
    let namespace_ident = ident(&namespace_name, warehouse_id, Some(namespace_id))
        .map_err(CatalogBackendError::new_unexpected)?;
    let location = join_location(row.get("fs_protocol"), row.get("fs_location"))
        .map_err(CatalogBackendError::new_unexpected)?;
    let name: String = row.get("name");
    // Read with the table by the statement that read it: a concurrent drop cannot leave the
    // table with the properties of no table.
    let properties: std::collections::HashMap<String, String> = row
        .get::<Option<String>, _>("properties")
        .map(|properties| json_from_db(&properties))
        .transpose()
        .map_err(CatalogBackendError::new_unexpected)?
        .unwrap_or_default();
    Ok(GenericTableInfo {
        generic_table_id: id.into(),
        warehouse_id,
        warehouse_version: WarehouseVersion::new(row.get("warehouse_version")),
        namespace_id,
        namespace_version: NamespaceVersion::new(row.get("namespace_version")),
        tabular_ident: TableIdent::new(namespace_ident.clone(), name.clone()),
        namespace_ident,
        name,
        location,
        properties,
        protected: row.get("protected"),
        format: GenericTableFormat::from(row.get::<String, _>("format")),
        doc: row.get("doc"),
        schema: optional_json(row, "schema_info")?,
        statistics: optional_json(row, "statistics")?,
    })
}

pub(crate) async fn create_generic_table(
    creation: GenericTableCreation,
    conn: &mut MySqlConnection,
) -> Result<GenericTableInfo, CreateGenericTableError> {
    let id: Uuid = *creation.generic_table_id;
    let tabular_info = create_tabular(
        CreateTabular {
            id,
            name: &creation.name,
            namespace_id: *creation.namespace_id,
            warehouse_id: *creation.warehouse_id,
            typ: TabularType::GenericTable,
            metadata_location: None,
            location: &creation.location,
        },
        conn,
    )
    .await
    .map_err(|e| match e {
        CreateTabularError::TabularAlreadyExists(_) => {
            CreateGenericTableError::from(GenericTableAlreadyExists::new())
        }
        CreateTabularError::CatalogBackendError(e) => e.into(),
        CreateTabularError::InternalParseLocationError(e) => e.into(),
        CreateTabularError::LocationAlreadyTaken(e) => e.into(),
        CreateTabularError::InvalidNamespaceIdentifier(e) => e.into(),
    })?;

    sqlx::query(
        "INSERT INTO generic_table (warehouse_id, generic_table_id, format, doc, schema_info, statistics)
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(*creation.warehouse_id)
    .bind(id)
    .bind(creation.format.as_str())
    .bind(creation.doc.as_deref())
    .bind(creation.schema.as_ref().map(ToString::to_string))
    .bind(creation.statistics.as_ref().map(ToString::to_string))
    .execute(&mut *conn)
    .await
    .map_err(|e| CreateGenericTableError::from(backend_error(e)))?;

    if !creation.properties.is_empty() {
        let mut query = sqlx::QueryBuilder::<sqlx::MySql>::new(
            "INSERT INTO generic_table_properties (warehouse_id, generic_table_id, `key`, value) ",
        );
        query.push_values(&creation.properties, |mut row, (key, value)| {
            row.push_bind(*creation.warehouse_id)
                .push_bind(id)
                .push_bind(key)
                .push_bind(value);
        });
        query
            .build()
            .execute(&mut *conn)
            .await
            .map_err(|e| CreateGenericTableError::from(backend_error(e)))?;
    }

    let generic_tabular = tabular_info
        .into_generic_table_info()
        .expect("create_tabular returned GenericTable type");
    let tabular_ident = generic_tabular.tabular_ident;
    Ok(GenericTableInfo {
        generic_table_id: id.into(),
        warehouse_id: generic_tabular.warehouse_id,
        warehouse_version: generic_tabular.warehouse_version,
        namespace_id: generic_tabular.namespace_id,
        namespace_version: generic_tabular.namespace_version,
        namespace_ident: tabular_ident.namespace.clone(),
        name: tabular_ident.name.clone(),
        tabular_ident,
        location: generic_tabular.location,
        properties: creation.properties,
        protected: generic_tabular.protected,
        format: creation.format,
        doc: creation.doc,
        schema: creation.schema,
        statistics: creation.statistics,
    })
}

pub(crate) async fn load_generic_table(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    table_name: &str,
    conn: &mut MySqlConnection,
) -> Result<GenericTableInfo, LoadGenericTableError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "{GENERIC_TABLE_SELECT} AND t.namespace_id = ? AND t.name = ?"
    )))
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .bind(table_name)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(GenericTableNotFound::new)?;
    Ok(generic_table_info(warehouse_id, &row)?)
}

/// Loads a generic table by its stable id. Use this when the caller already holds an authorized
/// identity: a concurrent rename and create under the same name between the check and the load
/// cannot swap the row.
pub(crate) async fn load_generic_table_by_id(
    warehouse_id: WarehouseId,
    generic_table_id: GenericTableId,
    conn: &mut MySqlConnection,
) -> Result<GenericTableInfo, LoadGenericTableError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "{GENERIC_TABLE_SELECT} AND t.tabular_id = ?"
    )))
    .bind(*warehouse_id)
    .bind(*generic_table_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(backend_error)?
    .ok_or_else(GenericTableNotFound::new)?;
    Ok(generic_table_info(warehouse_id, &row)?)
}

pub(crate) async fn list_generic_tables(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    namespace_ident: &iceberg::NamespaceIdent,
    page_size: Option<i64>,
    page_token: Option<&str>,
    conn: &mut MySqlConnection,
) -> Result<PaginatedMapping<GenericTableId, GenericTableListEntry>, ListGenericTablesError> {
    let page_size = CONFIG.page_size_or_pagination_default(page_size);
    // A bad token is the caller's mistake and keeps its `400`.
    let token = page_token
        .map(PaginateToken::<Uuid>::try_from)
        .transpose()?;
    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .map_or((None, None), |(ts, id)| (Some(ts.naive_utc()), Some(*id)));

    let rows = sqlx::query(
        "SELECT t.tabular_id, t.warehouse_id, t.namespace_id, t.name, gt.format, t.protected,
             t.created_at
         FROM tabular t
         INNER JOIN generic_table gt
             ON gt.warehouse_id = t.warehouse_id AND gt.generic_table_id = t.tabular_id
         INNER JOIN warehouse w ON w.warehouse_id = t.warehouse_id AND w.status = 'active'
         WHERE t.warehouse_id = ? AND t.namespace_id = ?
         AND t.typ = 'generic-table' AND t.deleted_at IS NULL
         AND (? IS NULL OR t.created_at > ? OR (t.created_at = ? AND t.tabular_id > ?))
         ORDER BY t.created_at, t.tabular_id
         LIMIT ?",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_id)
    .bind(page_size)
    .fetch_all(&mut *conn)
    .await
    .map_err(|e| ListGenericTablesError::from(backend_error(e)))?;

    let mut entries = PaginatedMapping::with_capacity(rows.len());
    for row in &rows {
        let generic_table_id = row.get::<Hyphenated, _>("tabular_id").into_uuid();
        let created_at = row.get::<chrono::NaiveDateTime, _>("created_at").and_utc();
        let name: String = row.get("name");
        let next_page_token = PaginateToken::V1(V1PaginateToken {
            created_at,
            id: generic_table_id,
        })
        .to_string();
        entries.insert(
            generic_table_id.into(),
            GenericTableListEntry {
                generic_table_id: generic_table_id.into(),
                warehouse_id: row.get::<Hyphenated, _>("warehouse_id").into_uuid().into(),
                namespace_id: row.get::<Hyphenated, _>("namespace_id").into_uuid().into(),
                tabular_ident: TableIdent::new(namespace_ident.clone(), name.clone()),
                name,
                format: GenericTableFormat::from(row.get::<String, _>("format")),
                namespace_ident: namespace_ident.clone(),
                protected: row.get("protected"),
                created_at,
            },
            next_page_token,
        );
    }
    Ok(entries)
}

pub(crate) async fn drop_generic_table(
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    table_name: &str,
    conn: &mut MySqlConnection,
) -> Result<GenericTableId, DropGenericTableError> {
    let id: Hyphenated = sqlx::query_scalar(
        "SELECT t.tabular_id FROM tabular t
         INNER JOIN warehouse w ON w.warehouse_id = t.warehouse_id AND w.status = 'active'
         WHERE t.warehouse_id = ? AND t.namespace_id = ? AND t.name = ?
         AND t.typ = 'generic-table' AND t.deleted_at IS NULL",
    )
    .bind(*warehouse_id)
    .bind(*namespace_id)
    .bind(table_name)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| DropGenericTableError::from(backend_error(e)))?
    .ok_or_else(GenericTableNotFound::new)?;
    let generic_table_id = GenericTableId::from(id.into_uuid());

    drop_tabular(
        warehouse_id,
        TabularId::GenericTable(generic_table_id),
        false,
        None,
        conn,
    )
    .await
    .map_err(|e| match e {
        DropTabularError::TabularNotFound(_) => {
            DropGenericTableError::from(GenericTableNotFound::new())
        }
        DropTabularError::CatalogBackendError(e) => e.into(),
        DropTabularError::InvalidNamespaceIdentifier(e) => e.into(),
        DropTabularError::InternalParseLocationError(e) => e.into(),
        DropTabularError::ProtectedTabularDeletionWithoutForce(e) => e.into(),
        DropTabularError::ConcurrentUpdateError(e) => e.into(),
    })?;
    Ok(generic_table_id)
}
