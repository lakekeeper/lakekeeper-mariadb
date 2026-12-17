//! Governance tags: definitions, their allowed values, and their attachments to warehouses,
//! namespaces, tabulars and columns.

use std::collections::HashMap;

use lakekeeper::{
    CONFIG, ProjectId,
    api::iceberg::v1::PaginationQuery,
    service::{
        ApplyTagError, CatalogBackendError, CatalogCreateTagDefinitionRequest,
        CreateTagDefinitionError, DatabaseIntegrityError, DeleteTagDefinitionError,
        EffectiveTagCandidate, EffectiveTagSource, GenericTableId, ListTagAttachmentsError,
        ListTagAttachmentsResponse, ListTagDefinitionsError, ListTagDefinitionsResponse,
        NamespaceId, ProjectIdNotFoundError, RemoveTagError, TableId, TabularId, Tag,
        TagAttachmentFilter, TagDefinition, TagDefinitionId, TagDefinitionIdNotFound,
        TagDefinitionInUse, TagId, TagNameAlreadyExists, TagNotFound, TagScope, TagSource,
        TagTarget, TagTargetNotFound, TagValueKind, TagWithName, UpdateTagDefinitionError,
        UpdateTagDefinitionRequest, ViewId, WarehouseId,
    },
};
use sqlx::{AssertSqlSafe, MySql, MySqlConnection, QueryBuilder, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

use crate::{
    dbutils::{backend_error, constraint, json_from_db},
    pagination::{PaginateToken, V1PaginateToken},
};

const DEFINITION_COLUMNS: &str =
    "tag_definition_id, project_id, name, description, scope, value_kind, created_at, updated_at";

fn integrity(message: String) -> CatalogBackendError {
    CatalogBackendError::new_unexpected(DatabaseIntegrityError::new(message))
}

fn value_kind_to_db(kind: TagValueKind) -> &'static str {
    match kind {
        TagValueKind::Marker => "marker",
        TagValueKind::FreeText => "free_text",
        TagValueKind::Enumerated => "enumerated",
    }
}

fn value_kind_from_db(value: &str) -> Result<TagValueKind, CatalogBackendError> {
    match value {
        "marker" => Ok(TagValueKind::Marker),
        "free_text" => Ok(TagValueKind::FreeText),
        "enumerated" => Ok(TagValueKind::Enumerated),
        _ => Err(integrity(format!("Unknown tag value kind '{value}'"))),
    }
}

fn source_to_db(source: TagSource) -> &'static str {
    match source {
        TagSource::Manual => "manual",
    }
}

fn source_from_db(value: &str) -> Result<TagSource, CatalogBackendError> {
    match value {
        "manual" => Ok(TagSource::Manual),
        _ => Err(integrity(format!("Unknown tag source '{value}'"))),
    }
}

fn uuid_of(row: &MySqlRow, column: &str) -> Uuid {
    row.get::<Hyphenated, _>(column).into_uuid()
}

fn optional_uuid_of(row: &MySqlRow, column: &str) -> Option<Uuid> {
    row.get::<Option<Hyphenated>, _>(column)
        .map(Hyphenated::into_uuid)
}

fn utc(row: &MySqlRow, column: &str) -> chrono::DateTime<chrono::Utc> {
    row.get::<chrono::NaiveDateTime, _>(column).and_utc()
}

fn optional_utc(row: &MySqlRow, column: &str) -> Option<chrono::DateTime<chrono::Utc>> {
    row.get::<Option<chrono::NaiveDateTime>, _>(column)
        .map(|t| t.and_utc())
}

fn definition_from_row(row: &MySqlRow) -> Result<TagDefinition, CatalogBackendError> {
    let scope: Vec<String> =
        json_from_db(row.get("scope")).map_err(CatalogBackendError::new_unexpected)?;
    let scope = scope
        .iter()
        .map(|s| TagScope::parse(s).ok_or_else(|| integrity(format!("Unknown tag scope '{s}'"))))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(TagDefinition {
        tag_definition_id: TagDefinitionId::new(uuid_of(row, "tag_definition_id")),
        project_id: ProjectId::from_db_unchecked(row.get("project_id")),
        name: row.get("name"),
        description: row.get("description"),
        scope,
        value_kind: value_kind_from_db(row.get("value_kind"))?,
        created_at: utc(row, "created_at"),
        updated_at: optional_utc(row, "updated_at"),
    })
}

fn scope_json(scope: &[TagScope]) -> String {
    let scope: Vec<&str> = scope.iter().map(|s| s.as_str()).collect();
    serde_json::to_string(&scope).unwrap_or_default()
}

async fn insert_allowed_values(
    tag_definition_id: TagDefinitionId,
    values: &[&str],
    conn: &mut MySqlConnection,
) -> Result<(), CatalogBackendError> {
    if values.is_empty() {
        return Ok(());
    }
    let mut query =
        QueryBuilder::<MySql>::new("INSERT INTO tag_allowed_value (tag_definition_id, value) ");
    query.push_values(values, |mut row, value| {
        row.push_bind(*tag_definition_id).push_bind(*value);
    });
    // Add-only: a value already present stays.
    query.push(" ON DUPLICATE KEY UPDATE value = value");
    query.build().execute(conn).await.map_err(backend_error)?;
    Ok(())
}

async fn read_definition(
    project_id: &ProjectId,
    tag_definition_id: TagDefinitionId,
    conn: &mut MySqlConnection,
) -> Result<Option<TagDefinition>, CatalogBackendError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {DEFINITION_COLUMNS} FROM tag_definition
         WHERE project_id = ? AND tag_definition_id = ?"
    )))
    .bind(&**project_id)
    .bind(*tag_definition_id)
    .fetch_optional(conn)
    .await
    .map_err(backend_error)?;
    row.as_ref().map(definition_from_row).transpose()
}

/// Inserts a tag definition and, for an enumerated one, its allowed values. Value validation is
/// the caller's.
pub(crate) async fn create_tag_definition(
    project_id: &ProjectId,
    request: CatalogCreateTagDefinitionRequest<'_>,
    conn: &mut MySqlConnection,
) -> Result<TagDefinition, CreateTagDefinitionError> {
    let CatalogCreateTagDefinitionRequest {
        tag_definition_id,
        name,
        description,
        scope,
        value_spec,
    } = request;
    sqlx::query(
        "INSERT INTO tag_definition
             (tag_definition_id, project_id, name, description, scope, value_kind)
         VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(*tag_definition_id)
    .bind(&**project_id)
    .bind(name)
    .bind(description)
    .bind(scope_json(scope))
    .bind(value_kind_to_db(value_spec.kind()))
    .execute(&mut *conn)
    .await
    .map_err(|e| -> CreateTagDefinitionError {
        match e.as_database_error() {
            Some(db)
                if db.is_unique_violation()
                    && constraint(&e) == Some("tag_definition_name_idx") =>
            {
                TagNameAlreadyExists::new().into()
            }
            Some(db) if db.is_foreign_key_violation() => {
                ProjectIdNotFoundError::new(project_id.clone()).into()
            }
            _ => backend_error(e).into(),
        }
    })?;
    insert_allowed_values(tag_definition_id, value_spec.allowed_values(), conn).await?;
    Ok(read_definition(project_id, tag_definition_id, conn)
        .await?
        .ok_or_else(|| integrity("Created tag definition not found".to_string()))?)
}

/// A tag definition of the project, or `None`, also for one of another project.
pub(crate) async fn get_tag_definition(
    project_id: &ProjectId,
    tag_definition_id: TagDefinitionId,
    conn: &mut MySqlConnection,
) -> Result<Option<TagDefinition>, CatalogBackendError> {
    read_definition(project_id, tag_definition_id, conn).await
}

/// A tag definition of the project by name, ignoring case.
pub(crate) async fn get_tag_definition_by_name(
    project_id: &ProjectId,
    name: &str,
    conn: &mut MySqlConnection,
) -> Result<Option<TagDefinition>, CatalogBackendError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {DEFINITION_COLUMNS} FROM tag_definition
         WHERE project_id = ? AND name_lower = LOWER(?)"
    )))
    .bind(&**project_id)
    .bind(name)
    .fetch_optional(conn)
    .await
    .map_err(backend_error)?;
    row.as_ref().map(definition_from_row).transpose()
}

/// A project's tag definitions, keyset-paginated by `(created_at, tag_definition_id)`.
pub(crate) async fn list_tag_definitions(
    project_id: &ProjectId,
    PaginationQuery {
        page_size,
        page_token,
    }: PaginationQuery,
    conn: &mut MySqlConnection,
) -> Result<ListTagDefinitionsResponse, ListTagDefinitionsError> {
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
    let token_ts = token_ts.map(|ts| ts.naive_utc());
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {DEFINITION_COLUMNS} FROM tag_definition
         WHERE project_id = ?
         AND (? IS NULL OR created_at > ? OR (created_at = ? AND tag_definition_id > ?))
         ORDER BY created_at, tag_definition_id
         LIMIT ?"
    )))
    .bind(&**project_id)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_id.copied())
    .bind(page_size)
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    let tag_definitions = rows
        .iter()
        .map(definition_from_row)
        .collect::<Result<Vec<_>, _>>()?;
    let next_page_token = tag_definitions.last().map(|d| {
        PaginateToken::V1(V1PaginateToken::<Uuid> {
            created_at: d.created_at,
            id: *d.tag_definition_id,
        })
        .to_string()
    });
    Ok(ListTagDefinitionsResponse {
        tag_definitions,
        next_page_token,
    })
}

/// The permitted values of an enumerated definition, sorted.
pub(crate) async fn get_tag_allowed_values(
    tag_definition_id: TagDefinitionId,
    conn: &mut MySqlConnection,
) -> Result<Vec<String>, CatalogBackendError> {
    sqlx::query_scalar(
        "SELECT value FROM tag_allowed_value WHERE tag_definition_id = ? ORDER BY value",
    )
    .bind(*tag_definition_id)
    .fetch_all(conn)
    .await
    .map_err(backend_error)
}

/// Replaces a definition's name, description and scope and adds allowed values. Widen-only scope
/// and the immutable kind are the caller's to enforce.
pub(crate) async fn update_tag_definition(
    project_id: &ProjectId,
    tag_definition_id: TagDefinitionId,
    request: UpdateTagDefinitionRequest<'_>,
    conn: &mut MySqlConnection,
) -> Result<(TagDefinition, Vec<String>), UpdateTagDefinitionError> {
    let UpdateTagDefinitionRequest {
        name,
        description,
        scope,
        add_allowed_values,
    } = request;
    sqlx::query(
        "UPDATE tag_definition SET name = ?, description = ?, scope = ?
         WHERE project_id = ? AND tag_definition_id = ?",
    )
    .bind(name)
    .bind(description)
    .bind(scope_json(scope))
    .bind(&**project_id)
    .bind(*tag_definition_id)
    .execute(&mut *conn)
    .await
    .map_err(|e| -> UpdateTagDefinitionError {
        match e.as_database_error() {
            Some(db)
                if db.is_unique_violation()
                    && constraint(&e) == Some("tag_definition_name_idx") =>
            {
                TagNameAlreadyExists::new().into()
            }
            _ => backend_error(e).into(),
        }
    })?;
    let definition = read_definition(project_id, tag_definition_id, conn)
        .await?
        .ok_or_else(|| TagDefinitionIdNotFound::new(tag_definition_id))?;
    insert_allowed_values(tag_definition_id, add_allowed_values, conn).await?;
    // Read back in the same transaction: the caller echoes them.
    let allowed_values = get_tag_allowed_values(tag_definition_id, conn).await?;
    Ok((definition, allowed_values))
}

/// Deletes a definition with its allowed values. Fails with [`TagDefinitionInUse`] while a tag
/// references it.
pub(crate) async fn delete_tag_definition(
    project_id: &ProjectId,
    tag_definition_id: TagDefinitionId,
    conn: &mut MySqlConnection,
) -> Result<(), DeleteTagDefinitionError> {
    let result =
        sqlx::query("DELETE FROM tag_definition WHERE project_id = ? AND tag_definition_id = ?")
            .bind(&**project_id)
            .bind(*tag_definition_id)
            .execute(conn)
            .await
            .map_err(|e| -> DeleteTagDefinitionError {
                match e.as_database_error() {
                    Some(db)
                        if db.is_foreign_key_violation()
                            && constraint(&e) == Some("tag_definition_id_fkey") =>
                    {
                        TagDefinitionInUse::new().into()
                    }
                    _ => backend_error(e).into(),
                }
            })?;
    if result.rows_affected() == 0 {
        return Err(TagDefinitionIdNotFound::new(tag_definition_id).into());
    }
    Ok(())
}

/// A target's `tag` columns: warehouse, namespace, tabular and field id.
type TargetKey = (Uuid, Option<Uuid>, Option<Uuid>, Option<i32>);

/// The `tag` columns of a target. One-way: a row stores a bare `tabular_id`, without its kind.
struct TargetColumns {
    warehouse_id: Uuid,
    namespace_id: Option<Uuid>,
    tabular_id: Option<Uuid>,
    field_id: Option<i32>,
}

impl TargetColumns {
    fn from_target(target: TagTarget) -> Self {
        let warehouse_id = *target.warehouse_id();
        let (namespace_id, tabular_id, field_id) = match target {
            TagTarget::Warehouse(_) => (None, None, None),
            TagTarget::Namespace { namespace_id, .. } => (Some(*namespace_id), None, None),
            TagTarget::Tabular { tabular_id, .. } => (None, Some(*tabular_id.as_ref()), None),
            TagTarget::Column {
                tabular_id,
                field_id,
                ..
            } => (None, Some(*tabular_id.as_ref()), Some(field_id)),
        };
        Self {
            warehouse_id,
            namespace_id,
            tabular_id,
            field_id,
        }
    }
}

/// The tag on exactly the target, found by the unique key and locked on its primary key: a
/// lock through the unique index would take the index entry before the row, while a delete by id
/// takes the row before the entry, and the two would wait for each other.
async fn lock_tag_on_target(
    cols: &TargetColumns,
    tag_definition_id: TagDefinitionId,
    source: TagSource,
    conn: &mut MySqlConnection,
) -> Result<Option<MySqlRow>, sqlx::Error> {
    const TARGET: &str = "warehouse_id = ? AND namespace_id <=> ? AND tabular_id <=> ? \
         AND field_id <=> ? AND tag_definition_id = ? AND source = ?";
    let id: Option<Hyphenated> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT tag_id FROM tag WHERE {TARGET}"
    )))
    .bind(cols.warehouse_id)
    .bind(cols.namespace_id)
    .bind(cols.tabular_id)
    .bind(cols.field_id)
    .bind(*tag_definition_id)
    .bind(source_to_db(source))
    .fetch_optional(&mut *conn)
    .await?;
    let Some(id) = id else {
        return Ok(None);
    };
    // Gone or changed since the read: there is no attachment on the target.
    sqlx::query(AssertSqlSafe(format!(
        "SELECT tag_id, value, created_at, updated_at FROM tag
         WHERE tag_id = ? AND {TARGET} FOR UPDATE"
    )))
    .bind(id.into_uuid())
    .bind(cols.warehouse_id)
    .bind(cols.namespace_id)
    .bind(cols.tabular_id)
    .bind(cols.field_id)
    .bind(*tag_definition_id)
    .bind(source_to_db(source))
    .fetch_optional(conn)
    .await
}

fn tag_from_row(
    row: &MySqlRow,
    tag_definition_id: TagDefinitionId,
    target: TagTarget,
    source: TagSource,
) -> Tag {
    Tag {
        tag_id: TagId::new(uuid_of(row, "tag_id")),
        tag_definition_id,
        target,
        value: row.get("value"),
        source,
        created_at: utc(row, "created_at"),
        updated_at: optional_utc(row, "updated_at"),
    }
}

/// Attaches a definition to a target, once per (target, definition, source). Returns the
/// attachment and whether it changed: re-applying the same value writes nothing.
pub(crate) async fn apply_tag(
    tag_id: TagId,
    tag_definition_id: TagDefinitionId,
    target: TagTarget,
    value: Option<&str>,
    source: TagSource,
    conn: &mut MySqlConnection,
) -> Result<(Tag, bool), ApplyTagError> {
    let cols = TargetColumns::from_target(target);
    // Twice at most: an attachment inserted concurrently after the first read is read again.
    for _ in 0..2 {
        let existing = lock_tag_on_target(&cols, tag_definition_id, source, conn)
            .await
            .map_err(backend_error)?;
        if let Some(existing) = existing {
            if existing.get::<Option<String>, _>("value").as_deref() == value {
                return Ok((
                    tag_from_row(&existing, tag_definition_id, target, source),
                    false,
                ));
            }
            let existing_id = uuid_of(&existing, "tag_id");
            sqlx::query("UPDATE tag SET value = ? WHERE tag_id = ?")
                .bind(value)
                .bind(existing_id)
                .execute(&mut *conn)
                .await
                .map_err(backend_error)?;
        } else {
            let inserted = sqlx::query(
                "INSERT INTO tag (tag_id, tag_definition_id, warehouse_id, namespace_id,
                     tabular_id, field_id, value, source)
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            )
            .bind(*tag_id)
            .bind(*tag_definition_id)
            .bind(cols.warehouse_id)
            .bind(cols.namespace_id)
            .bind(cols.tabular_id)
            .bind(cols.field_id)
            .bind(value)
            .bind(source_to_db(source))
            .execute(&mut *conn)
            .await;
            match inserted {
                Ok(_) => {}
                Err(e) if constraint(&e) == Some("tag_unique_target_definition_source") => {
                    continue;
                }
                Err(e) => {
                    return Err(match (e.as_database_error(), constraint(&e)) {
                        (Some(db), Some("tag_definition_id_fkey"))
                            if db.is_foreign_key_violation() =>
                        {
                            TagDefinitionIdNotFound::new(tag_definition_id).into()
                        }
                        (
                            Some(db),
                            Some(
                                "tag_warehouse_id_fkey"
                                | "tag_namespace_fkey"
                                | "tag_tabular_fkey"
                                | "tag_field_fkey",
                            ),
                        ) if db.is_foreign_key_violation() => TagTargetNotFound::new().into(),
                        _ => backend_error(e).into(),
                    });
                }
            }
        }
        let row = lock_tag_on_target(&cols, tag_definition_id, source, conn)
            .await
            .map_err(backend_error)?
            .ok_or_else(|| integrity("Applied tag not found".to_string()))?;
        return Ok((tag_from_row(&row, tag_definition_id, target, source), true));
    }
    Err(integrity("Tag was attached and removed concurrently twice".to_string()).into())
}

/// Removes a tag attachment by its id.
pub(crate) async fn remove_tag(
    tag_id: TagId,
    conn: &mut MySqlConnection,
) -> Result<(), RemoveTagError> {
    let result = sqlx::query("DELETE FROM tag WHERE tag_id = ?")
        .bind(*tag_id)
        .execute(conn)
        .await
        .map_err(backend_error)?;
    if result.rows_affected() == 0 {
        return Err(TagNotFound::new(tag_id).into());
    }
    Ok(())
}

/// Removes the (target, definition, source) attachment and returns it, or `None` if it was not
/// attached. A concurrent remover that loses sees no row.
pub(crate) async fn remove_tag_for_target(
    target: TagTarget,
    tag_definition_id: TagDefinitionId,
    source: TagSource,
    conn: &mut MySqlConnection,
) -> Result<Option<Tag>, RemoveTagError> {
    let cols = TargetColumns::from_target(target);
    let Some(row) = lock_tag_on_target(&cols, tag_definition_id, source, conn)
        .await
        .map_err(backend_error)?
    else {
        return Ok(None);
    };
    let tag = tag_from_row(&row, tag_definition_id, target, source);
    sqlx::query("DELETE FROM tag WHERE tag_id = ?")
        .bind(*tag.tag_id)
        .execute(conn)
        .await
        .map_err(backend_error)?;
    Ok(Some(tag))
}

const TAG_WITH_NAME_COLUMNS: &str = "t.tag_id, t.tag_definition_id, t.warehouse_id, t.namespace_id,
    t.tabular_id, t.field_id, t.value, t.source, t.created_at, t.updated_at, td.name";

fn tag_with_name(row: &MySqlRow, target: TagTarget) -> Result<TagWithName, CatalogBackendError> {
    Ok(TagWithName {
        tag: Tag {
            tag_id: TagId::new(uuid_of(row, "tag_id")),
            tag_definition_id: TagDefinitionId::new(uuid_of(row, "tag_definition_id")),
            target,
            value: row.get("value"),
            source: source_from_db(row.get("source"))?,
            created_at: utc(row, "created_at"),
            updated_at: optional_utc(row, "updated_at"),
        },
        definition_name: row.get("name"),
    })
}

/// Pushes the condition matching tags on exactly `target`.
fn push_target_condition(query: &mut QueryBuilder<MySql>, target: TagTarget) {
    let cols = TargetColumns::from_target(target);
    query
        .push("(t.warehouse_id = ")
        .push_bind(cols.warehouse_id);
    match cols.namespace_id {
        Some(id) => query.push(" AND t.namespace_id = ").push_bind(id),
        None => query.push(" AND t.namespace_id IS NULL"),
    };
    match cols.tabular_id {
        Some(id) => query.push(" AND t.tabular_id = ").push_bind(id),
        None => query.push(" AND t.tabular_id IS NULL"),
    };
    match cols.field_id {
        Some(id) => query.push(" AND t.field_id = ").push_bind(id),
        None => query.push(" AND t.field_id IS NULL"),
    };
    query.push(")");
}

/// The tags attached to exactly `target`, with each definition's name, oldest first.
pub(crate) async fn list_tags_for_target(
    target: TagTarget,
    conn: &mut MySqlConnection,
) -> Result<Vec<TagWithName>, CatalogBackendError> {
    let mut query = QueryBuilder::<MySql>::new(format!(
        "SELECT {TAG_WITH_NAME_COLUMNS} FROM tag t
         INNER JOIN tag_definition td ON td.tag_definition_id = t.tag_definition_id WHERE "
    ));
    push_target_condition(&mut query, target);
    query.push(" ORDER BY t.created_at, t.tag_id");
    let rows = query.build().fetch_all(conn).await.map_err(backend_error)?;
    rows.iter().map(|row| tag_with_name(row, target)).collect()
}

/// The direct tags on every target in `targets`, echoing the caller's `TagTarget`. Unordered.
/// Tags on soft-deleted tabulars are included. Two entries naming one tabular under different
/// kinds collide, and the later one takes every row.
pub(crate) async fn list_tags_on_targets(
    targets: &[TagTarget],
    conn: &mut MySqlConnection,
) -> Result<Vec<TagWithName>, CatalogBackendError> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    // Keyed by the full tuple: a tabular id can exist in two warehouses.
    let mut by_columns: HashMap<TargetKey, TagTarget> = HashMap::new();
    let mut query = QueryBuilder::<MySql>::new(format!(
        "SELECT {TAG_WITH_NAME_COLUMNS} FROM tag t
         INNER JOIN tag_definition td ON td.tag_definition_id = t.tag_definition_id WHERE FALSE"
    ));
    for target in targets {
        let cols = TargetColumns::from_target(*target);
        by_columns.insert(
            (
                cols.warehouse_id,
                cols.namespace_id,
                cols.tabular_id,
                cols.field_id,
            ),
            *target,
        );
        query.push(" OR ");
        push_target_condition(&mut query, *target);
    }
    let rows = query.build().fetch_all(conn).await.map_err(backend_error)?;
    rows.iter()
        .filter_map(|row| {
            let key = (
                uuid_of(row, "warehouse_id"),
                optional_uuid_of(row, "namespace_id"),
                optional_uuid_of(row, "tabular_id"),
                row.get::<Option<i32>, _>("field_id"),
            );
            by_columns
                .get(&key)
                .map(|target| tag_with_name(row, *target))
        })
        .collect()
}

/// The tags on any column of the tabular, ordered by field id.
pub(crate) async fn list_column_tags_for_tabular(
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    conn: &mut MySqlConnection,
) -> Result<Vec<TagWithName>, CatalogBackendError> {
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {TAG_WITH_NAME_COLUMNS} FROM tag t
         INNER JOIN tag_definition td ON td.tag_definition_id = t.tag_definition_id
         WHERE t.warehouse_id = ? AND t.namespace_id IS NULL AND t.tabular_id = ?
         AND t.field_id IS NOT NULL
         ORDER BY t.field_id, t.created_at, t.tag_id"
    )))
    .bind(*warehouse_id)
    .bind(*tabular_id.as_ref())
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    rows.iter()
        .map(|row| {
            tag_with_name(
                row,
                TagTarget::Column {
                    warehouse_id,
                    tabular_id,
                    field_id: row.get("field_id"),
                },
            )
        })
        .collect()
}

/// The target of a `tag` row, with the tabular kind from the joined `tabular` row.
fn reconstruct_target(row: &MySqlRow) -> Result<TagTarget, CatalogBackendError> {
    let warehouse_id = WarehouseId::new(uuid_of(row, "warehouse_id"));
    if let Some(namespace_id) = optional_uuid_of(row, "namespace_id") {
        return Ok(TagTarget::Namespace {
            warehouse_id,
            namespace_id: NamespaceId::new(namespace_id),
        });
    }
    let Some(tabular_id) = optional_uuid_of(row, "tabular_id") else {
        return Ok(TagTarget::Warehouse(warehouse_id));
    };
    let tabular_id = match row.get::<Option<String>, _>("tabular_type").as_deref() {
        Some("table") => TabularId::Table(TableId::new(tabular_id)),
        Some("view") => TabularId::View(ViewId::new(tabular_id)),
        Some("generic-table") => TabularId::GenericTable(GenericTableId::new(tabular_id)),
        other => {
            return Err(integrity(format!(
                "Unknown tabular type for tag target: {other:?}"
            )));
        }
    };
    Ok(match row.get::<Option<i32>, _>("field_id") {
        Some(field_id) => TagTarget::Column {
            warehouse_id,
            tabular_id,
            field_id,
        },
        None => TagTarget::Tabular {
            warehouse_id,
            tabular_id,
        },
    })
}

/// The targets a definition is attached to directly, keyset-paginated by `(created_at, tag_id)`.
/// Tags on soft-deleted tabulars are left out.
pub(crate) async fn list_tag_attachments(
    tag_definition_id: TagDefinitionId,
    filter: &TagAttachmentFilter,
    PaginationQuery {
        page_size,
        page_token,
    }: PaginationQuery,
    conn: &mut MySqlConnection,
) -> Result<ListTagAttachmentsResponse, ListTagAttachmentsError> {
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
    let token_ts = token_ts.map(|ts| ts.naive_utc());
    let target_type = filter.target_type.map(TagScope::as_str);
    let rows = sqlx::query(
        "SELECT t.tag_id, t.warehouse_id, t.namespace_id, t.tabular_id, t.field_id, t.value,
             t.source, t.created_at, t.updated_at, tab.typ AS tabular_type
         FROM tag t
         LEFT JOIN tabular tab ON tab.warehouse_id = t.warehouse_id AND tab.tabular_id = t.tabular_id
         WHERE t.tag_definition_id = ?
         AND (tab.tabular_id IS NULL OR tab.deleted_at IS NULL)
         AND (? IS NULL OR t.value = ?)
         AND (? IS NULL OR t.warehouse_id = ?)
         AND (? IS NULL OR t.created_at >= ?)
         AND (? IS NULL OR t.created_at <= ?)
         AND (? IS NULL OR ? = CASE
             WHEN t.field_id IS NOT NULL THEN 'column'
             WHEN t.tabular_id IS NOT NULL THEN tab.typ
             WHEN t.namespace_id IS NOT NULL THEN 'namespace'
             ELSE 'warehouse' END)
         AND (? IS NULL OR t.created_at > ? OR (t.created_at = ? AND t.tag_id > ?))
         ORDER BY t.created_at, t.tag_id
         LIMIT ?",
    )
    .bind(*tag_definition_id)
    .bind(filter.value.as_deref())
    .bind(filter.value.as_deref())
    .bind(filter.warehouse_id.map(|w| *w))
    .bind(filter.warehouse_id.map(|w| *w))
    .bind(filter.created_after.map(|t| t.naive_utc()))
    .bind(filter.created_after.map(|t| t.naive_utc()))
    .bind(filter.created_before.map(|t| t.naive_utc()))
    .bind(filter.created_before.map(|t| t.naive_utc()))
    .bind(target_type)
    .bind(target_type)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_ts)
    .bind(token_id.copied())
    .bind(page_size)
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    let tags = rows
        .iter()
        .map(|row| {
            Ok(Tag {
                tag_id: TagId::new(uuid_of(row, "tag_id")),
                tag_definition_id,
                target: reconstruct_target(row)?,
                value: row.get("value"),
                source: source_from_db(row.get("source"))?,
                created_at: utc(row, "created_at"),
                updated_at: optional_utc(row, "updated_at"),
            })
        })
        .collect::<Result<Vec<_>, CatalogBackendError>>()?;
    let next_page_token = tags.last().map(|t| {
        PaginateToken::V1(V1PaginateToken::<Uuid> {
            created_at: t.created_at,
            id: *t.tag_id,
        })
        .to_string()
    });
    Ok(ListTagAttachmentsResponse {
        tags,
        next_page_token,
    })
}

/// Candidate effective tags of `target`: its direct tags plus those on its parent namespaces and
/// its warehouse, each with its containment distance and origin. Column tags never reach a
/// tabular's set. The caller applies visibility and most-specific-wins.
pub(crate) async fn list_effective_tag_candidates(
    target: TagTarget,
    conn: &mut MySqlConnection,
) -> Result<Vec<EffectiveTagCandidate>, CatalogBackendError> {
    let warehouse_id = target.warehouse_id();
    let candidate = |row: &MySqlRow,
                     distance: i32,
                     origin: EffectiveTagSource|
     -> Result<EffectiveTagCandidate, CatalogBackendError> {
        Ok(EffectiveTagCandidate {
            tag_id: TagId::new(uuid_of(row, "tag_id")),
            tag_definition_id: TagDefinitionId::new(uuid_of(row, "tag_definition_id")),
            name: row.get("name"),
            value: row.get("value"),
            source: source_from_db(row.get("source"))?,
            created_at: utc(row, "created_at"),
            updated_at: optional_utc(row, "updated_at"),
            distance,
            origin,
        })
    };

    if matches!(target, TagTarget::Warehouse(_) | TagTarget::Column { .. }) {
        let mut query = QueryBuilder::<MySql>::new(format!(
            "SELECT {TAG_WITH_NAME_COLUMNS} FROM tag t
             INNER JOIN tag_definition td ON td.tag_definition_id = t.tag_definition_id
             WHERE "
        ));
        push_target_condition(&mut query, target);
        return query
            .build()
            .fetch_all(&mut *conn)
            .await
            .map_err(backend_error)?
            .iter()
            .map(|row| candidate(row, 0, EffectiveTagSource::Direct))
            .collect();
    }

    // One statement reads the anchor namespace (the target namespace, or the tabular's), the
    // namespaces above it and their tags: a move that commits meanwhile cannot pair the tags of
    // one containment with the ancestors of another.
    let mut query = QueryBuilder::<MySql>::new(format!(
        "SELECT {TAG_WITH_NAME_COLUMNS}, JSON_LENGTH(n.namespace_name) AS namespace_depth,
             JSON_LENGTH(a.namespace_name) AS anchor_depth
         FROM tag t
         INNER JOIN tag_definition td ON td.tag_definition_id = t.tag_definition_id
         LEFT JOIN namespace n
             ON n.warehouse_id = t.warehouse_id AND n.namespace_id = t.namespace_id
         INNER JOIN namespace a ON a.warehouse_id = t.warehouse_id AND a.namespace_id = "
    ));
    match target {
        TagTarget::Warehouse(_) | TagTarget::Column { .. } => {
            unreachable!("handled above: a warehouse or column has no ancestors")
        }
        TagTarget::Namespace { namespace_id, .. } => {
            query.push_bind(*namespace_id);
        }
        TagTarget::Tabular { tabular_id, .. } => {
            query
                .push(
                    "(SELECT tb.namespace_id FROM tabular tb
                      WHERE tb.warehouse_id = t.warehouse_id AND tb.tabular_id = ",
                )
                .push_bind(*tabular_id.as_ref())
                .push(")");
        }
    }
    query
        .push(" WHERE t.warehouse_id = ")
        .push_bind(*warehouse_id)
        .push(" AND t.field_id IS NULL AND (");
    if let TagTarget::Tabular { tabular_id, .. } = target {
        query
            .push("t.tabular_id = ")
            .push_bind(*tabular_id.as_ref())
            .push(" OR ");
    }
    // A namespace tag counts when its namespace is the anchor or above it: the path of the anchor
    // starts with the path of the namespace.
    let below_n = crate::namespace::below_path_pattern("n.namespace_path");
    query.push(format!(
        "(t.tabular_id IS NULL AND (t.namespace_id IS NULL
             OR t.namespace_id = a.namespace_id OR a.namespace_path LIKE {below_n})))"
    ));
    let rows = query
        .build()
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?;

    // Own tags at 0; a namespace at depth d at D - d (+1 under a tabular); the warehouse at D
    // (+1 under a tabular).
    let below_tabular = i64::from(matches!(target, TagTarget::Tabular { .. }));
    let distance = |d: i64| i32::try_from(d).unwrap_or(i32::MAX);
    rows.iter()
        .map(|row| {
            let namespace_id = optional_uuid_of(row, "namespace_id");
            let direct = match target {
                TagTarget::Namespace {
                    namespace_id: own, ..
                } => namespace_id == Some(*own),
                _ => optional_uuid_of(row, "tabular_id").is_some(),
            };
            if direct {
                return candidate(row, 0, EffectiveTagSource::Direct);
            }
            let anchor_depth: i64 = row.get("anchor_depth");
            match namespace_id {
                Some(namespace_id) => {
                    let depth: i64 = row.get("namespace_depth");
                    candidate(
                        row,
                        distance(anchor_depth - depth + below_tabular),
                        EffectiveTagSource::Namespace {
                            warehouse_id,
                            namespace_id: NamespaceId::new(namespace_id),
                        },
                    )
                }
                None => candidate(
                    row,
                    distance(anchor_depth + below_tabular),
                    EffectiveTagSource::Warehouse { warehouse_id },
                ),
            }
        })
        .collect()
}
