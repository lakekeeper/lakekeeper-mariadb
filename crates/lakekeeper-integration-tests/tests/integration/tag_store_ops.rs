//! Tag definitions and attachments through the catalog store, on every backend.

use iceberg::{
    NamespaceIdent,
    spec::{NestedField, PrimitiveType, Schema, Type},
};
use lakekeeper::{
    ProjectId,
    api::iceberg::{types::PageToken, v1::PaginationQuery},
    service::{
        ApplyTagError, CatalogCreateTagDefinitionRequest, CatalogStore, CatalogTagOps as _,
        CreateTagDefinitionError, DeleteTagDefinitionError, EffectiveTagSource, NamespaceId,
        RemoveTagError, TableId, TabularId, TagAttachmentFilter, TagDefinitionId, TagId, TagScope,
        TagSource, TagTarget, TagValueKind, TagValueSpec, UpdateTagDefinitionError,
        UpdateTagDefinitionRequest, ViewId, WarehouseId, WriteTransaction, resolve_effective_tags,
        resolve_effective_tags_from_chain,
    },
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, create_table_with_schema, initialize_namespace,
    initialize_table, initialize_warehouse, migrate, test_state,
};
use uuid::Uuid;

/// Values stored for an enumerated tag definition, in the order the database sorts them.
async fn stored_allowed_values(pool: &TestPool, tag_definition_id: Uuid) -> Vec<String> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let id = "$1";
    #[cfg(lakekeeper_test_mariadb)]
    let id = "?";
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT value FROM tag_allowed_value WHERE tag_definition_id = {id} ORDER BY value"
    )))
    .bind(tag_definition_id)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// The namespace the tabular sits in.
async fn namespace_of(pool: &TestPool, warehouse_id: Uuid, tabular_id: Uuid) -> NamespaceId {
    #[cfg(not(lakekeeper_test_mariadb))]
    let column = "namespace_id::text";
    #[cfg(lakekeeper_test_mariadb)]
    let column = "CAST(namespace_id AS CHAR)";
    let [warehouse, tabular, ..] = lakekeeper_integration_tests::BIND;
    let id: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {column} FROM tabular WHERE warehouse_id = {warehouse} AND tabular_id = {tabular}"
    )))
    .bind(warehouse_id)
    .bind(tabular_id)
    .fetch_one(pool)
    .await
    .unwrap();
    NamespaceId::new(Uuid::parse_str(&id).unwrap())
}

/// Marks the tabular as dropped, keeping its row.
async fn soft_delete(pool: &TestPool, warehouse_id: Uuid, tabular_id: Uuid) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let now = "now()";
    #[cfg(lakekeeper_test_mariadb)]
    let now = "UTC_TIMESTAMP(6)";
    let [warehouse, tabular, ..] = lakekeeper_integration_tests::BIND;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE tabular SET deleted_at = {now} WHERE warehouse_id = {warehouse} AND tabular_id = {tabular}"
    )))
    .bind(warehouse_id)
    .bind(tabular_id)
    .execute(pool)
    .await
    .unwrap();
}

fn two_col_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_identifier_field_ids(vec![1])
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

async fn create_project(state: &CatalogState, project_id: &ProjectId) {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(project_id, format!("Project {project_id}"), t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();
}

#[sqlx::test]
async fn test_create_tag_definition(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    // Missing project -> ProjectIdNotFoundError (FK violation).
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(TagDefinitionId::new_random())
            .name("pii.classification")
            .description(Some("PII classification"))
            .scope(&[TagScope::Column, TagScope::Table])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        CreateTagDefinitionError::ProjectIdNotFoundError(_)
    ));
    drop(txn);

    create_project(&state, &project_id).await;

    // Create a marker definition.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let def = Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(TagDefinitionId::new_random())
            .name("pii.classification")
            .description(Some("PII classification"))
            .scope(&[TagScope::Column, TagScope::Table])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    assert_eq!(def.name, "pii.classification");
    assert_eq!(def.description, Some("PII classification".to_string()));
    assert_eq!(&def.project_id, &project_id);
    assert_eq!(def.scope, vec![TagScope::Column, TagScope::Table]);
    assert_eq!(def.value_kind, TagValueKind::Marker);
    assert_eq!(def.updated_at, None);

    // Duplicate name (case-insensitive) -> TagNameAlreadyExists.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(TagDefinitionId::new_random())
            .name("PII.Classification")
            .scope(&[TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        CreateTagDefinitionError::TagNameAlreadyExists(_)
    ));
}

#[sqlx::test]
async fn test_create_enumerated_tag_definition(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;

    let tag_definition_id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let def = Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(tag_definition_id)
            .name("sensitivity")
            .scope(&[TagScope::Table, TagScope::Column])
            .value_spec(TagValueSpec::Enumerated {
                allowed_values: &["restricted", "public", "internal"],
            })
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    assert_eq!(def.value_kind, TagValueKind::Enumerated);

    // Allowed values are persisted in the child table, atomically with the definition.
    let stored: Vec<String> = stored_allowed_values(&pool, *tag_definition_id).await;
    assert_eq!(
        stored,
        vec![
            "internal".to_string(),
            "public".to_string(),
            "restricted".to_string()
        ]
    );
}

#[sqlx::test]
async fn test_get_tag_definition(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;

    // Absent id -> None.
    let absent =
        Backend::get_tag_definition(&project_id, TagDefinitionId::new_random(), state.clone())
            .await
            .unwrap();
    assert_eq!(absent, None);

    // Create, then fetch it back verbatim.
    let id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let created = Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(id)
            .name("pii.classification")
            .description(Some("PII classification"))
            .scope(&[TagScope::Column, TagScope::Table])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let got = Backend::get_tag_definition(&project_id, id, state.clone())
        .await
        .unwrap();
    assert_eq!(got, Some(created));

    // A definition is invisible from a different project (no cross-project reads).
    let other_project = ProjectId::new_random();
    create_project(&state, &other_project).await;
    let cross = Backend::get_tag_definition(&other_project, id, state.clone())
        .await
        .unwrap();
    assert_eq!(cross, None);
}

#[sqlx::test]
async fn test_get_tag_definition_by_name(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;

    let id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let created = Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(id)
            .name("PII.Email")
            .description(Some("Email addresses"))
            .scope(&[TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // Lookup is case-insensitive.
    let got = Backend::get_tag_definition_by_name(&project_id, "pii.email", state.clone())
        .await
        .unwrap();
    assert_eq!(got, Some(created));

    // Unknown name -> None.
    let absent = Backend::get_tag_definition_by_name(&project_id, "pii.phone", state.clone())
        .await
        .unwrap();
    assert_eq!(absent, None);

    // A definition is invisible from a different project (no cross-project reads).
    let other_project = ProjectId::new_random();
    create_project(&state, &other_project).await;
    let cross = Backend::get_tag_definition_by_name(&other_project, "PII.Email", state.clone())
        .await
        .unwrap();
    assert_eq!(cross, None);
}

#[sqlx::test]
async fn test_list_tag_definitions(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;

    // Empty project.
    let empty = Backend::list_tag_definitions(
        &project_id,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(empty.tag_definitions.is_empty());
    assert_eq!(empty.next_page_token, None);

    // Create three in order; uuid-v7 ids and created_at both ascend, so
    // (created_at, tag_definition_id) ordering == creation order.
    for name in ["a.one", "b.two", "c.three"] {
        let mut txn = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(TagDefinitionId::new_random())
                .name(name)
                .scope(&[TagScope::Table])
                .value_spec(TagValueSpec::Marker)
                .build(),
            txn.transaction(),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    let all = Backend::list_tag_definitions(
        &project_id,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    let got: Vec<&str> = all
        .tag_definitions
        .iter()
        .map(|d| d.name.as_str())
        .collect();
    assert_eq!(got, vec!["a.one", "b.two", "c.three"]);

    // Page size 2: first page + cursor, then the remaining one.
    let page1 = Backend::list_tag_definitions(
        &project_id,
        PaginationQuery {
            page_size: Some(2),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    let p1: Vec<&str> = page1
        .tag_definitions
        .iter()
        .map(|d| d.name.as_str())
        .collect();
    assert_eq!(p1, vec!["a.one", "b.two"]);
    assert!(page1.next_page_token.is_some());

    let page2 = Backend::list_tag_definitions(
        &project_id,
        PaginationQuery {
            page_size: Some(2),
            page_token: page1.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();
    let p2: Vec<&str> = page2
        .tag_definitions
        .iter()
        .map(|d| d.name.as_str())
        .collect();
    assert_eq!(p2, vec!["c.three"]);
}

#[sqlx::test]
async fn test_get_tag_allowed_values(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;

    let enumerated_id = TagDefinitionId::new_random();
    let marker_id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(enumerated_id)
            .name("sensitivity")
            .scope(&[TagScope::Table])
            .value_spec(TagValueSpec::Enumerated {
                allowed_values: &["restricted", "public", "internal"],
            })
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(marker_id)
            .name("pii")
            .scope(&[TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // Enumerated -> sorted values.
    let values = Backend::get_tag_allowed_values(enumerated_id, state.clone())
        .await
        .unwrap();
    assert_eq!(
        values,
        vec![
            "internal".to_string(),
            "public".to_string(),
            "restricted".to_string()
        ]
    );

    // Marker -> empty; unknown id -> empty.
    assert!(
        Backend::get_tag_allowed_values(marker_id, state.clone())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        Backend::get_tag_allowed_values(TagDefinitionId::new_random(), state.clone())
            .await
            .unwrap()
            .is_empty()
    );
}

#[sqlx::test]
async fn test_update_tag_definition(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;

    // Unknown id -> TagDefinitionIdNotFound.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::update_tag_definition(
        &project_id,
        TagDefinitionId::new_random(),
        UpdateTagDefinitionRequest::builder()
            .name("whatever")
            .scope(&[TagScope::Table])
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        UpdateTagDefinitionError::TagDefinitionIdNotFound(_)
    ));
    drop(txn);

    // Create an enumerated definition, then widen it: rename, set description,
    // broaden scope, add an allowed value.
    let id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(id)
            .name("sensitivity")
            .scope(&[TagScope::Table])
            .value_spec(TagValueSpec::Enumerated {
                allowed_values: &["public", "internal"],
            })
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let (updated, updated_allowed_values) = Backend::update_tag_definition(
        &project_id,
        id,
        UpdateTagDefinitionRequest::builder()
            .name("data.sensitivity")
            .description(Some("Sensitivity level"))
            .scope(&[TagScope::Table, TagScope::Column])
            .add_allowed_values(&["restricted"])
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    assert_eq!(updated.name, "data.sensitivity");
    assert_eq!(updated.description, Some("Sensitivity level".to_string()));
    assert_eq!(updated.scope, vec![TagScope::Table, TagScope::Column]);
    assert_eq!(updated.value_kind, TagValueKind::Enumerated);
    assert!(updated.updated_at.is_some());

    let expected_values = vec![
        "internal".to_string(),
        "public".to_string(),
        "restricted".to_string(),
    ];
    // The in-transaction read returns the merged values (no separate get needed)...
    assert_eq!(updated_allowed_values, expected_values);
    // ...and they match a subsequent independent read.
    let values = Backend::get_tag_allowed_values(id, state.clone())
        .await
        .unwrap();
    assert_eq!(values, expected_values);

    // Renaming onto another definition's name (case-insensitive) -> conflict.
    let other = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(other)
            .name("pii")
            .scope(&[TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::update_tag_definition(
        &project_id,
        other,
        UpdateTagDefinitionRequest::builder()
            .name("DATA.Sensitivity")
            .scope(&[TagScope::Column])
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        UpdateTagDefinitionError::TagNameAlreadyExists(_)
    ));
}

#[sqlx::test]
async fn test_list_column_tags_for_tabular(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    let def_id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def_id)
            .name("pii")
            .scope(&[TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let (table_id, _schema) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;
    let tabular_id = TabularId::Table(table_id);

    // Tag both columns (field-ids 1 and 2 in `two_col_schema`).
    for field_id in [1, 2] {
        let mut txn = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::apply_tag(
            TagId::new_random(),
            def_id,
            TagTarget::Column {
                warehouse_id,
                tabular_id,
                field_id,
            },
            None,
            TagSource::Manual,
            txn.transaction(),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    // A table-level tag on the same table must NOT show up (columns only).
    let table_def = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(table_def)
            .name("owner")
            .scope(&[TagScope::Table])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    Backend::apply_tag(
        TagId::new_random(),
        table_def,
        TagTarget::Tabular {
            warehouse_id,
            tabular_id,
        },
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let tags = Backend::list_column_tags_for_tabular(warehouse_id, tabular_id, state.clone())
        .await
        .unwrap();

    // Exactly the two column tags, ordered by field-id; the table tag is excluded.
    assert_eq!(
        tags.iter().map(|t| t.tag.target).collect::<Vec<_>>(),
        vec![
            TagTarget::Column {
                warehouse_id,
                tabular_id,
                field_id: 1,
            },
            TagTarget::Column {
                warehouse_id,
                tabular_id,
                field_id: 2,
            },
        ]
    );
    assert_eq!(
        tags.iter()
            .map(|t| t.definition_name.as_str())
            .collect::<Vec<_>>(),
        vec!["pii", "pii"]
    );
}

#[sqlx::test]
async fn test_apply_tag(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    // A definition applicable to warehouse / table / column.
    let def_id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def_id)
            .name("pii")
            .scope(&[TagScope::Warehouse, TagScope::Table, TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // Apply to the warehouse.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let (tag, _) = Backend::apply_tag(
        TagId::new_random(),
        def_id,
        TagTarget::Warehouse(warehouse_id),
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(tag.tag_definition_id, def_id);
    assert_eq!(tag.target, TagTarget::Warehouse(warehouse_id));
    assert_eq!(tag.value, None);
    assert_eq!(tag.source, TagSource::Manual);

    // Apply to a column — exercises tag_field_fkey against the tabular_field spine.
    let (table_id, _schema) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;
    let column = TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
        field_id: 1,
    };
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let (ctag, _) = Backend::apply_tag(
        TagId::new_random(),
        def_id,
        column,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(ctag.target, column);

    // A column that is not a live field -> TagTargetNotFound (tag_field_fkey).
    let ghost = TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
        field_id: 999,
    };
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::apply_tag(
        TagId::new_random(),
        def_id,
        ghost,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ApplyTagError::TagTargetNotFound(_)));
    drop(txn);

    // A missing definition -> TagDefinitionIdNotFound.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::apply_tag(
        TagId::new_random(),
        TagDefinitionId::new_random(),
        TagTarget::Warehouse(warehouse_id),
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, ApplyTagError::TagDefinitionIdNotFound(_)));
}

#[sqlx::test]
async fn test_list_and_remove_tags(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    let def_pii = TagDefinitionId::new_random();
    let def_tier = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def_pii)
            .name("pii")
            .scope(&[TagScope::Warehouse])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def_tier)
            .name("tier")
            .scope(&[TagScope::Warehouse])
            .value_spec(TagValueSpec::FreeText)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let wh = TagTarget::Warehouse(warehouse_id);

    // Nothing applied yet.
    assert!(
        Backend::list_tags_for_target(wh, state.clone())
            .await
            .unwrap()
            .is_empty()
    );

    // Apply pii, then tier (separate transactions -> strictly increasing created_at).
    let pii_tag_id = TagId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        pii_tag_id,
        def_pii,
        wh,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        TagId::new_random(),
        def_tier,
        wh,
        Some("gold"),
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let listed = Backend::list_tags_for_target(wh, state.clone())
        .await
        .unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].tag.tag_definition_id, def_pii);
    assert_eq!(listed[0].definition_name, "pii"); // joined, not looked up per-row
    assert_eq!(listed[0].tag.value, None);
    assert_eq!(listed[1].tag.tag_definition_id, def_tier);
    assert_eq!(listed[1].definition_name, "tier");
    assert_eq!(listed[1].tag.value, Some("gold".to_string()));

    // Re-applying pii with the SAME value is a no-op: the original row (tag_id) is
    // preserved, `changed` is false, and `updated_at` is not bumped.
    let before = Backend::list_tags_for_target(wh, state.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.tag)
        .find(|t| t.tag_id == pii_tag_id)
        .unwrap();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let (reapplied, changed) = Backend::apply_tag(
        TagId::new_random(),
        def_pii,
        wh,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(reapplied.tag_id, pii_tag_id);
    assert!(!changed, "same-value re-apply must be a no-op");
    assert_eq!(reapplied.updated_at, before.updated_at);
    assert_eq!(
        Backend::list_tags_for_target(wh, state.clone())
            .await
            .unwrap()
            .len(),
        2
    );

    // Re-applying tier with a DIFFERENT value updates in place: the attachment
    // row is kept (same tag_id), `changed` is true, and the new value is both
    // returned and persisted.
    let tier_before = Backend::list_tags_for_target(wh, state.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.tag)
        .find(|t| t.tag_definition_id == def_tier)
        .unwrap();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let (retagged, changed) = Backend::apply_tag(
        TagId::new_random(),
        def_tier,
        wh,
        Some("silver"),
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    assert!(changed, "changing the value must report changed");
    assert_eq!(
        retagged.tag_id, tier_before.tag_id,
        "a value change keeps the same attachment row"
    );
    assert_eq!(retagged.value, Some("silver".to_string()));
    let tier_after = Backend::list_tags_for_target(wh, state.clone())
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.tag)
        .find(|t| t.tag_definition_id == def_tier)
        .unwrap();
    assert_eq!(
        tier_after.value,
        Some("silver".to_string()),
        "the new value must be persisted, not just returned"
    );
    assert_eq!(tier_after.tag_id, tier_before.tag_id);

    // Remove pii; tier remains.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::remove_tag(pii_tag_id, txn.transaction())
        .await
        .unwrap();
    txn.commit().await.unwrap();
    let remaining = Backend::list_tags_for_target(wh, state.clone())
        .await
        .unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].tag.tag_definition_id, def_tier);

    // Removing an unknown tag by id -> TagNotFound.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::remove_tag(TagId::new_random(), txn.transaction())
        .await
        .unwrap_err();
    assert!(matches!(err, RemoveTagError::TagNotFound(_)));

    // remove_tag_for_target atomically deletes and returns the attachment (tier is
    // still attached); a second call is an idempotent no-op returning `None`.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed =
        Backend::remove_tag_for_target(wh, def_tier, TagSource::Manual, txn.transaction())
            .await
            .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(removed.map(|t| t.tag_definition_id), Some(def_tier));

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed_again =
        Backend::remove_tag_for_target(wh, def_tier, TagSource::Manual, txn.transaction())
            .await
            .unwrap();
    txn.commit().await.unwrap();
    assert!(removed_again.is_none());
    assert!(
        Backend::list_tags_for_target(wh, state.clone())
            .await
            .unwrap()
            .is_empty()
    );
}

#[sqlx::test]
async fn test_list_tag_attachments(pool: TestPool) {
    use lakekeeper::api::iceberg::types::PageToken;

    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    let def_id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def_id)
            .name("location")
            .scope(&[TagScope::Warehouse, TagScope::Table, TagScope::Column])
            .value_spec(TagValueSpec::FreeText)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let (table_id, _schema) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;
    let table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
    };
    let column_target = TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
        field_id: 1,
    };

    let no_filter = TagAttachmentFilter::builder().build();
    let eu_filter = TagAttachmentFilter::builder()
        .value(Some("eu".to_string()))
        .build();
    let apac_filter = TagAttachmentFilter::builder()
        .value(Some("apac".to_string()))
        .build();

    // Empty before anything is applied.
    let empty = Backend::list_tag_attachments(
        def_id,
        &no_filter,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(empty.tags.is_empty());
    assert_eq!(empty.next_page_token, None);

    // Apply to warehouse ("eu"), table ("eu"), column ("us") in order — separate
    // transactions give strictly increasing created_at, so listing order is fixed.
    for (target, value) in [
        (TagTarget::Warehouse(warehouse_id), "eu"),
        (table_target, "eu"),
        (column_target, "us"),
    ] {
        let mut txn = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::apply_tag(
            TagId::new_random(),
            def_id,
            target,
            Some(value),
            TagSource::Manual,
            txn.transaction(),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    // All three, with the target subtype reconstructed from the tabular join.
    let all = Backend::list_tag_attachments(
        def_id,
        &no_filter,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    let targets: Vec<TagTarget> = all.tags.iter().map(|t| t.target).collect();
    assert_eq!(
        targets,
        vec![
            TagTarget::Warehouse(warehouse_id),
            table_target,
            column_target
        ]
    );
    let values: Vec<Option<&str>> = all.tags.iter().map(|t| t.value.as_deref()).collect();
    assert_eq!(values, vec![Some("eu"), Some("eu"), Some("us")]);

    // Value filter: only the two "eu" attachments (warehouse + table).
    let eu = Backend::list_tag_attachments(
        def_id,
        &eu_filter,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    let eu_targets: Vec<TagTarget> = eu.tags.iter().map(|t| t.target).collect();
    assert_eq!(
        eu_targets,
        vec![TagTarget::Warehouse(warehouse_id), table_target]
    );

    // A value nothing carries -> empty.
    let none = Backend::list_tag_attachments(
        def_id,
        &apac_filter,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(none.tags.is_empty());

    // Keyset pagination: page of 2, then the remaining 1.
    let page1 = Backend::list_tag_attachments(
        def_id,
        &no_filter,
        PaginationQuery {
            page_size: Some(2),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page1.tags.len(), 2);
    assert!(page1.next_page_token.is_some());
    let page2 = Backend::list_tag_attachments(
        def_id,
        &no_filter,
        PaginationQuery {
            page_size: Some(2),
            page_token: page1.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page2.tags.len(), 1);
    assert_eq!(page2.tags[0].target, column_target);
    // Trailing token even on the non-full last page; following it terminates.
    let page3 = Backend::list_tag_attachments(
        def_id,
        &no_filter,
        PaginationQuery {
            page_size: Some(2),
            page_token: page2.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(page3.tags.is_empty());
    assert_eq!(page3.next_page_token, None);

    // Value filter AND keyset pagination together: the two "eu" attachments
    // (warehouse, then table) paged one at a time.
    let eu_page1 = Backend::list_tag_attachments(
        def_id,
        &eu_filter,
        PaginationQuery {
            page_size: Some(1),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(eu_page1.tags.len(), 1);
    assert_eq!(eu_page1.tags[0].target, TagTarget::Warehouse(warehouse_id));
    let eu_page2 = Backend::list_tag_attachments(
        def_id,
        &eu_filter,
        PaginationQuery {
            page_size: Some(1),
            page_token: eu_page1.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(eu_page2.tags.len(), 1);
    assert_eq!(eu_page2.tags[0].target, table_target);
    // Following the token past the last "eu" row yields an empty page (the "us"
    // attachment is correctly excluded by the value filter, not just paged past).
    let eu_page3 = Backend::list_tag_attachments(
        def_id,
        &eu_filter,
        PaginationQuery {
            page_size: Some(1),
            page_token: eu_page2.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(eu_page3.tags.is_empty());
    assert_eq!(eu_page3.next_page_token, None);

    // Target-type filter: each object type in isolation.
    let by_type = |ty: TagScope| TagAttachmentFilter::builder().target_type(Some(ty)).build();
    let full = || PaginationQuery {
        page_size: Some(10),
        page_token: PageToken::Empty,
    };
    let wh =
        Backend::list_tag_attachments(def_id, &by_type(TagScope::Warehouse), full(), state.clone())
            .await
            .unwrap();
    assert_eq!(
        wh.tags.iter().map(|t| t.target).collect::<Vec<_>>(),
        vec![TagTarget::Warehouse(warehouse_id)]
    );
    let tbl =
        Backend::list_tag_attachments(def_id, &by_type(TagScope::Table), full(), state.clone())
            .await
            .unwrap();
    assert_eq!(
        tbl.tags.iter().map(|t| t.target).collect::<Vec<_>>(),
        vec![table_target]
    );
    let col =
        Backend::list_tag_attachments(def_id, &by_type(TagScope::Column), full(), state.clone())
            .await
            .unwrap();
    assert_eq!(
        col.tags.iter().map(|t| t.target).collect::<Vec<_>>(),
        vec![column_target]
    );
    // A type nothing is attached under -> empty.
    let ns =
        Backend::list_tag_attachments(def_id, &by_type(TagScope::Namespace), full(), state.clone())
            .await
            .unwrap();
    assert!(ns.tags.is_empty());

    // Warehouse filter: all three live in this warehouse; a different one -> empty.
    let in_wh = Backend::list_tag_attachments(
        def_id,
        &TagAttachmentFilter::builder()
            .warehouse_id(Some(warehouse_id))
            .build(),
        full(),
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(in_wh.tags.len(), 3);
    let other_wh = Backend::list_tag_attachments(
        def_id,
        &TagAttachmentFilter::builder()
            .warehouse_id(Some(WarehouseId::new(Uuid::nil())))
            .build(),
        full(),
        state.clone(),
    )
    .await
    .unwrap();
    assert!(other_wh.tags.is_empty());

    // created_after / created_before: unbounded window returns all; impossible ones none.
    let epoch = chrono::DateTime::<chrono::Utc>::from_timestamp(0, 0).unwrap();
    let year_2100 = chrono::DateTime::<chrono::Utc>::from_timestamp(4_102_444_800, 0).unwrap();
    let since_epoch = Backend::list_tag_attachments(
        def_id,
        &TagAttachmentFilter::builder()
            .created_after(Some(epoch))
            .build(),
        full(),
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(since_epoch.tags.len(), 3);
    let after_2100 = Backend::list_tag_attachments(
        def_id,
        &TagAttachmentFilter::builder()
            .created_after(Some(year_2100))
            .build(),
        full(),
        state.clone(),
    )
    .await
    .unwrap();
    assert!(after_2100.tags.is_empty());
    let before_epoch = Backend::list_tag_attachments(
        def_id,
        &TagAttachmentFilter::builder()
            .created_before(Some(epoch))
            .build(),
        full(),
        state.clone(),
    )
    .await
    .unwrap();
    assert!(before_epoch.tags.is_empty());

    // Unknown definition -> empty, no token.
    let unknown = Backend::list_tag_attachments(
        TagDefinitionId::new_random(),
        &no_filter,
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(unknown.tags.is_empty());
    assert_eq!(unknown.next_page_token, None);
}

/// Each row lands on the target it belongs to, with the definition name joined, and a
/// tabular's column tags stay out of the tabular's own set.
#[sqlx::test]
async fn test_list_tags_on_targets(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, _schema) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;

    let namespace_id = namespace_of(&pool, *warehouse_id, *table_id).await;

    let def_pii = TagDefinitionId::new_random();
    let def_tier = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for (id, name, spec) in [
        (def_pii, "pii", TagValueSpec::Marker),
        (def_tier, "tier", TagValueSpec::FreeText),
    ] {
        Backend::create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(id)
                .name(name)
                .scope(&[
                    TagScope::Warehouse,
                    TagScope::Namespace,
                    TagScope::Table,
                    TagScope::Column,
                ])
                .value_spec(spec)
                .build(),
            txn.transaction(),
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    let wh_target = TagTarget::Warehouse(warehouse_id);
    let ns_target = TagTarget::Namespace {
        warehouse_id,
        namespace_id,
    };
    let table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
    };
    let column_target = TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
        field_id: 1,
    };

    // `pii` at every level, plus a valued `tier` on the table only.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for target in [wh_target, ns_target, table_target, column_target] {
        Backend::apply_tag(
            TagId::new_random(),
            def_pii,
            target,
            None,
            TagSource::Manual,
            txn.transaction(),
        )
        .await
        .unwrap();
    }
    Backend::apply_tag(
        TagId::new_random(),
        def_tier,
        table_target,
        Some("gold"),
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // No targets: answered without a query.
    assert!(
        Backend::list_tags_on_targets_impl(&[], state.clone())
            .await
            .unwrap()
            .is_empty()
    );

    // The chain an authorizer would ask for. The column tag is not in it: nobody
    // named that target.
    let rows =
        Backend::list_tags_on_targets_impl(&[wh_target, ns_target, table_target], state.clone())
            .await
            .unwrap();
    let mut got: Vec<(TagTarget, &str, Option<&str>)> = rows
        .iter()
        .map(|r| {
            (
                r.tag.target,
                r.definition_name.as_str(),
                r.tag.value.as_deref(),
            )
        })
        .collect();
    got.sort_by_key(|(target, name, _)| {
        let level = match target {
            TagTarget::Warehouse(_) => 0,
            TagTarget::Namespace { .. } => 1,
            TagTarget::Tabular { .. } => 2,
            TagTarget::Column { .. } => 3,
        };
        (level, *name)
    });
    assert_eq!(
        got,
        vec![
            (wh_target, "pii", None),
            (ns_target, "pii", None),
            (table_target, "pii", None),
            (table_target, "tier", Some("gold")),
        ]
    );

    // Named explicitly, the column returns its own tag and nothing else.
    let rows = Backend::list_tags_on_targets_impl(&[column_target], state.clone())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tag.target, column_target);
    assert_eq!(rows[0].definition_name, "pii");

    // A target that does not exist gives no rows and no error, like the per-target read.
    let untagged = TagTarget::Warehouse(WarehouseId::from(Uuid::now_v7()));
    assert!(
        Backend::list_tags_on_targets_impl(&[untagged], state.clone())
            .await
            .unwrap()
            .is_empty()
    );

    // The kind is echoed from the caller's entry, never re-read: the row holds a bare
    // `tabular_id`. This is what lets the statement skip the join to `tabular`.
    let as_view = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::View(ViewId::from(*table_id)),
    };
    let rows = Backend::list_tags_on_targets_impl(&[as_view], state.clone())
        .await
        .unwrap();
    let mut names: Vec<&str> = rows.iter().map(|r| r.definition_name.as_str()).collect();
    names.sort_unstable();
    assert_eq!(names, vec!["pii", "tier"]);
    assert!(rows.iter().all(|r| r.tag.target == as_view));
}

/// Column targets match as a cross product of three arrays, so a tag on a pair nobody
/// asked for can satisfy the SQL. The per-tuple tightening drops it.
#[sqlx::test]
async fn test_list_tags_on_targets_drops_unrequested_column_pairs(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_one, _) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;
    let (table_two, _) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;

    let def = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def)
            .name("pii")
            .scope(&[TagScope::Column])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let column = |table: TableId, field_id: i32| TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table),
        field_id,
    };

    // Tagged (table_one, field 2). Requested (table_one, field 1) and (table_two,
    // field 2), so the tagged pair is in both arrays but is not a requested target.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        TagId::new_random(),
        def,
        column(table_one, 2),
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let rows = Backend::list_tags_on_targets_impl(
        &[column(table_one, 1), column(table_two, 2)],
        state.clone(),
    )
    .await
    .unwrap();
    assert!(rows.is_empty(), "unrequested (tabular, field) pair leaked");

    // Asking for the pair that is actually tagged returns it.
    let rows = Backend::list_tags_on_targets_impl(&[column(table_one, 2)], state.clone())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tag.target, column(table_one, 2));
}

/// One marker definition, scoped to warehouse, namespace, table and column.
async fn marker_definition(
    state: &CatalogState,
    project_id: &ProjectId,
    name: &str,
) -> TagDefinitionId {
    let id = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(id)
            .name(name)
            .scope(&[
                TagScope::Warehouse,
                TagScope::Namespace,
                TagScope::Table,
                TagScope::Column,
            ])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    id
}

/// Two requested targets can together name a pair neither of them is. Only the
/// tuple-keyed map stops it being reported, and a tabular id can be reused across
/// warehouses, so that pair can really exist.
#[sqlx::test]
async fn test_list_tags_on_targets_drops_cross_warehouse_tabular_pairs(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_a) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let other_project = ProjectId::new_random();
    let (project_b, warehouse_b) =
        initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
    let (table_x, _) = create_table_with_schema(state.clone(), warehouse_b, two_col_schema()).await;
    let def = marker_definition(&state, &project_b, "pii").await;

    let tagged = TagTarget::Tabular {
        warehouse_id: warehouse_b,
        tabular_id: TabularId::Table(table_x),
    };
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        TagId::new_random(),
        def,
        tagged,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // `(A, X)` shares only the id, `(B, Y)` only the warehouse. Together they
    // cross-match the tagged `(B, X)`, which neither of them is.
    let requested = [
        TagTarget::Tabular {
            warehouse_id: warehouse_a,
            tabular_id: TabularId::Table(table_x),
        },
        TagTarget::Tabular {
            warehouse_id: warehouse_b,
            tabular_id: TabularId::Table(TableId::from(Uuid::now_v7())),
        },
    ];
    assert_eq!(
        Backend::list_tags_on_targets_impl(&requested, state.clone())
            .await
            .unwrap(),
        Vec::new()
    );

    // The target that really carries it still gets it.
    let rows = Backend::list_tags_on_targets_impl(&[tagged], state.clone())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tag.target, tagged);
}

/// The namespace arm cross-matches the same way, through separate code. A namespace id
/// is unique today, so the crossed pair cannot exist — but the map keying is still the
/// only thing enforcing it.
#[sqlx::test]
async fn test_list_tags_on_targets_drops_cross_warehouse_namespace_pairs(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_a) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let other_project = ProjectId::new_random();
    let (project_b, warehouse_b) =
        initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
    let (table_x, _) = create_table_with_schema(state.clone(), warehouse_b, two_col_schema()).await;
    let namespace_b = namespace_of(&pool, *warehouse_b, *table_x).await;
    let def = marker_definition(&state, &project_b, "pii").await;

    let tagged = TagTarget::Namespace {
        warehouse_id: warehouse_b,
        namespace_id: namespace_b,
    };
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        TagId::new_random(),
        def,
        tagged,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let requested = [
        TagTarget::Namespace {
            warehouse_id: warehouse_a,
            namespace_id: namespace_b,
        },
        TagTarget::Namespace {
            warehouse_id: warehouse_b,
            namespace_id: NamespaceId::new(Uuid::now_v7()),
        },
    ];
    assert_eq!(
        Backend::list_tags_on_targets_impl(&requested, state.clone())
            .await
            .unwrap(),
        Vec::new()
    );
}

/// These four WHERE arms duplicate four in `list_tags_for_target` and will drift. For a
/// single target both must answer the same, as a set: only the per-target read orders.
#[sqlx::test]
async fn test_list_tags_on_targets_agrees_with_the_per_target_read(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;
    let namespace_id = namespace_of(&pool, *warehouse_id, *table_id).await;
    let def = marker_definition(&state, &project_id, "pii").await;

    let targets = [
        TagTarget::Warehouse(warehouse_id),
        TagTarget::Namespace {
            warehouse_id,
            namespace_id,
        },
        TagTarget::Tabular {
            warehouse_id,
            tabular_id: TabularId::Table(table_id),
        },
        TagTarget::Column {
            warehouse_id,
            tabular_id: TabularId::Table(table_id),
            field_id: 1,
        },
    ];
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for target in targets {
        Backend::apply_tag(
            TagId::new_random(),
            def,
            target,
            None,
            TagSource::Manual,
            txn.transaction(),
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    for target in targets {
        let mut batched = Backend::list_tags_on_targets_impl(&[target], state.clone())
            .await
            .unwrap();
        let mut single = Backend::list_tags_for_target(target, state.clone())
            .await
            .unwrap();
        batched.sort_by_key(|r| *r.tag.tag_id);
        single.sort_by_key(|r| *r.tag.tag_id);
        assert_eq!(batched, single, "divergence on {target:?}");
        assert_eq!(
            batched.len(),
            1,
            "fixture should tag {target:?} exactly once"
        );
    }
}

/// Nothing joins back to `tabular`, so a soft-deleted table keeps its tags — like the
/// per-target read and the grant fetch, which keep a dropped table's state for undrop.
/// A `deleted_at` filter added here would break it silently.
#[sqlx::test]
async fn test_list_tags_on_targets_includes_soft_deleted_tabulars(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;
    let def = marker_definition(&state, &project_id, "pii").await;

    let target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
    };
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        TagId::new_random(),
        def,
        target,
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    soft_delete(&pool, *warehouse_id, *table_id).await;

    let rows = Backend::list_tags_on_targets_impl(&[target], state.clone())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tag.target, target);
    assert_eq!(rows[0].definition_name, "pii");
}

/// The batched read plus [`resolve_effective_tags_from_chain`] must answer what the API
/// answers for the same object, or what a user is shown and what a policy enforces
/// drift apart.
///
/// The fixture: a table under `x.y`, a sibling branch `x.z` in the same batch, one
/// definition at every level, one on the two `x` namespaces only, one on the warehouse
/// only, and a column tag.
#[sqlx::test]
async fn test_folded_chain_matches_the_effective_tags_api(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    let ident = |parts: &[&str]| {
        NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
    };
    let (outer, inner, sibling) = (ident(&["x"]), ident(&["x", "y"]), ident(&["x", "z"]));
    let mut namespace_ids = Vec::new();
    for namespace in [&outer, &inner, &sibling] {
        namespace_ids.push(
            initialize_namespace(state.clone(), warehouse_id, namespace, None)
                .await
                .namespace_id(),
        );
    }
    let [outer_id, inner_id, sibling_id]: [NamespaceId; 3] = namespace_ids.try_into().unwrap();
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(inner.clone()),
        None,
        None,
    )
    .await;
    let sibling_table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(sibling.clone()),
        None,
        None,
    )
    .await;

    let namespace_target = |namespace_id| TagTarget::Namespace {
        warehouse_id,
        namespace_id,
    };
    let tabular_target = |table_id| TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
    };
    let wh_target = TagTarget::Warehouse(warehouse_id);
    let outer_target = namespace_target(outer_id);
    let inner_target = namespace_target(inner_id);
    let sibling_target = namespace_target(sibling_id);
    let table_target = tabular_target(table.table_id);
    let sibling_table_target = tabular_target(sibling_table.table_id);
    let column_target = TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table.table_id),
        field_id: 1,
    };

    let sensitivity = TagDefinitionId::new_random();
    let owner = TagDefinitionId::new_random();
    let wh_only = marker_definition(&state, &project_id, "wh_only").await;
    let pii = marker_definition(&state, &project_id, "pii").await;
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for (id, name) in [(sensitivity, "sensitivity"), (owner, "owner")] {
        Backend::create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(id)
                .name(name)
                .scope(&[TagScope::Warehouse, TagScope::Namespace, TagScope::Table])
                .value_spec(TagValueSpec::FreeText)
                .build(),
            txn.transaction(),
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    // At every level, so only the nearest may win. The sibling's copy must never leak
    // into the `x.y` branch.
    let mut applied = vec![
        (sensitivity, wh_target, Some("from-warehouse")),
        (sensitivity, outer_target, Some("from-outer")),
        (sensitivity, inner_target, Some("from-inner")),
        (sensitivity, sibling_target, Some("from-sibling")),
        (sensitivity, table_target, Some("from-table")),
    ];
    // On the two `x` namespaces only: for the table nothing sits at distance 0, so the
    // winner turns purely on which ancestor is nearer.
    applied.push((owner, outer_target, Some("outer-owner")));
    applied.push((owner, inner_target, Some("inner-owner")));
    applied.push((wh_only, wh_target, None));
    applied.push((pii, column_target, None));
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for (definition, target, value) in applied {
        Backend::apply_tag(
            TagId::new_random(),
            definition,
            target,
            value,
            TagSource::Manual,
            txn.transaction(),
        )
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    // One read serves every object below, as an authorizer would use it.
    let rows = Backend::list_tags_on_targets_impl(
        &[
            table_target,
            inner_target,
            outer_target,
            wh_target,
            sibling_target,
            sibling_table_target,
            column_target,
        ],
        state.clone(),
    )
    .await
    .unwrap();

    // Each object's own line of descent, nearest first.
    let table_ancestors = vec![inner_target, outer_target, wh_target];
    for (target, ancestors) in [
        (table_target, table_ancestors.clone()),
        (inner_target, vec![outer_target, wh_target]),
        (outer_target, vec![wh_target]),
        (sibling_target, vec![outer_target, wh_target]),
        (
            sibling_table_target,
            vec![sibling_target, outer_target, wh_target],
        ),
        (wh_target, Vec::new()),
        // Given ancestors on purpose: a column must ignore them.
        (
            column_target,
            vec![table_target, inner_target, outer_target, wh_target],
        ),
    ] {
        let folded = resolve_effective_tags_from_chain(target, &ancestors, &rows);
        let from_api = resolve_effective_tags(
            Backend::list_effective_tag_candidates(target, state.clone())
                .await
                .unwrap(),
        );
        assert_eq!(
            folded, from_api,
            "folded chain diverges from the API for {target:?}"
        );
    }

    // And the answer is the right one, not just the same on both paths.
    let shape = |target, ancestors: &[TagTarget]| {
        let mut shape: Vec<(String, Option<String>, i32, EffectiveTagSource)> =
            resolve_effective_tags_from_chain(target, ancestors, &rows)
                .into_iter()
                .map(|c| (c.name, c.value, c.distance, c.origin))
                .collect();
        shape.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        shape
    };
    let text = |s: &str| Some(s.to_string());
    assert_eq!(
        shape(table_target, &table_ancestors),
        vec![
            // The nearer of two namespaces wins.
            (
                "owner".to_string(),
                text("inner-owner"),
                1,
                EffectiveTagSource::Namespace {
                    warehouse_id,
                    namespace_id: inner_id,
                }
            ),
            // The table's own tag beats its ancestors; the sibling's never appears.
            (
                "sensitivity".to_string(),
                text("from-table"),
                0,
                EffectiveTagSource::Direct
            ),
            // Survives from the far end, at the full chain length.
            (
                "wh_only".to_string(),
                None,
                3,
                EffectiveTagSource::Warehouse { warehouse_id }
            ),
        ]
    );
    // A column carries only its own tag, never the table's.
    assert_eq!(
        shape(column_target, &[table_target, inner_target]),
        vec![("pii".to_string(), None, 0, EffectiveTagSource::Direct)]
    );
}

#[sqlx::test]
async fn test_list_effective_tag_candidates(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, _schema) =
        create_table_with_schema(state.clone(), warehouse_id, two_col_schema()).await;

    // The table's containing namespace.
    let namespace_id = namespace_of(&pool, *warehouse_id, *table_id).await;

    let def = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def)
            .name("pii")
            .scope(&[
                TagScope::Warehouse,
                TagScope::Namespace,
                TagScope::Table,
                TagScope::Column,
            ])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let table_target = TagTarget::Tabular {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
    };
    let column_target = TagTarget::Column {
        warehouse_id,
        tabular_id: TabularId::Table(table_id),
        field_id: 1,
    };
    // Attach at warehouse, the table's namespace, the table, and a column.
    for target in [
        TagTarget::Warehouse(warehouse_id),
        TagTarget::Namespace {
            warehouse_id,
            namespace_id,
        },
        table_target,
        column_target,
    ] {
        let mut txn = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::apply_tag(
            TagId::new_random(),
            def,
            target,
            None,
            TagSource::Manual,
            txn.transaction(),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    // TABLE effective candidates: direct table (0), its namespace (1), warehouse
    // (2). The column tag must NOT appear (field_id exclusion).
    let mut cands = Backend::list_effective_tag_candidates(table_target, state.clone())
        .await
        .unwrap();
    cands.sort_by_key(|c| c.distance);
    let shape: Vec<(i32, EffectiveTagSource)> =
        cands.iter().map(|c| (c.distance, c.origin)).collect();
    assert_eq!(
        shape,
        vec![
            (0, EffectiveTagSource::Direct),
            (
                1,
                EffectiveTagSource::Namespace {
                    warehouse_id,
                    namespace_id
                }
            ),
            (2, EffectiveTagSource::Warehouse { warehouse_id }),
        ]
    );
    assert!(cands.iter().all(|c| c.name == "pii"));

    // COLUMN effective candidates: direct-only (its own tag), distance 0.
    let col = Backend::list_effective_tag_candidates(column_target, state.clone())
        .await
        .unwrap();
    assert_eq!(col.len(), 1);
    assert_eq!(col[0].distance, 0);
    assert_eq!(col[0].origin, EffectiveTagSource::Direct);

    // WAREHOUSE effective candidates: direct-only, distance 0.
    let wh =
        Backend::list_effective_tag_candidates(TagTarget::Warehouse(warehouse_id), state.clone())
            .await
            .unwrap();
    assert_eq!(wh.len(), 1);
    assert_eq!(wh[0].origin, EffectiveTagSource::Direct);

    // NAMESPACE effective candidates: direct (0) + warehouse (1).
    let mut ns = Backend::list_effective_tag_candidates(
        TagTarget::Namespace {
            warehouse_id,
            namespace_id,
        },
        state.clone(),
    )
    .await
    .unwrap();
    ns.sort_by_key(|c| c.distance);
    let ns_shape: Vec<(i32, EffectiveTagSource)> =
        ns.iter().map(|c| (c.distance, c.origin)).collect();
    assert_eq!(
        ns_shape,
        vec![
            (0, EffectiveTagSource::Direct),
            (1, EffectiveTagSource::Warehouse { warehouse_id }),
        ]
    );
}

#[sqlx::test]
async fn test_delete_tag_definition(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    // Unknown id -> not found.
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::delete_tag_definition(
        &project_id,
        TagDefinitionId::new_random(),
        txn.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        DeleteTagDefinitionError::TagDefinitionIdNotFound(_)
    ));
    drop(txn);

    // Enumerated definition deletes, cascading its allowed values.
    let enum_def = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(enum_def)
            .name("sensitivity")
            .scope(&[TagScope::Warehouse])
            .value_spec(TagValueSpec::Enumerated {
                allowed_values: &["a", "b"],
            })
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::delete_tag_definition(&project_id, enum_def, txn.transaction())
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(
        Backend::get_tag_definition(&project_id, enum_def, state.clone())
            .await
            .unwrap(),
        None
    );
    assert!(
        Backend::get_tag_allowed_values(enum_def, state.clone())
            .await
            .unwrap()
            .is_empty()
    );

    // A definition with an attachment cannot be deleted (RESTRICT).
    let used_def = TagDefinitionId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(used_def)
            .name("pii")
            .scope(&[TagScope::Warehouse])
            .value_spec(TagValueSpec::Marker)
            .build(),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let tag_id = TagId::new_random();
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_tag(
        tag_id,
        used_def,
        TagTarget::Warehouse(warehouse_id),
        None,
        TagSource::Manual,
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::delete_tag_definition(&project_id, used_def, txn.transaction())
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        DeleteTagDefinitionError::TagDefinitionInUse(_)
    ));
    drop(txn);

    // Remove the attachment, then the definition deletes (same transaction).
    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::remove_tag(tag_id, txn.transaction())
        .await
        .unwrap();
    Backend::delete_tag_definition(&project_id, used_def, txn.transaction())
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(
        Backend::get_tag_definition(&project_id, used_def, state.clone())
            .await
            .unwrap(),
        None
    );
}

/// Re-applying a tag while another transaction removes it: the apply waits for the removal's
/// lock on the row, and neither transaction waits for the other's index entry.
#[sqlx::test]
async fn applying_a_tag_while_it_is_removed_does_not_deadlock(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let def_id = marker_definition(&state, &project_id, "pii").await;
    let target = TagTarget::Warehouse(warehouse_id);
    let apply = {
        let state = state.clone();
        move || {
            let state = state.clone();
            async move {
                let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
                let (tag, _) = Backend::apply_tag(
                    TagId::new_random(),
                    def_id,
                    target,
                    None,
                    TagSource::Manual,
                    t.transaction(),
                )
                .await?;
                t.commit().await.unwrap();
                Ok::<_, ApplyTagError>(tag)
            }
        }
    };
    let first = apply().await.unwrap();

    // The removal holds the row until it deletes it.
    let mut removal = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let [tag_id, _, ..] = lakekeeper_integration_tests::BIND;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT tag_id FROM tag WHERE tag_id = {tag_id} FOR UPDATE"
    )))
    .bind(*first.tag_id)
    .execute(&mut **removal.transaction())
    .await
    .unwrap();

    let reapply = tokio::spawn(apply());
    lakekeeper_integration_tests::wait_for_a_lock_wait(&pool).await;
    Backend::remove_tag(first.tag_id, removal.transaction())
        .await
        .unwrap();
    removal.commit().await.unwrap();

    let second = reapply
        .await
        .unwrap()
        .expect("the apply goes through once the removal commits");
    assert_ne!(
        second.tag_id, first.tag_id,
        "the removed tag is not revived"
    );
    let tags = Backend::list_tags_for_target(target, state.clone())
        .await
        .unwrap();
    assert_eq!(tags.len(), 1);
}

/// Tag definitions created at the same instant are each listed once when paging through them,
/// in the order of their ids.
#[sqlx::test]
async fn test_list_tag_definitions_pages_through_equal_creation_times(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    create_project(&state, &project_id).await;
    let names = ["t.1", "t.2", "t.3", "t.4", "t.5"];
    for name in names {
        let mut txn = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(TagDefinitionId::new_random())
                .name(name)
                .scope(&[TagScope::Table])
                .value_spec(TagValueSpec::Marker)
                .build(),
            txn.transaction(),
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }
    #[cfg(not(lakekeeper_test_mariadb))]
    let instant = chrono::Utc::now();
    #[cfg(lakekeeper_test_mariadb)]
    let instant = chrono::Utc::now().naive_utc();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE tag_definition SET created_at = {} WHERE project_id = {}",
        lakekeeper_integration_tests::BIND[0],
        lakekeeper_integration_tests::BIND[1]
    )))
    .bind(instant)
    .bind(project_id.as_str())
    .execute(&pool)
    .await
    .unwrap();

    let mut listed = Vec::new();
    let mut token = PageToken::Empty;
    loop {
        let page = Backend::list_tag_definitions(
            &project_id,
            PaginationQuery {
                page_size: Some(2),
                page_token: token,
            },
            state.clone(),
        )
        .await
        .unwrap();
        listed.extend(page.tag_definitions.iter().map(|d| d.name.clone()));
        match page.next_page_token {
            Some(next) => token = PageToken::Present(next),
            None => break,
        }
    }
    assert_eq!(listed, names);
}
