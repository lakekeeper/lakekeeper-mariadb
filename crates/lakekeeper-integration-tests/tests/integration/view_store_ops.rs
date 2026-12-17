//! View store behavior, on every backend.

use iceberg::{
    NamespaceIdent, TableIdent,
    spec::{ViewMetadata, ViewMetadataBuilder},
};
use lakekeeper::{
    WarehouseId,
    api::{iceberg::v1::PaginationQuery, management::v1::DeleteKind},
    service::{
        ArcProjectId, CommitViewError, CreateViewError, DropTabularError, LoadViewError, TabularId,
        TabularIdentBorrowed, TabularListFlags, ViewId, WriteTransaction,
        tasks::{
            ScheduleTaskMetadata, TaskEntity, WarehouseTaskEntityId,
            tabular_expiration_queue::{TabularExpirationPayload, TabularExpirationTask},
        },
    },
};
use lakekeeper_integration_tests::{
    BIND, Backend, CatalogState, TestPool, commit_existing_view, create_view_in, drop_tabular,
    get_tabular_infos_by_idents, initialize_namespace, initialize_warehouse, list_tabulars,
    load_view_in, mark_tabular_as_deleted, migrate, test_state,
};
use lakekeeper_io::Location;
use serde_json::json;
use uuid::Uuid;

use crate::table_store_ops::get_namespace_id;

pub fn view_request(view_id: Option<Uuid>, location: &Location) -> ViewMetadata {
    serde_json::from_value(json!({
      "format-version": 1,
      "view-uuid": view_id.unwrap_or_else(Uuid::now_v7).to_string(),
      "location": location.as_str(),
      "current-version-id": 2,
      "versions": [
    {
      "version-id": 1,
      "schema-id": 0,
      "timestamp-ms": 1_719_559_079_091_usize,
      "summary": {
        "engine-name": "spark",
        "iceberg-version": "Apache Iceberg 1.5.2 (commit cbb853073e681b4075d7c8707610dceecbee3a82)",
        "engine-version": "3.5.1",
        "app-id": "local-1719559068458"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "select id, strings from spark_demo.my_table",
          "dialect": "spark"
        }
      ],
      "default-namespace": []
    },
    {
      "version-id": 2,
      "schema-id": 1,
      "timestamp-ms": 1_719_559_081_510_usize,
      "summary": {
        "app-id": "local-1719559068458",
        "engine-version": "3.5.1",
        "iceberg-version": "Apache Iceberg 1.5.2 (commit cbb853073e681b4075d7c8707610dceecbee3a82)",
        "engine-name": "spark"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "select id from spark_demo.my_table",
          "dialect": "spark"
        }
      ],
      "default-namespace": []
    }
      ],
      "version-log": [
    {
      "version-id": 1,
      "timestamp-ms": 1_719_559_079_095_usize
    }
      ],
      "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 0,
          "name": "id",
          "required": false,
          "type": "long",
          "doc": "id of thing"
        }
      ]
    },
    {
      "schema-id": 0,
      "type": "struct",
      "fields": [
        {
          "id": 0,
          "name": "id",
          "required": false,
          "type": "long"
        },
        {
          "id": 1,
          "name": "strings",
          "required": false,
          "type": "string"
        }
      ]
    }
      ],
      "properties": {
    "create_engine_version": "Spark 3.5.1",
    "spark.query-column-names": "id",
    "engine_version": "Spark 3.5.1"
      }
    }
     ))
    .unwrap()
}

#[sqlx::test]
async fn create_view(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;
    let view_uuid = ViewId::from(Uuid::now_v7());
    let location = "s3://my_bucket/my_table/metadata/bar"
        .parse::<Location>()
        .unwrap();
    let request = view_request(Some(*view_uuid), &location);
    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &format!(
            "s3://my_bucket/my_table/metadata/bar/metadata-{}.gz.json",
            Uuid::now_v7()
        )
        .parse()
        .unwrap(),
        &mut tx,
        "myview",
        &request,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    // recreate with same uuid should fail
    let new_location = "s3://my_bucket/my_table/metadata/new-location"
        .parse::<Location>()
        .unwrap();
    let new_request = view_request(Some(*view_uuid), &new_location);
    let created_view_err = create_view_in(
        warehouse_id,
        namespace_id,
        &format!("{new_location}/metadata-{}.gz.json", Uuid::now_v7())
            .parse()
            .unwrap(),
        &mut tx,
        "myview2",
        &new_request,
    )
    .await
    .expect_err("recreation should fail");
    assert!(
        matches!(created_view_err, CreateViewError::TabularAlreadyExists(_)),
        "created_view_err: {created_view_err:?}"
    );
    tx.commit().await.unwrap();

    // recreate with other uuid but same name should fail
    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let created_view = create_view_in(
        warehouse_id,
        namespace_id,
        &format!("{new_location}/metadata-{}.gz.json", Uuid::now_v7())
            .parse()
            .unwrap(),
        &mut tx,
        "myview",
        &ViewMetadataBuilder::new_from_metadata(new_request.clone())
            .assign_uuid(Uuid::now_v7())
            .build()
            .unwrap()
            .metadata,
    )
    .await
    .expect_err("recreation should fail");
    assert!(matches!(
        created_view,
        CreateViewError::TabularAlreadyExists(_)
    ));
    tx.commit().await.unwrap();

    let views = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags::active(),
        &pool,
        Some(lakekeeper::api::management::v1::TabularType::View),
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(views.len(), 1);
    let (list_view_uuid, view) = views.into_iter().next().unwrap();
    assert_eq!(list_view_uuid, TabularId::View(view_uuid));
    assert_eq!(view.tabular_ident().name, "myview");

    // New name and uuid should succeed
    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let _created_view = create_view_in(
        warehouse_id,
        namespace_id,
        &format!("{new_location}/metadata-{}.gz.json", Uuid::now_v7())
            .parse()
            .unwrap(),
        &mut tx,
        "myview2",
        &ViewMetadataBuilder::new_from_metadata(new_request.clone())
            .assign_uuid(Uuid::now_v7())
            .build()
            .unwrap()
            .metadata,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let metadata = load_view_in(warehouse_id, view_uuid, false, &mut tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(&*metadata.metadata, &request);
}

/// A view whose current-version schema lost its `schema_field` rows (anchors intact) must fail
/// loud on load rather than serve a truncated/empty current schema. Only the current schema is
/// guarded — legitimately zero-column historical schemas still load (seeded empty).
#[sqlx::test]
async fn load_view_fails_loud_when_current_schema_rows_missing(pool: TestPool) {
    migrate(&pool).await;
    let (_state, created_meta, warehouse_id, _, _, _, _) = prepare_view(pool.clone()).await;
    let view_uuid = created_meta.uuid();

    // Simulate lost field rows: delete every schema_field row for the view (anchors remain).
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM schema_field WHERE warehouse_id = {} AND tabular_id = {}",
        BIND[0], BIND[1]
    )))
    .bind(*warehouse_id)
    .bind(view_uuid)
    .execute(&pool)
    .await
    .unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = load_view_in(warehouse_id, view_uuid.into(), false, &mut tx)
        .await
        .expect_err("view with missing current-schema field rows must fail to load");
    assert!(
        matches!(err, LoadViewError::RequiredViewComponentMissing(_)),
        "expected RequiredViewComponentMissing, got {err:?}"
    );
}

#[sqlx::test]
async fn drop_view_unconditionally(pool: TestPool) {
    migrate(&pool).await;
    let (state, created_meta, warehouse_id, _, _, _, _) = prepare_view(pool.clone()).await;
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    drop_tabular(
        warehouse_id,
        ViewId::from(created_meta.uuid()).into(),
        false,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = load_view_in(warehouse_id, created_meta.uuid().into(), false, &mut tx)
        .await
        .expect_err("dropped view should not be loadable");
    tx.commit().await.unwrap();

    assert!(
        matches!(err, LoadViewError::TabularNotFound(_)),
        "err: {err:?}"
    );
}

#[sqlx::test]
async fn soft_drop_view(pool: TestPool) {
    migrate(&pool).await;
    let (state, created_meta, warehouse_id, _, _, _, project_id) = prepare_view(pool.clone()).await;
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let _ = TabularExpirationTask::schedule_task::<Backend>(
        ScheduleTaskMetadata {
            resource_demand: None,
            project_id,
            parent_task_id: None,
            scheduled_for: Some(chrono::Utc::now() + chrono::Duration::seconds(1)),
            entity: TaskEntity::EntityInWarehouse {
                entity_name: vec!["myview".to_string()],
                entity_id: WarehouseTaskEntityId::View {
                    view_id: created_meta.uuid().into(),
                },
                warehouse_id,
            },
        },
        TabularExpirationPayload::new(DeleteKind::Purge),
        tx.transaction(),
    )
    .await
    .unwrap();
    mark_tabular_as_deleted(
        warehouse_id,
        TabularId::View(created_meta.uuid().into()),
        false,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    load_view_in(warehouse_id, created_meta.uuid().into(), true, &mut tx)
        .await
        .expect("soft-dropped view should loadable");
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    drop_tabular(
        warehouse_id,
        ViewId::from(created_meta.uuid()).into(),
        false,
        &mut tx,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    load_view_in(warehouse_id, created_meta.uuid().into(), true, &mut tx)
        .await
        .expect_err("hard-delete view should not be loadable");
    tx.commit().await.unwrap();
}

#[sqlx::test]
async fn view_exists(pool: TestPool) {
    migrate(&pool).await;
    let (_state, _created_meta, warehouse_id, namespace, name, _, _) =
        prepare_view(pool.clone()).await;
    let view_ident = TableIdent {
        namespace: namespace.clone(),
        name: name.clone(),
    };
    let view_ident_borrowed = TabularIdentBorrowed::View(&view_ident);
    let exists = get_tabular_infos_by_idents(
        warehouse_id,
        &[view_ident_borrowed],
        TabularListFlags::all(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(exists.len(), 1);

    let non_existing_view_ident = TableIdent {
        namespace: namespace.clone(),
        name: "non_existing".to_string(),
    };
    let non_existing_view_ident_borrowed = TabularIdentBorrowed::View(&non_existing_view_ident);
    let non_exists = get_tabular_infos_by_idents(
        warehouse_id,
        &[non_existing_view_ident_borrowed],
        TabularListFlags::all(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(non_exists.len(), 0);
}

#[sqlx::test]
async fn drop_view_not_existing(pool: TestPool) {
    migrate(&pool).await;
    let (state, _, warehouse_id, _, _, _, _) = prepare_view(pool.clone()).await;
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let e = drop_tabular(warehouse_id, ViewId::new_random().into(), false, &mut tx)
        .await
        .expect_err("dropping random uuid should not succeed");
    tx.commit().await.unwrap();
    assert!(matches!(e, DropTabularError::TabularNotFound(_)));
}

#[sqlx::test]
async fn test_view_case_insensitive_lookup(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    let location = "s3://my_bucket/my_view/metadata/bar"
        .parse::<Location>()
        .unwrap();
    let request = view_request(None, &location);
    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &format!(
            "s3://my_bucket/my_view/metadata/bar/metadata-{}.gz.json",
            Uuid::now_v7()
        )
        .parse()
        .unwrap(),
        &mut tx,
        "my_view",
        &request,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Lookup with uppercase name and namespace
    let upper_namespace = NamespaceIdent::from_vec(vec!["MY_NAMESPACE".to_string()]).unwrap();
    let upper_ident = TableIdent {
        namespace: upper_namespace,
        name: "MY_VIEW".to_string(),
    };
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::View(&upper_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(infos.len(), 1);

    // Creating a duplicate view with different case should fail on the
    // name uniqueness constraint. Use a distinct storage location so
    // `ensure_location_available` doesn't short-circuit this with
    // `LocationAlreadyTaken`.
    let second_location = "s3://my_bucket/my_view_v2/metadata"
        .parse::<Location>()
        .unwrap();
    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = create_view_in(
        warehouse_id,
        namespace_id,
        &format!("{second_location}/metadata-{}.gz.json", Uuid::now_v7())
            .parse()
            .unwrap(),
        &mut tx,
        "MY_VIEW",
        &view_request(Some(Uuid::now_v7()), &second_location),
    )
    .await
    .expect_err("duplicate view name with different case should fail");
    assert!(matches!(err, CreateViewError::TabularAlreadyExists(_)));
}

#[sqlx::test]
async fn commit_existing_view_detects_stale_previous_metadata_location(pool: TestPool) {
    migrate(&pool).await;
    let (state, metadata, warehouse_id, namespace, _, metadata_location, _) =
        prepare_view(pool.clone()).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    let stale_metadata_location: Location = format!(
        "s3://my_bucket/my_table/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    assert_ne!(stale_metadata_location, metadata_location);

    let new_metadata_location: Location = format!(
        "s3://my_bucket/my_table/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = commit_existing_view(
        warehouse_id,
        namespace_id,
        &new_metadata_location,
        &stale_metadata_location,
        &mut tx,
        &metadata,
    )
    .await
    .expect_err("commit with stale previous_metadata_location should fail");
    assert!(
        matches!(err, CommitViewError::ConcurrentUpdateError(_)),
        "expected ConcurrentUpdateError, got: {err:?}"
    );
}

#[sqlx::test]
async fn commit_existing_view_returns_tabular_not_found_when_view_absent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    // A view UUID that was never created.
    let absent_view_uuid = Uuid::now_v7();
    let location = "s3://my_bucket/missing_view/metadata"
        .parse::<Location>()
        .unwrap();
    let metadata = view_request(Some(absent_view_uuid), &location);
    let new_metadata_location: Location = format!(
        "s3://my_bucket/missing_view/metadata/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    let previous_metadata_location: Location = format!(
        "s3://my_bucket/missing_view/metadata/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = commit_existing_view(
        warehouse_id,
        namespace_id,
        &new_metadata_location,
        &previous_metadata_location,
        &mut tx,
        &metadata,
    )
    .await
    .expect_err("commit against absent view should fail");
    assert!(
        matches!(err, CommitViewError::TabularNotFound(_)),
        "expected TabularNotFound, got: {err:?}"
    );
}

#[sqlx::test]
async fn commit_existing_view_rejects_colliding_location(pool: TestPool) {
    migrate(&pool).await;
    // First view at the location used by `prepare_view`
    // (`s3://my_bucket/my_table/metadata/bar`).
    let (state, _, warehouse_id, namespace, _, _, _) = prepare_view(pool.clone()).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    // Second view at a distinct location.
    let other_location = "s3://my_bucket/other_view/metadata"
        .parse::<Location>()
        .unwrap();
    let other_metadata_location: Location = format!("{other_location}/metadata-init.gz.json")
        .parse()
        .unwrap();
    let other_view_uuid = Uuid::now_v7();
    let other_request = view_request(Some(other_view_uuid), &other_location);
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &other_metadata_location,
        &mut tx,
        "other_view",
        &other_request,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Build metadata for `other_view` whose `location()` collides with the
    // first view's storage path — the location-collision check must reject
    // it. The fixture's `view_request` constructs the metadata JSON
    // directly with the provided location, so reuse it with the same UUID.
    let stolen_location = "s3://my_bucket/my_table/metadata/bar"
        .parse::<Location>()
        .unwrap();
    let stolen_metadata = view_request(Some(other_view_uuid), &stolen_location);

    let new_metadata_location: Location = format!("{stolen_location}/metadata-2.gz.json")
        .parse()
        .unwrap();
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = commit_existing_view(
        warehouse_id,
        namespace_id,
        &new_metadata_location,
        &other_metadata_location,
        &mut tx,
        &stolen_metadata,
    )
    .await
    .expect_err("commit at a colliding location should fail");
    assert!(
        matches!(err, CommitViewError::LocationAlreadyTaken(_)),
        "expected LocationAlreadyTaken, got: {err:?}"
    );
}

#[sqlx::test]
async fn commit_existing_view_cleans_old_sub_metadata(pool: TestPool) {
    migrate(&pool).await;
    // Asserts the version-family cascade works end-to-end (a weakened CASCADE off view_version
    // would make the second populate hit a PK collision) and that the persisted schema set
    // matches the committed metadata — here unchanged, so both schema versions persist untouched.
    let (state, metadata, warehouse_id, namespace, _, metadata_location, _) =
        prepare_view(pool.clone()).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;
    let view_uuid = metadata.uuid();
    let mut expected_schema_ids: Vec<i32> =
        metadata.schemas_iter().map(|s| s.schema_id()).collect();
    expected_schema_ids.sort_unstable();
    let expected_schemas = i64::try_from(expected_schema_ids.len()).unwrap();
    let expected_versions = i64::try_from(metadata.versions().len()).unwrap();
    let expected_reps = i64::try_from(
        metadata
            .versions()
            .map(|v| v.representations().iter().count())
            .sum::<usize>(),
    )
    .unwrap();

    let new_metadata_location: Location = format!(
        "s3://my_bucket/my_table/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    commit_existing_view(
        warehouse_id,
        namespace_id,
        &new_metadata_location,
        &metadata_location,
        &mut tx,
        &metadata,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let schema_count = rows_of_view(&pool, "view_schema", view_uuid).await;
    let schema_ids: Vec<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT schema_id FROM view_schema WHERE view_id = {} ORDER BY schema_id",
        BIND[0]
    )))
    .bind(view_uuid)
    .fetch_all(&pool)
    .await
    .unwrap();
    let version_count = rows_of_view(&pool, "view_version", view_uuid).await;
    let rep_count = rows_of_view(&pool, "view_representation", view_uuid).await;

    assert_eq!(
        schema_count, expected_schemas,
        "unexpected view_schema count"
    );
    assert_eq!(
        schema_ids, expected_schema_ids,
        "persisted view_schema ids must equal committed metadata's schema ids"
    );
    assert_eq!(version_count, expected_versions, "view_version not cleared");
    assert_eq!(rep_count, expected_reps, "view_representation not cleared");
}

async fn rows_of_view(pool: &TestPool, table: &str, view_uuid: Uuid) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {table} WHERE view_id = {}",
        BIND[0]
    )))
    .bind(view_uuid)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn prepare_view(
    pool: TestPool,
) -> (
    CatalogState,
    ViewMetadata,
    WarehouseId,
    NamespaceIdent,
    String,
    Location,
    ArcProjectId,
) {
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;
    let location = "s3://my_bucket/my_table/metadata/bar"
        .parse::<Location>()
        .unwrap();
    let metadata_location = format!(
        "s3://my_bucket/my_table/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    let request = view_request(None, &location);
    let mut tx = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &metadata_location,
        &mut tx,
        "myview",
        &request,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    (
        state,
        request,
        warehouse_id,
        namespace,
        "myview".into(),
        metadata_location,
        project_id,
    )
}

/// `metadata` with another version, another schema and other properties.
fn replacement_for(metadata: &ViewMetadata, namespace: &NamespaceIdent) -> ViewMetadata {
    let mut json = serde_json::to_value(metadata).unwrap();
    json["versions"] = serde_json::json!([{
        "version-id": 3,
        "schema-id": 2,
        "timestamp-ms": 1_719_559_099_000_usize,
        "summary": {"engine-name": "spark"},
        "representations": [
            {"type": "sql", "sql": "select id, city from t", "dialect": "spark"},
            {"type": "sql", "sql": "select id, city from t", "dialect": "trino"}
        ],
        "default-namespace": namespace.clone().inner()
    }]);
    json["current-version-id"] = 3.into();
    json["version-log"] =
        serde_json::json!([{"version-id": 3, "timestamp-ms": 1_719_559_099_001_usize}]);
    json["schemas"] = serde_json::json!([{
        "schema-id": 2,
        "type": "struct",
        "fields": [
            {"id": 0, "name": "id", "required": false, "type": "long"},
            {"id": 5, "name": "city", "required": false, "type": "string"}
        ]
    }]);
    json["properties"] = serde_json::json!({"owner": "someone"});
    let replacement: ViewMetadata = serde_json::from_value(json).unwrap();
    replacement
}

// ── D. Normalized schema round-trip and spine tests ──────────────────────

/// A commit that drops an old version and schema, adds a new one that uses a default namespace,
/// and changes the properties leaves the stored view as the committed metadata says.
#[sqlx::test]
async fn commit_replaces_versions_schemas_and_properties(pool: TestPool) {
    migrate(&pool).await;
    let (state, metadata, warehouse_id, namespace, _, metadata_location, _) =
        prepare_view(pool.clone()).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;
    let view_uuid = metadata.uuid();

    let replacement = replacement_for(&metadata, &namespace);

    let new_metadata_location: Location = format!(
        "s3://my_bucket/my_table/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    commit_existing_view(
        warehouse_id,
        namespace_id,
        &new_metadata_location,
        &metadata_location,
        &mut tx,
        &replacement,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let loaded = load_view_in(warehouse_id, view_uuid.into(), false, &mut tx)
        .await
        .unwrap();
    assert_eq!(
        crate::table_commit_store_ops::canonical_document(
            &serde_json::to_value(&*loaded.metadata).unwrap()
        ),
        crate::table_commit_store_ops::canonical_document(
            &serde_json::to_value(&replacement).unwrap()
        )
    );
    assert_eq!(loaded.metadata_location, new_metadata_location);
    assert_eq!(rows_of_view(&pool, "view_schema", view_uuid).await, 1);
    assert_eq!(rows_of_view(&pool, "view_version", view_uuid).await, 1);
    assert_eq!(
        rows_of_view(&pool, "view_representation", view_uuid).await,
        2
    );
}

/// A commit to one view leaves the other views of the warehouse as they were stored, and answers
/// with the view it committed to.
#[sqlx::test]
async fn commit_to_one_view_leaves_the_other_views_as_stored(pool: TestPool) {
    migrate(&pool).await;
    let (state, first, warehouse_id, namespace, _, _, _) = prepare_view(pool.clone()).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;
    let second_location: Location = "s3://my_bucket/second/metadata/bar".parse().unwrap();
    let second_metadata_location: Location = format!(
        "s3://my_bucket/second/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    let second = view_request(None, &second_location);
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &second_metadata_location,
        &mut tx,
        "otherview",
        &second,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let replacement = replacement_for(&second, &namespace);
    let new_metadata_location: Location = format!(
        "s3://my_bucket/second/metadata/bar/metadata-{}.gz.json",
        Uuid::now_v7()
    )
    .parse()
    .unwrap();
    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let info = commit_existing_view(
        warehouse_id,
        namespace_id,
        &new_metadata_location,
        &second_metadata_location,
        &mut tx,
        &replacement,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(*info.tabular_id, second.uuid());

    for (view, expected) in [(&first, &first), (&second, &replacement)] {
        let mut tx = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let loaded = load_view_in(warehouse_id, view.uuid().into(), false, &mut tx)
            .await
            .unwrap();
        assert_eq!(
            crate::table_commit_store_ops::canonical_document(
                &serde_json::to_value(&*loaded.metadata).unwrap()
            ),
            crate::table_commit_store_ops::canonical_document(
                &serde_json::to_value(expected).unwrap()
            )
        );
    }
}

/// A view that names its default namespace in other upper and lower case than the namespace is
/// stored with keeps that namespace: it loads with the namespace as stored.
#[cfg(lakekeeper_test_mariadb)] // a Postgres lookup of a namespace is case sensitive
#[sqlx::test]
async fn a_default_namespace_is_found_in_any_upper_and_lower_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["Analytics".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    let location = "s3://my_bucket/my_view/metadata/bar"
        .parse::<Location>()
        .unwrap();
    let mut metadata = serde_json::to_value(view_request(None, &location)).unwrap();
    for version in metadata["versions"].as_array_mut().unwrap() {
        version["default-namespace"] = json!(["ANALYTICS"]);
    }
    let request: ViewMetadata = serde_json::from_value(metadata).unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &format!(
            "s3://my_bucket/my_view/metadata/bar/metadata-{}.gz.json",
            Uuid::now_v7()
        )
        .parse()
        .unwrap(),
        &mut tx,
        "my_view",
        &request,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let mut tx = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let loaded = load_view_in(warehouse_id, request.uuid().into(), false, &mut tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let namespaces: Vec<NamespaceIdent> = loaded
        .metadata
        .versions()
        .map(|v| v.default_namespace().clone())
        .collect();
    assert_eq!(namespaces, vec![namespace.clone(), namespace]);
}
