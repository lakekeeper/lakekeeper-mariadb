//! Generic tables, on every backend.

use std::collections::HashMap;

use iceberg::NamespaceIdent;
use lakekeeper::service::{
    CatalogGenericTableOps as _, CatalogNamespaceOps as _, CreateGenericTableError,
    DropGenericTableError, GenericTableCreation, GenericTableFormat, GenericTableId,
    LoadGenericTableError, NamespaceId, WriteTransaction,
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, create_generic_table_in, drop_generic_table_in,
    initialize_namespace, initialize_warehouse, list_generic_tables_in, load_generic_table_in,
    migrate, set_warehouse_status, test_state,
};
use uuid::Uuid;

async fn setup(pool: TestPool) -> (CatalogState, TestPool, lakekeeper::WarehouseId, NamespaceId) {
    let state = test_state(&pool);
    let (_project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::new(Uuid::now_v7().to_string());
    let ns = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = ns.namespace_id();
    (state, pool, warehouse_id, namespace_id)
}

fn test_creation(
    warehouse_id: lakekeeper::WarehouseId,
    namespace_id: NamespaceId,
    name: &str,
) -> GenericTableCreation {
    GenericTableCreation {
        generic_table_id: GenericTableId::from(Uuid::now_v7()),
        namespace_id,
        warehouse_id,
        name: name.to_string(),
        format: GenericTableFormat::Unknown("lance".to_string()),
        location: format!("s3://bucket/path/{name}").parse().unwrap(),
        doc: Some("test doc".to_string()),
        schema: None,
        statistics: None,
        properties: HashMap::from([("key".to_string(), "value".to_string())]),
    }
}

#[sqlx::test]
async fn test_create_and_load(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;
    let creation = test_creation(warehouse_id, namespace_id, "test-gt");

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let info = create_generic_table_in(creation.clone(), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(info.name, "test-gt");
    assert_eq!(
        info.format,
        GenericTableFormat::Unknown("lance".to_string())
    );
    assert_eq!(info.doc, Some("test doc".to_string()));
    assert_eq!(info.properties.get("key").unwrap(), "value");

    // Load it back
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_generic_table_in(warehouse_id, namespace_id, "test-gt", &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(loaded.generic_table_id, info.generic_table_id);
    assert_eq!(loaded.name, "test-gt");
    assert_eq!(loaded.properties.get("key").unwrap(), "value");
}

#[sqlx::test]
async fn test_create_duplicate_fails(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_generic_table_in(test_creation(warehouse_id, namespace_id, "dup"), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Use a distinct location so we isolate the name-uniqueness check
    // from the location-collision check (which runs first in create_tabular).
    let mut second = test_creation(warehouse_id, namespace_id, "dup");
    second.location = "s3://bucket/other/dup".parse().unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = create_generic_table_in(second, &mut t)
        .await
        .expect_err("duplicate should fail");
    t.rollback().await.ok();

    assert!(
        matches!(err, CreateGenericTableError::GenericTableAlreadyExists(_)),
        "expected AlreadyExists, got: {err:?}"
    );
}

#[sqlx::test]
async fn test_list_with_pagination(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;
    let ns_ident = NamespaceIdent::new("test".to_string());

    // Create 3 tables
    for name in ["a", "b", "c"] {
        let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
            .await
            .unwrap();
        create_generic_table_in(test_creation(warehouse_id, namespace_id, name), &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
    }

    // List with page_size=2
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let (page1, token) =
        list_generic_tables_in(warehouse_id, namespace_id, &ns_ident, Some(2), None, &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();

    assert_eq!(page1.len(), 2);
    assert!(token.is_some());

    // Second page
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let (page2, token2) = list_generic_tables_in(
        warehouse_id,
        namespace_id,
        &ns_ident,
        Some(2),
        token.as_deref(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(page2.len(), 1);
    // A nonempty page carries a token that points past its last entry: the page after it is empty.
    assert!(token2.is_some());
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let (page3, token3) = list_generic_tables_in(
        warehouse_id,
        namespace_id,
        &ns_ident,
        Some(2),
        token2.as_deref(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert!(page3.is_empty());
    assert!(token3.is_none());
}

#[sqlx::test]
async fn test_drop_and_verify_gone(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_generic_table_in(test_creation(warehouse_id, namespace_id, "to-drop"), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let dropped_id = drop_generic_table_in(warehouse_id, namespace_id, "to-drop", &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_ne!(*dropped_id, Uuid::nil());

    // Verify load fails
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = load_generic_table_in(warehouse_id, namespace_id, "to-drop", &mut t)
        .await
        .expect_err("should be gone");
    t.commit().await.unwrap();

    assert!(
        matches!(err, LoadGenericTableError::GenericTableNotFound(_)),
        "expected NotFound, got: {err:?}"
    );
}

#[sqlx::test]
async fn test_drop_not_found(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = drop_generic_table_in(warehouse_id, namespace_id, "ghost", &mut t)
        .await
        .expect_err("should not exist");
    t.rollback().await.ok();

    assert!(
        matches!(err, DropGenericTableError::GenericTableNotFound(_)),
        "expected NotFound, got: {err:?}"
    );
}

#[sqlx::test]
async fn test_load_not_found(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = load_generic_table_in(warehouse_id, namespace_id, "nope", &mut t)
        .await
        .expect_err("should not exist");
    t.commit().await.unwrap();

    assert!(
        matches!(err, LoadGenericTableError::GenericTableNotFound(_)),
        "expected NotFound, got: {err:?}"
    );
}

/// Each generic table of a warehouse loads with its own format and doc.
#[sqlx::test]
async fn test_generic_tables_load_with_their_own_data(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;
    let mut lance = test_creation(warehouse_id, namespace_id, "lance-table");
    lance.doc = Some("lance doc".to_string());
    let mut vortex = test_creation(warehouse_id, namespace_id, "vortex-table");
    vortex.format = GenericTableFormat::Unknown("vortex".to_string());
    vortex.doc = Some("vortex doc".to_string());

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_generic_table_in(lance, &mut t).await.unwrap();
    create_generic_table_in(vortex, &mut t).await.unwrap();
    t.commit().await.unwrap();

    for (name, format, doc) in [
        ("lance-table", "lance", "lance doc"),
        ("vortex-table", "vortex", "vortex doc"),
    ] {
        let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
            .await
            .unwrap();
        let loaded = load_generic_table_in(warehouse_id, namespace_id, name, &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        assert_eq!(loaded.name, name);
        assert_eq!(
            loaded.format,
            GenericTableFormat::Unknown(format.to_string())
        );
        assert_eq!(loaded.doc, Some(doc.to_string()), "{name}");
    }
}

/// Generic tables of two namespaces of a warehouse, also with the same name, stay apart when they
/// are listed, loaded by name or by id, and dropped.
#[sqlx::test]
async fn test_generic_tables_of_two_namespaces_stay_apart(pool: TestPool) {
    migrate(&pool).await;
    let (state, pool, warehouse_id, first_namespace) = setup(pool).await;
    let second_ident = NamespaceIdent::new(Uuid::now_v7().to_string());
    let second_namespace = initialize_namespace(state.clone(), warehouse_id, &second_ident, None)
        .await
        .namespace_id();

    // A second namespace with a version of its own, so that a table cannot show the version of
    // the wrong namespace.
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    Backend::update_namespace_properties(
        warehouse_id,
        second_namespace,
        &HashMap::from([("k".to_string(), "v".to_string())]),
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // The second namespace gets its table first, so that a drop that picks the first table of
    // the warehouse picks the wrong one.
    let mut in_second = test_creation(warehouse_id, second_namespace, "same");
    in_second.doc = Some("second".to_string());
    in_second.location = "s3://bucket/path/second/same".parse().unwrap();
    let mut in_first = test_creation(warehouse_id, first_namespace, "same");
    in_first.doc = Some("first".to_string());
    in_first.location = "s3://bucket/path/first/same".parse().unwrap();
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let second_info = create_generic_table_in(in_second, &mut t).await.unwrap();
    let first_info = create_generic_table_in(in_first, &mut t).await.unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let mut versions = Vec::new();
    for (namespace_id, info, doc) in [
        (first_namespace, &first_info, "first"),
        (second_namespace, &second_info, "second"),
    ] {
        let by_name = load_generic_table_in(warehouse_id, namespace_id, "same", &mut t)
            .await
            .unwrap();
        assert_eq!(by_name.generic_table_id, info.generic_table_id);
        assert_eq!(by_name.doc.as_deref(), Some(doc));
        versions.push(by_name.namespace_version);
        let by_id =
            Backend::load_generic_table_by_id(warehouse_id, info.generic_table_id, t.transaction())
                .await
                .unwrap();
        assert_eq!(by_id.generic_table_id, info.generic_table_id);
        assert_eq!(by_id.doc.as_deref(), Some(doc));
    }
    assert_ne!(
        versions[0], versions[1],
        "each table shows its own namespace version"
    );
    let (listed, _) = list_generic_tables_in(
        warehouse_id,
        first_namespace,
        &NamespaceIdent::new("unused".to_string()),
        None,
        None,
        &mut t,
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].generic_table_id, first_info.generic_table_id);
    drop(t);

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let dropped = drop_generic_table_in(warehouse_id, first_namespace, "same", &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(dropped, first_info.generic_table_id);

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    assert!(
        load_generic_table_in(warehouse_id, second_namespace, "same", &mut t)
            .await
            .is_ok()
    );
    let err = load_generic_table_in(warehouse_id, first_namespace, "same", &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, LoadGenericTableError::GenericTableNotFound(_)),
        "{err:?}"
    );
}

/// The generic tables of a deactivated warehouse are not found, not listed, and not dropped.
#[sqlx::test]
async fn test_generic_tables_of_a_deactivated_warehouse_are_not_found(pool: TestPool) {
    use lakekeeper::api::management::v1::warehouse::WarehouseStatus;

    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_generic_table_in(test_creation(warehouse_id, namespace_id, "t"), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = load_generic_table_in(warehouse_id, namespace_id, "t", &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, LoadGenericTableError::GenericTableNotFound(_)),
        "{err:?}"
    );
    let (listed, _) = list_generic_tables_in(
        warehouse_id,
        namespace_id,
        &NamespaceIdent::new("unused".to_string()),
        None,
        None,
        &mut t,
    )
    .await
    .unwrap();
    assert!(listed.is_empty());
    drop(t);
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = drop_generic_table_in(warehouse_id, namespace_id, "t", &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, DropGenericTableError::GenericTableNotFound(_)),
        "{err:?}"
    );
}

/// Two generic tables created at overlapping locations at once: the second create waits for the
/// first and then finds the location taken.
#[sqlx::test]
async fn test_concurrent_creates_at_overlapping_locations_conflict(pool: TestPool) {
    migrate(&pool).await;
    let (_state, pool, warehouse_id, namespace_id) = setup(pool).await;

    let mut first = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    create_generic_table_in(
        test_creation(warehouse_id, namespace_id, "parent"),
        &mut first,
    )
    .await
    .unwrap();

    let second = tokio::spawn({
        let pool = pool.clone();
        async move {
            let mut creation = test_creation(warehouse_id, namespace_id, "child");
            creation.location = "s3://bucket/path/parent/child".parse().unwrap();
            let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
                .await
                .unwrap();
            let result = create_generic_table_in(creation, &mut t).await;
            t.commit().await.unwrap();
            result
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!second.is_finished(), "the second create did not wait");

    first.commit().await.unwrap();
    let result = second.await.unwrap();
    assert!(
        matches!(
            result,
            Err(CreateGenericTableError::LocationAlreadyTaken(_))
        ),
        "{result:?}"
    );
}
