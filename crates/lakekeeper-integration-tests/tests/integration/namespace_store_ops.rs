//! Namespaces through the catalog store, on every backend.

use std::{collections::HashMap, str::FromStr};

use iceberg::{TableIdent, spec::ViewMetadata};
use lakekeeper::{
    WarehouseId,
    api::iceberg::{
        types::PageToken,
        v1::{namespace::NamespaceDropFlags, tables::LoadTableFilters},
    },
    service::{
        CachePolicy, CatalogCreateNamespaceError, CatalogGenericTableOps as _,
        CatalogMoveNamespaceError, CatalogNamespaceDropError, CatalogNamespaceOps, CatalogStore,
        CatalogTableOps as _, CatalogTabularOps as _, CatalogViewOps as _, CreateNamespaceRequest,
        GenericTableCreation, GenericTableFormat, GenericTableId, ListNamespacesQuery,
        MovedNamespace, NamespaceId, NamespaceIdent, NamespaceWithParent, ReadTransaction,
        TabularId, Transaction as _, ViewId, WriteTransaction,
        cache_invalidation::CacheKey,
        namespace_cache::{IDENT_TO_ID_CACHE, NAMESPACE_CACHE},
    },
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, initialize_namespace, initialize_table, initialize_warehouse,
    migrate, set_warehouse_status, test_state, view_request,
};
use lakekeeper_io::Location;
use uuid::Uuid;

#[sqlx::test]
async fn test_namespace_lifecycle(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
    let properties = HashMap::from_iter(vec![
        ("key1".to_string(), "value1".to_string()),
        ("key2".to_string(), "value2".to_string()),
        ("key3".to_string(), "value3".to_string()),
    ]);

    let namespace_info = initialize_namespace(
        state.clone(),
        warehouse_id,
        &namespace,
        Some(properties.clone()),
    )
    .await;

    let namespace_hierarchy_by_name = Backend::get_namespace_cache_aware(
        warehouse_id,
        &namespace,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist");
    assert_eq!(
        namespace_hierarchy_by_name.root(),
        &namespace_hierarchy_by_name.namespace
    );
    assert_eq!(namespace_hierarchy_by_name.depth(), 0);
    assert_eq!(*namespace_hierarchy_by_name.version(), 0);
    assert_eq!(namespace_hierarchy_by_name.parent(), None);
    assert_eq!(namespace_hierarchy_by_name.namespace.parent, None);
    let namespace_id = namespace_hierarchy_by_name.namespace_id();

    assert_eq!(&namespace_hierarchy_by_name.namespace, &namespace_info);

    let namespace_hierarchy_by_id = Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist");

    assert_eq!(namespace_hierarchy_by_id, namespace_hierarchy_by_name);

    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let _response = Backend::get_namespace_cache_aware(
        warehouse_id,
        &namespace,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist");

    let response = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
            page_size: None,
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap()
    .namespaces
    .into_hashmap();

    assert_eq!(response.len(), 1);
    assert_eq!(response[&namespace_id].namespace_ident(), &namespace);

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let updates = HashMap::from_iter(vec![
        ("key2".to_string(), "updated_value".to_string()),
        ("new_key".to_string(), "new_value".to_string()),
    ]);
    let outcome = Backend::update_namespace_properties(
        warehouse_id,
        namespace_id,
        &updates,
        &["key1".to_string(), "missing_key".to_string()],
        &mut transaction,
    )
    .await
    .unwrap();

    transaction.commit().await.unwrap();

    let new_props = HashMap::from_iter(vec![
        ("key2".to_string(), "updated_value".to_string()),
        ("key3".to_string(), "value3".to_string()),
        ("new_key".to_string(), "new_value".to_string()),
    ]);
    assert_eq!(outcome.previous_properties, Some(properties.clone()));
    assert_eq!(outcome.namespace.properties(), Some(&new_props));

    let response = Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist");
    assert_eq!(response.properties().unwrap(), &new_props);

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .expect("Error dropping namespace");
}

/// A namespace created without properties stores JSON `null`, which an update treats as
/// empty. A key in both `updates` and `removals` is removed first, then set.
#[sqlx::test]
async fn test_update_namespace_properties_without_stored_properties(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let outcome = Backend::update_namespace_properties(
        warehouse_id,
        namespace_id,
        &HashMap::from([("a".to_string(), "1".to_string())]),
        &["a".to_string()],
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(outcome.previous_properties, None);
    assert_eq!(
        outcome.namespace.properties(),
        Some(&HashMap::from([("a".to_string(), "1".to_string())]))
    );
}

#[sqlx::test]
async fn test_pagination(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
    let properties = Some(HashMap::from_iter(vec![
        ("key1".to_string(), "value1".to_string()),
        ("key2".to_string(), "value2".to_string()),
    ]));

    let namespace_info_1 =
        initialize_namespace(state.clone(), warehouse_id, &namespace, properties.clone()).await;

    let namespace = NamespaceIdent::from_vec(vec!["test2".to_string()]).unwrap();
    let properties = Some(HashMap::from_iter(vec![
        ("key1".to_string(), "value1".to_string()),
        ("key2".to_string(), "value2".to_string()),
    ]));
    let namespace_info_2 =
        initialize_namespace(state.clone(), warehouse_id, &namespace, properties.clone()).await;
    let namespace = NamespaceIdent::from_vec(vec!["test3".to_string()]).unwrap();
    let properties = Some(HashMap::from_iter(vec![
        ("key1".to_string(), "value1".to_string()),
        ("key2".to_string(), "value2".to_string()),
    ]));
    let namespace_info_3 =
        initialize_namespace(state.clone(), warehouse_id, &namespace, properties.clone()).await;

    let mut t = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let namespaces = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
            page_size: Some(1),
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        t.committed_reads(),
    )
    .await
    .unwrap()
    .namespaces;
    let next_page_token = namespaces.next_token().map(ToString::to_string);
    assert_eq!(namespaces.len(), 1);
    let namespaces = namespaces.into_hashmap();
    assert_eq!(
        namespaces[&namespace_info_1.namespace_id()].namespace_ident(),
        namespace_info_1.namespace_ident()
    );
    assert!(!namespaces[&namespace_info_1.namespace_id()].is_protected());
    // Root namespaces should have no parents
    assert!(namespaces[&namespace_info_1.namespace_id()].is_root());

    let mut t = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let namespaces = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: next_page_token.map_or(
                lakekeeper::api::iceberg::v1::PageToken::Empty,
                lakekeeper::api::iceberg::v1::PageToken::Present,
            ),
            page_size: Some(2),
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        t.committed_reads(),
    )
    .await
    .unwrap()
    .namespaces;
    let next_page_token = namespaces.next_token().map(ToString::to_string);
    assert_eq!(namespaces.len(), 2);
    assert!(next_page_token.is_some());
    let namespaces = namespaces.into_hashmap();

    assert_eq!(
        namespaces[&namespace_info_2.namespace_id()].namespace_ident(),
        namespace_info_2.namespace_ident()
    );
    assert!(!namespaces[&namespace_info_2.namespace_id()].is_protected());
    assert!(namespaces[&namespace_info_2.namespace_id()].is_root());
    assert_eq!(
        namespaces[&namespace_info_3.namespace_id()].namespace_ident(),
        namespace_info_3.namespace_ident()
    );
    assert!(!namespaces[&namespace_info_3.namespace_id()].is_protected());
    assert!(namespaces[&namespace_info_3.namespace_id()].is_root());

    // last page is empty
    let namespaces = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: next_page_token.map_or(
                lakekeeper::api::iceberg::v1::PageToken::Empty,
                lakekeeper::api::iceberg::v1::PageToken::Present,
            ),
            page_size: Some(3),
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        t.committed_reads(),
    )
    .await
    .unwrap()
    .namespaces;

    assert_eq!(namespaces.next_token(), None);
    assert_eq!(namespaces.into_hashmap(), HashMap::new());
}

#[sqlx::test]
async fn test_get_nested_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let parent_namespace_ident = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
    let parent_namespace: NamespaceWithParent =
        initialize_namespace(state.clone(), warehouse_id, &parent_namespace_ident, None).await;

    let child_namespace_ident =
        NamespaceIdent::from_vec(vec!["parent".to_string(), "child".to_string()]).unwrap();
    let child_namespace =
        initialize_namespace(state.clone(), warehouse_id, &child_namespace_ident, None).await;

    let result = Backend::get_namespace_cache_aware(
        warehouse_id,
        &child_namespace_ident,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist");
    assert_eq!(&result.namespace, &child_namespace);
    assert_eq!(result.depth(), 1);
    assert_eq!(result.root(), &parent_namespace);
    assert_eq!(result.parents.len(), 1);
    assert_eq!(&result.parents[0], &parent_namespace);
}

#[sqlx::test]
async fn test_get_nonexistent_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let result = Backend::get_namespace_cache_aware(
        warehouse_id,
        NamespaceId::new_random(),
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(result, None);
}

#[sqlx::test]
async fn test_drop_nonexistent_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::drop_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        result,
        CatalogNamespaceDropError::NamespaceNotFound(_)
    ));
}

#[sqlx::test]
async fn test_cannot_drop_nonempty_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let staged = false;
    let table = initialize_table(warehouse_id, state.clone(), staged, None, None, None).await;

    let namespace_id = Backend::get_namespace_cache_aware(
        warehouse_id,
        Into::<NamespaceIdent>::into(table.namespace),
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist")
    .namespace_id();
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        result,
        CatalogNamespaceDropError::NamespaceNotEmpty(_)
    ));
}

// Regression test: a namespace containing only soft-deleted tabulars (pending
// expiration) must not be droppable non-recursively.  Before the fix the
// non-recursive guard checked only active tabulars, so the FK CASCADE on
// namespace deletion would hard-delete the soft-deleted rows and orphan their
// expiration tasks.
#[sqlx::test]
async fn test_cannot_drop_namespace_with_soft_deleted_tabulars(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let staged = false;
    let table = initialize_table(warehouse_id, state.clone(), staged, None, None, None).await;

    let namespace_id = Backend::get_namespace_cache_aware(
        warehouse_id,
        Into::<NamespaceIdent>::into(table.namespace.clone()),
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist")
    .namespace_id();

    // Soft-delete the table — it stays in the tabular table with deleted_at set.
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::mark_tabular_as_deleted(
        warehouse_id,
        TabularId::Table(table.table_id),
        false,
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // Non-recursive drop must fail: the namespace still contains a soft-deleted tabular.
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(result, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
        "expected NamespaceNotEmpty, got {result:?}"
    );
}

// Non-recursive drop must fail when the namespace contains a generic table.
// Exercises the `entity_type IN ('table', 'view', 'generic-table')` branch in
// the drop_namespace SQL.
#[sqlx::test]
async fn test_cannot_drop_namespace_with_generic_tables(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let ns_ident = NamespaceIdent::from_vec(vec![format!("ns_{}", uuid::Uuid::now_v7())]).unwrap();
    let ns = initialize_namespace(state.clone(), warehouse_id, &ns_ident, None).await;
    let namespace_id = ns.namespace_id();

    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_generic_table(
        GenericTableCreation {
            generic_table_id: GenericTableId::from(uuid::Uuid::now_v7()),
            namespace_id,
            warehouse_id,
            name: "gt".to_string(),
            format: GenericTableFormat::Unknown("lance".to_string()),
            location: lakekeeper_io::Location::from_str(&format!(
                "memory://test/{warehouse_id}/gt"
            ))
            .unwrap(),
            doc: None,
            schema: None,
            statistics: None,
            properties: HashMap::default(),
        },
        trx.transaction(),
    )
    .await
    .unwrap();
    trx.commit().await.unwrap();

    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags::default(),
        &mut trx,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(result, CatalogNamespaceDropError::NamespaceNotEmpty(_)),
        "expected NamespaceNotEmpty for namespace with generic-table child, got {result:?}"
    );
}

// Recursive drop must succeed and surface the generic table as a child.
#[sqlx::test]
async fn test_can_recursive_drop_namespace_with_generic_tables(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let ns_ident = NamespaceIdent::from_vec(vec![format!("ns_{}", uuid::Uuid::now_v7())]).unwrap();
    let ns = initialize_namespace(state.clone(), warehouse_id, &ns_ident, None).await;
    let namespace_id = ns.namespace_id();

    let gt_id = GenericTableId::from(uuid::Uuid::now_v7());
    let gt_name = "gt-recursive";
    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_generic_table(
        GenericTableCreation {
            generic_table_id: gt_id,
            namespace_id,
            warehouse_id,
            name: gt_name.to_string(),
            format: GenericTableFormat::Unknown("lance".to_string()),
            location: lakekeeper_io::Location::from_str(&format!(
                "memory://test/{warehouse_id}/{gt_id}"
            ))
            .unwrap(),
            doc: None,
            schema: None,
            statistics: None,
            properties: HashMap::default(),
        },
        trx.transaction(),
    )
    .await
    .unwrap();
    trx.commit().await.unwrap();

    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let drop_info = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut trx,
    )
    .await
    .unwrap();

    assert_eq!(drop_info.child_namespaces.len(), 0);
    assert_eq!(drop_info.child_tables.len(), 1);
    let (child_id, _, child_ident) = &drop_info.child_tables[0];
    assert_eq!(*child_id, TabularId::GenericTable(gt_id));
    assert_eq!(child_ident.name, gt_name);
    trx.commit().await.unwrap();
}

#[sqlx::test]
async fn test_can_recursive_drop_nonempty_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let staged = false;
    let table = initialize_table(warehouse_id, state.clone(), staged, None, None, None).await;

    let namespace_id = Backend::get_namespace_cache_aware(
        warehouse_id,
        Into::<NamespaceIdent>::into(table.namespace),
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("Namespace should exist")
    .namespace_id();

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let drop_info = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap();

    assert_eq!(drop_info.child_namespaces.len(), 0);
    assert_eq!(drop_info.child_tables.len(), 1);
    assert_eq!(drop_info.open_tasks.len(), 0);
    let r0 = &drop_info.child_tables[0];
    assert_eq!(r0.0, TabularId::Table(table.table_id));
    assert_eq!(r0.2, table.table_ident);

    transaction.commit().await.unwrap();

    let mut transaction = <Backend as CatalogStore>::Transaction::begin_read(state.clone())
        .await
        .unwrap();
    let tables = Backend::load_tables(
        warehouse_id,
        [table.table_id].into_iter(),
        true,
        &LoadTableFilters::default(),
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(tables.len(), 0);
}

/// Creates a view in `namespace_id` whose versions all use `default_namespace`.
async fn create_view_with_default_namespace(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    name: &str,
    default_namespace: &NamespaceIdent,
) -> ViewId {
    let location = Location::from_str(&format!("s3://my_bucket/{name}")).unwrap();
    let mut request = serde_json::to_value(view_request(None, &location)).unwrap();
    for version in request["versions"].as_array_mut().unwrap() {
        version["default-namespace"] = serde_json::json!(default_namespace.clone().inner());
    }
    let request: ViewMetadata = serde_json::from_value(request).unwrap();
    let metadata_location =
        Location::from_str(&format!("{location}/metadata/{}.gz.json", Uuid::now_v7())).unwrap();

    let state = test_state(pool);
    let namespaces = Backend::get_namespaces_by_id(warehouse_id, &[namespace_id], state.clone())
        .await
        .unwrap();
    let view_ident = TableIdent {
        namespace: namespaces[&namespace_id].namespace_ident().clone(),
        name: name.to_string(),
    };
    let mut transaction = WriteTransaction::<Backend>::begin(state).await.unwrap();
    Backend::create_view(
        warehouse_id,
        namespace_id,
        &view_ident,
        &request,
        &metadata_location,
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    ViewId::from(request.uuid())
}

/// The stored default namespace of each of the view's versions, by version id.
async fn stored_default_namespace_ids(pool: &TestPool, view_id: ViewId) -> Vec<Option<Uuid>> {
    #[cfg(not(lakekeeper_test_mariadb))]
    return sqlx::query_scalar(
        "SELECT default_namespace_id FROM view_version WHERE view_id = $1 ORDER BY version_id",
    )
    .bind(*view_id)
    .fetch_all(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query_scalar::<_, Option<String>>(
        "SELECT CAST(default_namespace_id AS CHAR) FROM view_version \
         WHERE view_id = ? ORDER BY version_id",
    )
    .bind(*view_id)
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|id| id.map(|id| Uuid::parse_str(&id).unwrap()))
    .collect()
}

#[sqlx::test]
async fn test_can_recursive_drop_namespace_holding_a_view_that_defaults_to_it(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let view_id =
        create_view_with_default_namespace(&pool, warehouse_id, namespace_id, "v", &namespace)
            .await;
    assert_eq!(
        stored_default_namespace_ids(&pool, view_id).await,
        vec![Some(*namespace_id); 2]
    );

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let drop_info = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(
        drop_info
            .child_tables
            .iter()
            .map(|(id, _, _)| *id)
            .collect::<Vec<_>>(),
        vec![TabularId::View(view_id)]
    );
    assert_eq!(
        stored_default_namespace_ids(&pool, view_id).await,
        Vec::<Option<Uuid>>::new()
    );
}

#[sqlx::test]
async fn test_dropping_a_namespace_clears_it_as_the_default_of_views_elsewhere(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let dropped = NamespaceIdent::from_vec(vec!["dropped".to_string()]).unwrap();
    let dropped_id = initialize_namespace(state.clone(), warehouse_id, &dropped, None)
        .await
        .namespace_id();
    let child = NamespaceIdent::from_vec(vec!["dropped".to_string(), "child".to_string()]).unwrap();
    let child_id = initialize_namespace(state.clone(), warehouse_id, &child, None)
        .await
        .namespace_id();
    let kept = NamespaceIdent::from_vec(vec!["kept".to_string()]).unwrap();
    let kept_id = initialize_namespace(state.clone(), warehouse_id, &kept, None)
        .await
        .namespace_id();
    let view_id =
        create_view_with_default_namespace(&pool, warehouse_id, kept_id, "v", &child).await;
    assert_eq!(
        stored_default_namespace_ids(&pool, view_id).await,
        vec![Some(*child_id); 2]
    );

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::drop_namespace(
        warehouse_id,
        dropped_id,
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(
        stored_default_namespace_ids(&pool, view_id).await,
        vec![None; 2]
    );
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let view = Backend::load_view(warehouse_id, view_id, false, transaction.transaction())
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(
        view.metadata
            .versions()
            .map(|v| v.default_namespace().clone().inner())
            .collect::<Vec<_>>(),
        vec![Vec::<String>::new(); 2]
    );
}

/// Versions written before default namespaces were resolved within the view's warehouse
/// can point at a namespace of another warehouse.
#[sqlx::test]
async fn test_dropping_a_namespace_clears_it_as_the_default_of_views_in_other_warehouses(
    pool: TestPool,
) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let dropped = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let dropped_id = initialize_namespace(state.clone(), warehouse_id, &dropped, None)
        .await
        .namespace_id();

    let other_project = lakekeeper::ProjectId::from(Uuid::now_v7());
    let (_, other_warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
    let other_id = initialize_namespace(state.clone(), other_warehouse_id, &dropped, None)
        .await
        .namespace_id();
    let view_id =
        create_view_with_default_namespace(&pool, other_warehouse_id, other_id, "v", &dropped)
            .await;
    set_view_default_namespace(&pool, *view_id, *dropped_id).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::drop_namespace(
        warehouse_id,
        dropped_id,
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(
        stored_default_namespace_ids(&pool, view_id).await,
        vec![None; 2]
    );
}

#[sqlx::test]
async fn test_cannot_drop_namespace_with_sub_namespaces(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let namespace =
        NamespaceIdent::from_vec(vec!["test".to_string(), "test2".to_string()]).unwrap();
    let response2 = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::drop_namespace(
        warehouse_id,
        response.namespace_id(),
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        result,
        CatalogNamespaceDropError::NamespaceNotEmpty(_)
    ));

    Backend::drop_namespace(
        warehouse_id,
        response2.namespace_id(),
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap();

    Backend::drop_namespace(
        warehouse_id,
        response.namespace_id(),
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap();
}

#[sqlx::test]
async fn test_can_recursive_drop_namespace_with_sub_namespaces(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let namespace =
        NamespaceIdent::from_vec(vec!["test".to_string(), "test2".to_string()]).unwrap();
    let _ = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let drop_info = Backend::drop_namespace(
        warehouse_id,
        response.namespace_id(),
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap();

    assert_eq!(drop_info.child_namespaces.len(), 1);
    assert_eq!(drop_info.child_tables.len(), 0);
    assert_eq!(drop_info.open_tasks.len(), 0);

    transaction.commit().await.unwrap();

    let mut transaction = <Backend as CatalogStore>::Transaction::begin_read(state.clone())
        .await
        .unwrap();
    let ns = Backend::list_namespaces_impl(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(100),
            parent: None,
            return_uuids: true,
            return_protection_status: false,
        },
        transaction.transaction(),
    )
    .await
    .unwrap()
    .namespaces;
    transaction.commit().await.unwrap();

    assert_eq!(ns.len(), 0);
}

#[sqlx::test]
async fn test_drop_namespace_returns_locations_of_dropped_namespaces(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let location = |path: &str| format!("s3://bucket/wh/{path}");
    let create = async |path: &[&str], location: Option<String>| {
        let properties = location.map(|l| HashMap::from([("location".to_string(), l)]));
        let namespace = NamespaceIdent::from_strs(path).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &namespace, properties)
            .await
            .namespace_id()
    };
    let parent = create(&["p"], Some(location("p"))).await;
    let child = create(&["p", "c"], Some(location("p/c"))).await;
    create(&["p", "no-location"], None).await;
    create(&["sibling"], Some(location("sibling"))).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let drop_info = Backend::drop_namespace(
        warehouse_id,
        parent,
        NamespaceDropFlags {
            force: false,
            purge: true,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let mut locations = drop_info
        .namespace_locations
        .into_iter()
        .map(|(id, location)| (location.to_string(), id))
        .collect::<Vec<_>>();
    locations.sort_by(|(a, _), (b, _)| a.cmp(b));
    assert_eq!(
        locations,
        vec![(location("p"), parent), (location("p/c"), child)]
    );
}

#[sqlx::test]
async fn test_case_insensitive_but_preserve_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace_1 = NamespaceIdent::from_vec(vec!["Test".to_string()]).unwrap();
    let namespace_2 = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let response = Backend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace_1.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // Check that the namespace is created with the correct case
    assert_eq!(response.namespace_ident(), &namespace_1);

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let response = Backend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace_2.clone(),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .unwrap_err();

    assert!(matches!(
        response,
        CatalogCreateNamespaceError::NamespaceAlreadyExists(_)
    ));
}

#[sqlx::test]
async fn test_cannot_drop_protected_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    assert_eq!(*response.version(), 0);

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let protected_response = Backend::set_namespace_protected(
        warehouse_id,
        response.namespace_id(),
        true,
        &mut transaction,
    )
    .await
    .unwrap();
    assert_eq!(*protected_response.version(), 1);

    let result = Backend::drop_namespace(
        warehouse_id,
        response.namespace_id(),
        NamespaceDropFlags::default(),
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        result,
        CatalogNamespaceDropError::NamespaceProtected(_)
    ));
}

#[sqlx::test]
async fn test_can_force_drop_protected_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let response = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    Backend::set_namespace_protected(
        warehouse_id,
        response.namespace_id(),
        true,
        &mut transaction,
    )
    .await
    .unwrap();

    let result = Backend::drop_namespace(
        warehouse_id,
        response.namespace_id(),
        NamespaceDropFlags {
            force: true,
            purge: false,
            recursive: false,
        },
        &mut transaction,
    )
    .await
    .unwrap();

    assert!(result.child_namespaces.is_empty());
    assert!(result.child_tables.is_empty());
    assert!(result.open_tasks.is_empty());
}

#[sqlx::test]
async fn test_can_recursive_force_drop_nonempty_protected_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let outer_namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let response = initialize_namespace(state.clone(), warehouse_id, &outer_namespace, None).await;
    let namespace_id = response.namespace_id();

    let namespace =
        NamespaceIdent::from_vec(vec!["test".to_string(), "test2".to_string()]).unwrap();
    let _ = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    Backend::set_namespace_protected(warehouse_id, namespace_id, true, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        err,
        CatalogNamespaceDropError::NamespaceProtected(_)
    ));

    let drop_info = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: true,
            recursive: true,
            purge: false,
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(drop_info.child_namespaces.len(), 1);
    assert_eq!(drop_info.child_tables.len(), 0);
    assert_eq!(drop_info.open_tasks.len(), 0);
}

#[sqlx::test]
async fn test_can_recursive_force_drop_namespace_with_protected_table(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let outer_namespace = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();

    let response = initialize_namespace(state.clone(), warehouse_id, &outer_namespace, None).await;
    let namespace_id = response.namespace_id();
    let tab = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(outer_namespace),
        None,
        None,
    )
    .await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_tabular_protected(
        warehouse_id,
        TabularId::Table(tab.table_id),
        true,
        transaction.transaction(),
    )
    .await
    .unwrap();

    let err = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: false,
            purge: false,
            recursive: true,
        },
        &mut transaction,
    )
    .await
    .unwrap_err();

    assert!(matches!(
        err,
        CatalogNamespaceDropError::ChildTabularProtected(_)
    ));

    let drop_info = Backend::drop_namespace(
        warehouse_id,
        namespace_id,
        NamespaceDropFlags {
            force: true,
            recursive: true,
            purge: false,
        },
        &mut transaction,
    )
    .await
    .unwrap();

    assert_eq!(drop_info.child_namespaces.len(), 0);
    assert_eq!(drop_info.child_tables.len(), 1);
    assert_eq!(drop_info.open_tasks.len(), 0);

    transaction.commit().await.unwrap();
}

#[sqlx::test]
async fn test_list_namespaces_with_hierarchy(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // Create a hierarchy: root, root.child, root.child.grandchild
    let root = NamespaceIdent::from_vec(vec!["root".to_string()]).unwrap();
    let root_ns = initialize_namespace(state.clone(), warehouse_id, &root, None).await;

    let child = NamespaceIdent::from_vec(vec!["root".to_string(), "child".to_string()]).unwrap();
    let child_ns = initialize_namespace(state.clone(), warehouse_id, &child, None).await;

    let grandchild = NamespaceIdent::from_vec(vec![
        "root".to_string(),
        "child".to_string(),
        "grandchild".to_string(),
    ])
    .unwrap();
    let grandchild_ns = initialize_namespace(state.clone(), warehouse_id, &grandchild, None).await;

    // List all root namespaces (no parent filter)
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // Should only return root namespace
    assert_eq!(result.parent_namespaces.len(), 1);
    let result = result.namespaces;
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    let root_hierarchy = &result_map[&root_ns.namespace_id()];
    assert_eq!(root_hierarchy.namespace_ident(), &root);
    assert!(root_hierarchy.is_root());

    // List children of root
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: Some(root.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // Should return child with root as parent
    assert_eq!(result.parent_namespaces.len(), 2);
    let result = result.namespaces;
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    let child_hierarchy = &result_map[&child_ns.namespace_id()];
    assert_eq!(child_hierarchy.namespace_ident(), &child);
    assert!(!child_hierarchy.is_root());

    // List children of root.child
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: Some(child.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // Should return grandchild with full hierarchy
    assert_eq!(result.parent_namespaces.len(), 3);
    let result = result.namespaces;
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    let grandchild_hierarchy = &result_map[&grandchild_ns.namespace_id()];
    assert_eq!(grandchild_hierarchy.namespace_ident(), &grandchild);
    assert!(!grandchild_hierarchy.is_root());
}

#[sqlx::test]
async fn test_list_namespaces_multiple_hierarchies(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // Create multiple root namespaces with children
    // Root A with child A.1
    let root_a = NamespaceIdent::from_vec(vec!["a".to_string()]).unwrap();
    let root_a_ns = initialize_namespace(state.clone(), warehouse_id, &root_a, None).await;

    let child_a1 = NamespaceIdent::from_vec(vec!["a".to_string(), "1".to_string()]).unwrap();
    let child_a1_ns = initialize_namespace(state.clone(), warehouse_id, &child_a1, None).await;

    // Root B with child B.1
    let root_b = NamespaceIdent::from_vec(vec!["b".to_string()]).unwrap();
    let root_b_ns = initialize_namespace(state.clone(), warehouse_id, &root_b, None).await;

    let child_b1 = NamespaceIdent::from_vec(vec!["b".to_string(), "1".to_string()]).unwrap();
    let child_b1_ns = initialize_namespace(state.clone(), warehouse_id, &child_b1, None).await;

    // List all root namespaces
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // Should return both roots, both with no parents
    assert_eq!(result.parent_namespaces.len(), 2);
    let result = result.namespaces;
    assert_eq!(result.len(), 2);
    let result_map = result.into_hashmap();

    assert!(result_map[&root_a_ns.namespace_id()].is_root());
    assert!(result_map[&root_b_ns.namespace_id()].is_root());

    // List children of root A
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: Some(root_a.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // Should only return A.1 with correct parent
    assert_eq!(result.parent_namespaces.len(), 2);
    let result = result.namespaces;
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    let a1_hierarchy = &result_map[&child_a1_ns.namespace_id()];
    assert_eq!(
        a1_hierarchy.parent.unwrap(),
        (root_a_ns.namespace_id(), root_a_ns.version())
    );

    // List children of root B
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: Some(root_b.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // Should only return B.1 with correct parent
    assert_eq!(result.parent_namespaces.len(), 2);
    let result = result.namespaces;
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    let b1_hierarchy = &result_map[&child_b1_ns.namespace_id()];
    assert_eq!(
        b1_hierarchy.parent.unwrap(),
        (root_b_ns.namespace_id(), root_b_ns.version())
    );
}

#[sqlx::test]
async fn test_list_namespaces_pagination_with_hierarchy(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // Create parent and multiple children
    let parent = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
    let parent_ns = initialize_namespace(state.clone(), warehouse_id, &parent, None).await;

    let child1 =
        NamespaceIdent::from_vec(vec!["parent".to_string(), "child1".to_string()]).unwrap();
    let child1_ns = initialize_namespace(state.clone(), warehouse_id, &child1, None).await;

    let child2 =
        NamespaceIdent::from_vec(vec!["parent".to_string(), "child2".to_string()]).unwrap();
    let child2_ns = initialize_namespace(state.clone(), warehouse_id, &child2, None).await;

    let child3 =
        NamespaceIdent::from_vec(vec!["parent".to_string(), "child3".to_string()]).unwrap();
    let child3_ns = initialize_namespace(state.clone(), warehouse_id, &child3, None).await;

    // List children with pagination (page_size = 2)
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(2),
            parent: Some(parent.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    // First page: 2 children
    assert_eq!(result.parent_namespaces.len(), 3);
    let result = result.namespaces;
    assert_eq!(result.len(), 2);
    let next_token = result.next_token().map(ToString::to_string);
    assert!(next_token.is_some());

    let result_map = result.into_hashmap();

    // All returned children should have parent hierarchy
    assert!(
        result_map.contains_key(&child1_ns.namespace_id())
            || result_map.contains_key(&child2_ns.namespace_id())
            || result_map.contains_key(&child3_ns.namespace_id())
    );

    for hierarchy in result_map.values() {
        assert_eq!(
            hierarchy.parent.unwrap(),
            (parent_ns.namespace_id(), parent_ns.version())
        );
    }

    // Get second page
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: next_token.map_or(PageToken::Empty, PageToken::Present),
            page_size: Some(2),
            parent: Some(parent.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap()
    .namespaces;

    // Second page: 1 child
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    // This child should also have parent hierarchy
    for hierarchy in result_map.values() {
        assert_eq!(
            hierarchy.parent.unwrap(),
            (parent_ns.namespace_id(), parent_ns.version())
        );
    }
}

#[sqlx::test]
async fn test_list_namespaces_deep_hierarchy(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // Create a 4-level deep hierarchy
    let level1 = NamespaceIdent::from_vec(vec!["level1".to_string()]).unwrap();
    let _level1_ns = initialize_namespace(state.clone(), warehouse_id, &level1, None).await;

    let level2 =
        NamespaceIdent::from_vec(vec!["level1".to_string(), "level2".to_string()]).unwrap();
    let _level2_ns = initialize_namespace(state.clone(), warehouse_id, &level2, None).await;

    let level3 = NamespaceIdent::from_vec(vec![
        "level1".to_string(),
        "level2".to_string(),
        "level3".to_string(),
    ])
    .unwrap();
    let _level3_ns = initialize_namespace(state.clone(), warehouse_id, &level3, None).await;

    let level4 = NamespaceIdent::from_vec(vec![
        "level1".to_string(),
        "level2".to_string(),
        "level3".to_string(),
        "level4".to_string(),
    ])
    .unwrap();
    let level4_ns = initialize_namespace(state.clone(), warehouse_id, &level4, None).await;

    // List at level 4 (deepest)
    let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: None,
            parent: Some(level3.clone()),
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.committed_reads(),
    )
    .await
    .unwrap();

    let parents = result.parent_namespaces;
    let result = result.namespaces;
    assert_eq!(result.len(), 1);
    let result_map = result.into_hashmap();

    let level4_hierarchy = &result_map[&level4_ns.namespace_id()];

    // Verify parent chain: level3 -> level2 -> level1
    assert_eq!(parents.len(), 4);
    let parent3 = parents
        .get(&level4_hierarchy.parent_namespaces_id().unwrap())
        .unwrap();
    assert_eq!(parent3.namespace_ident(), &level3);
    let parent2 = parents
        .get(&parent3.parent_namespaces_id().unwrap())
        .unwrap();
    assert_eq!(parent2.namespace_ident(), &level2);
    let parent1 = parents
        .get(&parent2.parent_namespaces_id().unwrap())
        .unwrap();
    assert_eq!(parent1.namespace_ident(), &level1);
    assert!(parent1.is_root());
}

#[sqlx::test]
async fn test_list_namespaces_preserves_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns_mixed = NamespaceIdent::from_vec(vec!["Analytics".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &ns_mixed, None).await;

    let mut transaction = <Backend as CatalogStore>::Transaction::begin_read(state.clone())
        .await
        .unwrap();

    let result = Backend::list_namespaces_impl(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(100),
            parent: None,
            return_uuids: false,
            return_protection_status: false,
        },
        transaction.transaction(),
    )
    .await
    .unwrap();

    assert_eq!(result.namespaces.len(), 1);
    let ns = result.namespaces.into_hashmap();
    let stored = ns.values().next().unwrap();
    assert_eq!(stored.namespace_ident(), &ns_mixed);
}

#[sqlx::test]
async fn test_get_namespace_case_insensitive_lookup(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns_mixed = NamespaceIdent::from_vec(vec!["Analytics".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &ns_mixed, None).await;

    // Lookup with different case should succeed
    let ns_upper = NamespaceIdent::from_vec(vec!["ANALYTICS".to_string()]).unwrap();
    let found = Backend::get_namespace_cache_aware(
        warehouse_id,
        &ns_upper,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap();
    assert!(
        found.is_some(),
        "Namespace should be found case-insensitively"
    );

    let ns_lower = NamespaceIdent::from_vec(vec!["analytics".to_string()]).unwrap();
    let found = Backend::get_namespace_cache_aware(
        warehouse_id,
        &ns_lower,
        CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap();
    assert!(
        found.is_some(),
        "Namespace should be found case-insensitively"
    );
}

/// Regression test: an ident-based lookup with a different case than stored
/// must not contaminate the id-cache. A subsequent id-based lookup must
/// return the canonical (stored) case, not whatever case the first caller
/// happened to use.
///
/// Without a proper fix, by-name lookups populate the cache with the
/// requester's case, and subsequent by-id lookups return that case — making
/// id-based lookups non-deterministic (depending on whoever populated the
/// cache first).
#[sqlx::test]
async fn test_id_lookup_returns_canonical_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let canonical_ident = NamespaceIdent::from_vec(vec!["Mixed_Case".to_string()]).unwrap();
    let ns = initialize_namespace(state.clone(), warehouse_id, &canonical_ident, None).await;
    let namespace_id = ns.namespace_id();

    // Caller A does an ident-based lookup with a different case.
    // This populates the cache.
    let upper_ident = NamespaceIdent::from_vec(vec!["MIXED_CASE".to_string()]).unwrap();
    let via_upper_ident = Backend::get_namespace_cache_aware(
        warehouse_id,
        &upper_ident,
        CachePolicy::Use,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("namespace should be found");
    // Response should carry the caller's requested case.
    assert_eq!(via_upper_ident.namespace_ident(), &upper_ident);

    // Caller B does an id-based lookup. The id has no case context, so the
    // canonical (stored) case must be returned — NOT whatever case caller A
    // used to populate the cache.
    let via_id = Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::Use,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("namespace should be found by id");
    assert_eq!(
        via_id.namespace_ident(),
        &canonical_ident,
        "id-based lookup must return canonical case, not the case from a prior ident-based caller"
    );
}

/// Cache hits must carry the current caller's case, not whichever case
/// populated the cache first. Two different-case lookups should each get
/// their own case back.
#[sqlx::test]
async fn test_cache_hit_returns_callers_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let canonical = NamespaceIdent::from_vec(vec!["CacheHit".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &canonical, None).await;

    // Caller A populates the cache with uppercase.
    let upper = NamespaceIdent::from_vec(vec!["CACHEHIT".to_string()]).unwrap();
    let a =
        Backend::get_namespace_cache_aware(warehouse_id, &upper, CachePolicy::Use, state.clone())
            .await
            .unwrap()
            .expect("found");
    assert_eq!(a.namespace_ident(), &upper);

    // Caller B looks up with lowercase. The cache entry exists (canonical-case id
    // cache entry + uppercase ident cache entry). Lowercase ident cache misses →
    // DB hit → populates lowercase ident cache. Response carries lowercase.
    let lower = NamespaceIdent::from_vec(vec!["cachehit".to_string()]).unwrap();
    let b =
        Backend::get_namespace_cache_aware(warehouse_id, &lower, CachePolicy::Use, state.clone())
            .await
            .unwrap()
            .expect("found");
    assert_eq!(b.namespace_ident(), &lower);

    // Caller C looks up with lowercase again. This time the ident cache hits.
    // The response still carries lowercase, not whatever case caller A used.
    let c =
        Backend::get_namespace_cache_aware(warehouse_id, &lower, CachePolicy::Use, state.clone())
            .await
            .unwrap()
            .expect("found");
    assert_eq!(c.namespace_ident(), &lower);
}

/// Multi-level lookup must return the caller's case for the leaf AND all
/// ancestor levels of the hierarchy.
#[sqlx::test]
async fn test_hierarchy_lookup_applies_case_to_all_levels(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns_root = NamespaceIdent::from_vec(vec!["Foo".to_string()]).unwrap();
    let ns_mid = NamespaceIdent::from_vec(vec!["Foo".to_string(), "Bar".to_string()]).unwrap();
    let ns_leaf = NamespaceIdent::from_vec(vec![
        "Foo".to_string(),
        "Bar".to_string(),
        "Baz".to_string(),
    ])
    .unwrap();
    initialize_namespace(state.clone(), warehouse_id, &ns_root, None).await;
    initialize_namespace(state.clone(), warehouse_id, &ns_mid, None).await;
    initialize_namespace(state.clone(), warehouse_id, &ns_leaf, None).await;

    // Lookup with all-uppercase case.
    let upper = NamespaceIdent::from_vec(vec![
        "FOO".to_string(),
        "BAR".to_string(),
        "BAZ".to_string(),
    ])
    .unwrap();
    let hier =
        Backend::get_namespace_cache_aware(warehouse_id, &upper, CachePolicy::Skip, state.clone())
            .await
            .unwrap()
            .expect("found");

    // Leaf carries caller's case.
    assert_eq!(hier.namespace_ident(), &upper);
    // Parents carry corresponding prefix in caller's case.
    assert_eq!(hier.parents.len(), 2);
    assert_eq!(
        hier.parents[0].namespace_ident(),
        &NamespaceIdent::from_vec(vec!["FOO".to_string(), "BAR".to_string()]).unwrap()
    );
    assert_eq!(
        hier.parents[1].namespace_ident(),
        &NamespaceIdent::from_vec(vec!["FOO".to_string()]).unwrap()
    );

    // Canonical ident (underneath the requested_ident overlay) is still the
    // stored case — internal code can access it if needed.
    assert_eq!(
        hier.namespace.canonical_ident(),
        &ns_leaf,
        "canonical_ident should remain the stored case"
    );
}

/// Batch ident lookup must apply caller's case to every returned namespace,
/// regardless of whether an individual entry came from cache or DB.
/// Every spelling a caller asks about gets its own row, all pointing at the same
/// namespace.
///
/// `requested_name` is how a caller maps an ident it asked about back to an id,
/// and the keys it builds from it are case-sensitive. Deduplicating the requested
/// arrays case-insensitively would leave one arbitrary spelling with a row and
/// the others with none, which reads downstream as "namespace not found".
#[sqlx::test]
async fn every_requested_spelling_maps_to_the_same_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let parent = NamespaceIdent::from_vec(vec!["Foo".to_string()]).unwrap();
    let child = NamespaceIdent::from_vec(vec!["Foo".to_string(), "Bar".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &parent, None).await;
    initialize_namespace(state.clone(), warehouse_id, &child, None).await;

    let upper = NamespaceIdent::from_vec(vec!["FOO".to_string(), "BAR".to_string()]).unwrap();
    let lower = NamespaceIdent::from_vec(vec!["foo".to_string(), "bar".to_string()]).unwrap();

    let rows =
        Backend::get_namespaces_by_ident_impl(warehouse_id, &[&upper, &lower], &mut state.clone())
            .await
            .unwrap();

    let ids_for = |ident: &NamespaceIdent| {
        rows.iter()
            .filter(|r| r.namespace_ident() == ident)
            .map(|r| r.namespace_id())
            .collect::<Vec<_>>()
    };
    let upper_ids = ids_for(&upper);
    let lower_ids = ids_for(&lower);

    assert_eq!(
        upper_ids.len(),
        1,
        "no row came back for the spelling {upper:?}: {rows:#?}"
    );
    assert_eq!(
        lower_ids.len(),
        1,
        "no row came back for the spelling {lower:?}: {rows:#?}"
    );
    assert_eq!(
        upper_ids, lower_ids,
        "two spellings of one namespace resolved to different ids"
    );
}

#[sqlx::test]
async fn test_batch_ident_lookup_applies_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns_a = NamespaceIdent::from_vec(vec!["Alpha".to_string()]).unwrap();
    let ns_b = NamespaceIdent::from_vec(vec!["Beta".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &ns_a, None).await;
    initialize_namespace(state.clone(), warehouse_id, &ns_b, None).await;

    // Pre-populate cache for ns_a via a single lookup.
    let _ =
        Backend::get_namespace_cache_aware(warehouse_id, &ns_a, CachePolicy::Use, state.clone())
            .await
            .unwrap();

    // Now batch-lookup with a DIFFERENT case — ns_a will cache-hit (and needs
    // the substitution callback), ns_b will cache-miss and go to DB.
    let upper_a = NamespaceIdent::from_vec(vec!["ALPHA".to_string()]).unwrap();
    let upper_b = NamespaceIdent::from_vec(vec!["BETA".to_string()]).unwrap();
    let results =
        Backend::get_namespaces_by_ident(warehouse_id, &[&upper_a, &upper_b], state.clone())
            .await
            .unwrap();

    // Both entries should carry the uppercase case the caller requested.
    let uppercase_idents: std::collections::HashSet<_> = results
        .values()
        .map(|ns| ns.namespace_ident().clone())
        .collect();
    assert!(
        uppercase_idents.contains(&upper_a),
        "ALPHA should be in results (cache-hit path), got: {uppercase_idents:?}"
    );
    assert!(
        uppercase_idents.contains(&upper_b),
        "BETA should be in results (DB path), got: {uppercase_idents:?}"
    );
}

/// After populating the cache with a specific case, subsequent lookups with
/// the *same* case hit without a DB call. Different-case lookups miss the
/// ident-cache, go to DB, and populate a separate ident-cache entry.
#[sqlx::test]
async fn test_canonical_lookup_hits_cache_after_creation(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let canonical = NamespaceIdent::from_vec(vec!["DualKey".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &canonical, None).await;

    // First lookup populates the cache with the canonical case
    // (both as ident cache key AND the id cache data).
    let first = Backend::get_namespace_cache_aware(
        warehouse_id,
        &canonical,
        CachePolicy::Use,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("found");
    assert_eq!(first.namespace_ident(), &canonical);

    // Second lookup with SAME case: cache hit path, same result.
    let second = Backend::get_namespace_cache_aware(
        warehouse_id,
        &canonical,
        CachePolicy::Use,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("found");
    assert_eq!(second.namespace_ident(), &canonical);

    // Third lookup with different case: response still correct (caller's case),
    // but this path went through DB first time → cache now has both entries.
    let other = NamespaceIdent::from_vec(vec!["dualkey".to_string()]).unwrap();
    let third =
        Backend::get_namespace_cache_aware(warehouse_id, &other, CachePolicy::Use, state.clone())
            .await
            .unwrap()
            .expect("found");
    assert_eq!(third.namespace_ident(), &other);
}

/// Reads through a transaction that may write leave the shared namespace caches cold: a
/// transaction can observe its own uncommitted writes. The contrast assertion proves the
/// cache is enabled.
#[sqlx::test]
async fn write_transaction_reads_do_not_warm_shared_cache(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["txn_no_warm_many".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let ident_key = (warehouse_id, vec!["txn_no_warm_many".to_string()]);
    NAMESPACE_CACHE.invalidate(&namespace_id).await;
    IDENT_TO_ID_CACHE.invalidate(&ident_key).await;

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let by_id = Backend::get_namespaces_by_id(warehouse_id, &[namespace_id], txn.transaction())
        .await
        .unwrap();
    let by_ident = Backend::get_namespaces_by_ident(warehouse_id, &[&namespace], txn.transaction())
        .await
        .unwrap();
    let cache_aware = Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::Skip,
        txn.transaction(),
    )
    .await
    .unwrap();
    let required = Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::RequireMinimumVersion(0),
        txn.transaction(),
    )
    .await
    .unwrap();
    let single = Backend::get_namespace(warehouse_id, namespace_id, txn.transaction())
        .await
        .unwrap();
    txn.rollback().await.unwrap();

    assert_eq!(
        (
            by_id.contains_key(&namespace_id),
            by_ident.contains_key(&namespace_id),
            cache_aware.is_some(),
            required.is_some(),
            single.is_some(),
        ),
        (true, true, true, true, true)
    );
    assert!(NAMESPACE_CACHE.get(&namespace_id).await.is_none());
    assert!(IDENT_TO_ID_CACHE.get(&ident_key).await.is_none());

    Backend::get_namespaces_by_id(warehouse_id, &[namespace_id], state.clone())
        .await
        .unwrap();
    assert!(NAMESPACE_CACHE.get(&namespace_id).await.is_some());
}

/// Reads through a read transaction see only committed data, so each of them warms the
/// shared namespace caches.
#[sqlx::test]
async fn read_transaction_reads_warm_shared_cache(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["txn_warm_read".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let ident_key = (warehouse_id, vec!["txn_warm_read".to_string()]);
    let evict = || async {
        NAMESPACE_CACHE.invalidate(&namespace_id).await;
        IDENT_TO_ID_CACHE.invalidate(&ident_key).await;
    };
    let cached = || async {
        (
            NAMESPACE_CACHE.get(&namespace_id).await.is_some(),
            IDENT_TO_ID_CACHE.get(&ident_key).await.is_some(),
        )
    };

    let mut txn = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let mut warmed = Vec::new();

    evict().await;
    Backend::get_namespaces_by_id(warehouse_id, &[namespace_id], txn.committed_reads())
        .await
        .unwrap();
    warmed.push(cached().await);

    evict().await;
    Backend::get_namespaces_by_ident(warehouse_id, &[&namespace], txn.committed_reads())
        .await
        .unwrap();
    warmed.push(cached().await);

    evict().await;
    Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::Skip,
        txn.committed_reads(),
    )
    .await
    .unwrap();
    warmed.push(cached().await);

    evict().await;
    Backend::get_namespace_cache_aware(
        warehouse_id,
        namespace_id,
        CachePolicy::RequireMinimumVersion(0),
        txn.committed_reads(),
    )
    .await
    .unwrap();
    warmed.push(cached().await);

    evict().await;
    Backend::get_namespace(warehouse_id, namespace_id, txn.committed_reads())
        .await
        .unwrap();
    warmed.push(cached().await);

    evict().await;
    Backend::list_namespaces(
        warehouse_id,
        &ListNamespacesQuery {
            page_token: lakekeeper::api::iceberg::v1::PageToken::NotSpecified,
            page_size: None,
            parent: None,
            return_uuids: true,
            return_protection_status: false,
        },
        txn.committed_reads(),
    )
    .await
    .unwrap();
    warmed.push(cached().await);
    txn.commit().await.unwrap();

    assert_eq!(warmed, vec![(true, true); 6]);
}

/// A transaction that changed a cached namespace and reads it again, through the
/// version-conflict refetch of the multi-get or a stale minimum version, leaves the
/// cached entry as it was: the change may still roll back.
#[sqlx::test]
async fn rereads_in_a_transaction_keep_the_cached_namespace(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let parent = NamespaceIdent::from_vec(vec!["txn_reread".to_string()]).unwrap();
    let parent_id = initialize_namespace(state.clone(), warehouse_id, &parent, None)
        .await
        .namespace_id();
    let child =
        NamespaceIdent::from_vec(vec!["txn_reread".to_string(), "child".to_string()]).unwrap();
    let child_id = initialize_namespace(state.clone(), warehouse_id, &child, None)
        .await
        .namespace_id();
    NAMESPACE_CACHE.invalidate(&child_id).await;
    Backend::get_namespaces_by_id(warehouse_id, &[parent_id], state.clone())
        .await
        .unwrap();
    let cached = NAMESPACE_CACHE.get(&parent_id).await.expect("cached");

    let mut txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    // A rename, as a move writes it: the parent and the paths beneath it.
    rename_first_segment(txn.transaction(), &[*parent_id, *child_id], "renamed").await;
    // The parent is cached, the child is not: the child's read returns the renamed
    // parent, which conflicts with the cached one and makes the multi-get read both again.
    Backend::get_namespaces_by_id(warehouse_id, &[parent_id, child_id], txn.transaction())
        .await
        .unwrap();
    Backend::get_namespace_cache_aware(
        warehouse_id,
        parent_id,
        CachePolicy::RequireMinimumVersion(*cached.version() + 1),
        txn.transaction(),
    )
    .await
    .unwrap();
    txn.rollback().await.unwrap();

    let after = NAMESPACE_CACHE.get(&parent_id).await.expect("still cached");
    assert_eq!(after.namespace_ident(), &parent);
    assert!(NAMESPACE_CACHE.get(&child_id).await.is_none());
}

/// Every namespace write records the cache keys it changes: the namespace, and the path a
/// move left. A drop records only its root, also when it drops children; a move to the
/// current path records nothing.
#[sqlx::test]
async fn namespace_writes_record_their_cache_keys(pool: TestPool) {
    migrate(&pool).await;

    use lakekeeper_integration_tests::{change, committed_changes};

    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let ident = |parts: &[&str]| {
        NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
    };
    let create = |parts: &'static [&'static str]| {
        let state = state.clone();
        async move {
            initialize_namespace(state, warehouse_id, &ident(parts), None)
                .await
                .namespace_id()
        }
    };
    let parent = create(&["parent"]).await;
    let child = create(&["parent", "child"]).await;
    let other = create(&["other"]).await;
    create(&["other", "sub"]).await;
    let begin = || WriteTransaction::<Backend>::begin(state.clone());
    let mut logged = Vec::new();

    let mut t = begin().await.unwrap();
    Backend::update_namespace_properties(
        warehouse_id,
        parent,
        &HashMap::from([("key".to_string(), "value".to_string())]),
        &[],
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_namespace_protected(warehouse_id, parent, true, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::move_namespace(
        warehouse_id,
        child,
        &ident(&["other", "child"]),
        false,
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::move_namespace(
        warehouse_id,
        child,
        &ident(&["other", "child"]),
        false,
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::drop_namespace(
        warehouse_id,
        other,
        NamespaceDropFlags {
            force: true,
            purge: false,
            recursive: true,
        },
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let previous_child = CacheKey::NamespaceIdent {
        warehouse_id,
        ident: ident(&["parent", "child"]),
    }
    .encode();
    assert_eq!(
        logged,
        vec![
            vec![change("namespace", &[&parent.to_string()])],
            vec![change("namespace", &[&parent.to_string()])],
            vec![change("namespace", &[&child.to_string(), &previous_child])],
            vec![],
            vec![change("namespace", &[&other.to_string()])],
        ]
    );
}

// ------------------------ create_namespace prefix casing ------------------------

/// The parent is matched under the case-insensitive collation, so a caller may spell ancestor
/// segments differently from how they are stored. What lands in the table must use the parent's
/// stored spelling: the namespace cache compares a child's path minus its leaf against its
/// parent's ident byte-wise, and a mismatch makes every later lookup of that row — and of its
/// whole subtree — miss the cache, reload the same bytes and fail identically.
#[sqlx::test]
async fn test_create_namespace_canonicalises_parent_casing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // The issue's own repro: parent stored `a/B`, child created as `a/b/c`.
    initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "B"]), None).await;
    let child =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "b", "c"]), None).await;

    assert_eq!(
        stored_path(&pool, child.namespace_id()).await,
        vec!["a".to_string(), "B".to_string(), "c".to_string()],
        "the ancestor segments must be stored with the parent's casing, not the caller's"
    );
    assert_eq!(
        child.canonical_ident(),
        &ident(&["a", "B", "c"]),
        "the canonical ident is what was stored"
    );
    assert_eq!(
        child.namespace_ident(),
        &ident(&["a", "B", "c"]),
        "create reports the stored path, not the requested one — no requested-case overlay, \
         matching `move_namespace`"
    );
    assert_eq!(
        child.parent_namespaces_id(),
        Some(
            get_namespace_ident(&pool, warehouse_id, &ident(&["a", "B"]))
                .await
                .into()
        ),
        "the parent id must still resolve to the stored parent row"
    );

    // The other direction: the caller upper-cases where the parent is stored lower-case.
    initialize_namespace(state.clone(), warehouse_id, &ident(&["d"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["d", "e"]), None).await;
    let reverse =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["d", "E", "f"]), None).await;
    assert_eq!(
        stored_path(&pool, reverse.namespace_id()).await,
        vec!["d".to_string(), "e".to_string(), "f".to_string()],
        "canonicalisation is not direction-specific"
    );

    // The leaf is the name the caller owns, so its casing is kept verbatim.
    let leaf = initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["a", "b", "CeE"]),
        None,
    )
    .await;
    assert_eq!(
        stored_path(&pool, leaf.namespace_id()).await,
        vec!["a".to_string(), "B".to_string(), "CeE".to_string()],
        "only the ancestors are rewritten; the leaf keeps the caller's casing"
    );
}

/// Discriminates against a fix that only canonicalises the immediate parent segment — which a
/// depth-2 test would pass. Every ancestor segment comes from the parent row, and the parent
/// row's own prefix is canonical by induction.
#[sqlx::test]
async fn test_create_namespace_canonicalises_every_ancestor_segment(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["x"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["x", "Y"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["x", "Y", "Z"]), None).await;

    // Every ancestor segment is spelled differently from how it is stored.
    let deep = initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["X", "y", "z", "leaf"]),
        None,
    )
    .await;

    assert_eq!(
        stored_path(&pool, deep.namespace_id()).await,
        vec![
            "x".to_string(),
            "Y".to_string(),
            "Z".to_string(),
            "leaf".to_string()
        ],
        "all ancestor segments must come from the parent row, not just the last one"
    );
}

/// The `None` arm: at the warehouse root there is no parent row to take a spelling from, so the
/// caller's casing is the stored casing. Guards against over-canonicalisation.
#[sqlx::test]
async fn test_create_namespace_at_warehouse_root_keeps_callers_casing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let root = initialize_namespace(state.clone(), warehouse_id, &ident(&["RootCase"]), None).await;

    assert_eq!(
        stored_path(&pool, root.namespace_id()).await,
        vec!["RootCase".to_string()]
    );
    assert_eq!(root.canonical_ident(), &ident(&["RootCase"]));
}

/// Canonicalising the prefix must not change collision behaviour: the unique index is over the
/// whole array under the case-insensitive collation, so a case-variant path still collides.
#[sqlx::test]
async fn test_create_namespace_rejects_case_variant_prefix_collision(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "B"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["a", "B", "C"]), None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: ident(&["a", "b", "c"]),
            properties: None,
        },
        transaction.transaction(),
    )
    .await
    .expect_err("a case-variant of an existing path must still collide");
    assert!(
        matches!(err, CatalogCreateNamespaceError::NamespaceAlreadyExists(_)),
        "unexpected error: {err:?}"
    );
}

// ------------------------------ move_namespace ------------------------------

fn ident(parts: &[&str]) -> NamespaceIdent {
    NamespaceIdent::from_vec(parts.iter().map(ToString::to_string).collect()).unwrap()
}

/// Run `move_namespace` in its own committed transaction.
async fn move_ns(
    state: &CatalogState,
    warehouse_id: WarehouseId,
    namespace_id: NamespaceId,
    destination: &NamespaceIdent,
    force: bool,
) -> std::result::Result<MovedNamespace, CatalogMoveNamespaceError> {
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::move_namespace(
        warehouse_id,
        namespace_id,
        destination,
        force,
        &mut transaction,
    )
    .await;
    if result.is_ok() {
        transaction.commit().await.unwrap();
    }
    result
}

/// Read a namespace's canonical stored path straight from the table, bypassing
/// every cache — the assertions must observe the DB, not a memoised view.
async fn stored_path(pool: &TestPool, namespace_id: NamespaceId) -> Vec<String> {
    #[cfg(not(lakekeeper_test_mariadb))]
    return sqlx::query_scalar("SELECT namespace_name FROM namespace WHERE namespace_id = $1")
        .bind(*namespace_id)
        .fetch_one(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    {
        let json: String = sqlx::query_scalar(
            "SELECT CAST(namespace_name AS CHAR) FROM namespace WHERE namespace_id = ?",
        )
        .bind(*namespace_id)
        .fetch_one(pool)
        .await
        .unwrap();
        serde_json::from_str(&json).unwrap()
    }
}

#[sqlx::test]
async fn test_move_namespace_to_warehouse_root(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    let child = initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["parent", "child"]),
        None,
    )
    .await;

    let moved = move_ns(
        &state,
        warehouse_id,
        child.namespace_id(),
        &ident(&["child"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(moved.namespace.canonical_ident(), &ident(&["child"]));
    assert_eq!(
        moved.namespace.parent, None,
        "moving to root clears the parent"
    );
    assert_eq!(
        stored_path(&pool, child.namespace_id()).await,
        vec!["child".to_string()]
    );
}

#[sqlx::test]
async fn test_move_namespace_under_new_parent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let old_parent =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["old"]), None).await;
    let new_parent =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["new"]), None).await;
    let child =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["old", "child"]), None).await;
    assert_eq!(
        child.parent_namespaces_id(),
        Some(old_parent.namespace_id())
    );

    let moved = move_ns(
        &state,
        warehouse_id,
        child.namespace_id(),
        &ident(&["new", "child"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(moved.namespace.canonical_ident(), &ident(&["new", "child"]));
    assert_eq!(
        moved.namespace.parent_namespaces_id(),
        Some(new_parent.namespace_id()),
        "the returned parent must be the destination parent"
    );

    // The pre-move identity drives cache eviction and the authorizer's tuple deletion.
    assert_eq!(moved.previous_ident, ident(&["old", "child"]));
    assert_eq!(moved.previous_parent, Some(old_parent.namespace_id()));
    assert!(!moved.is_noop());
    assert!(moved.changed_parent());
}

#[sqlx::test]
async fn test_move_namespace_renames_in_place(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let parent = initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    let child = initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["parent", "before"]),
        None,
    )
    .await;

    let moved = move_ns(
        &state,
        warehouse_id,
        child.namespace_id(),
        &ident(&["parent", "after"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(
        moved.namespace.canonical_ident(),
        &ident(&["parent", "after"])
    );
    assert_eq!(
        moved.namespace.parent_namespaces_id(),
        Some(parent.namespace_id()),
        "a rename keeps the parent"
    );
    assert_eq!(moved.previous_ident, ident(&["parent", "before"]));
    assert!(
        !moved.changed_parent(),
        "a rename must not report a parent change — the authorizer would rewrite tuples for nothing"
    );
    assert!(
        *moved.namespace.version() > *child.version(),
        "renaming must bump the version (got {} -> {})",
        *child.version(),
        *moved.namespace.version()
    );
}

#[sqlx::test]
async fn test_move_namespace_case_only_rename(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["casing"]), None).await;

    // The unique index collates case-insensitively, so this must NOT be reported as a
    // collision with the row being renamed.
    let moved = move_ns(
        &state,
        warehouse_id,
        ns.namespace_id(),
        &ident(&["CaSiNg"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(moved.namespace.canonical_ident(), &ident(&["CaSiNg"]));
    assert_eq!(
        stored_path(&pool, ns.namespace_id()).await,
        vec!["CaSiNg".to_string()],
        "the stored path must carry the new casing"
    );
    // The `set_updated_at_and_increment_version` trigger compares `namespace_name` under
    // the case-insensitive collation, so a case-only rename does not fire it. The UPDATE
    // sets both columns explicitly; without that, caches and the authz version fence would
    // never learn the path changed.
    assert!(
        *moved.namespace.version() > *ns.version(),
        "a case-only rename is a real rename and must bump the version"
    );
    assert!(
        moved.namespace.updated_at().is_some(),
        "a case-only rename must stamp updated_at"
    );
    assert!(!moved.is_noop());
}

/// The destination parent is matched case-insensitively, so a caller may spell ancestor
/// segments differently from how they are stored. What lands in the table must use the
/// parent's stored spelling: the namespace cache's `is_parent_ident` compares a child's
/// path minus its leaf against the parent's ident byte-wise, and a mismatch turns every
/// later by-id lookup of that namespace into a cache miss plus an eviction.
#[sqlx::test]
async fn test_move_namespace_canonicalises_parent_casing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    let movable =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["movable"]), None).await;

    // Caller spells the parent "PARENT"; the stored row is "parent".
    let moved = move_ns(
        &state,
        warehouse_id,
        movable.namespace_id(),
        &ident(&["PARENT", "child"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(
        stored_path(&pool, movable.namespace_id()).await,
        vec!["parent".to_string(), "child".to_string()],
        "the ancestor segments must be stored with the parent's casing, not the caller's"
    );
    assert_eq!(
        moved.namespace.canonical_ident(),
        &ident(&["parent", "child"]),
        "the returned ident must match what was stored"
    );
    // The leaf keeps the caller's casing — that is what a rename is for.
    let moved = move_ns(
        &state,
        warehouse_id,
        movable.namespace_id(),
        &ident(&["parent", "ChIlD"]),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        stored_path(&pool, movable.namespace_id()).await,
        vec!["parent".to_string(), "ChIlD".to_string()],
        "the leaf must keep the caller's casing"
    );
    assert_eq!(
        moved.namespace.parent_namespaces_id(),
        Some(
            get_namespace_ident(&pool, warehouse_id, &ident(&["parent"]))
                .await
                .into()
        ),
        "the parent id must still resolve"
    );
}

/// A destination that differs from the current path only in the casing of *ancestor*
/// segments names the path the row already has: the parent is matched case-insensitively, so
/// the caller's spelling of it carries no information. It must therefore be a no-op, not a
/// write — a redundant UPDATE would bump `version` and `updated_at` while `is_noop()` still
/// reported true, so the event that tells other replicas about the bump is suppressed.
///
/// Contrast `test_move_namespace_case_only_rename`: a case-only difference in the *leaf* is a
/// real rename, because the leaf is the name itself.
#[sqlx::test]
async fn test_move_namespace_ancestor_case_only_destination_is_noop(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    let child = initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["parent", "child"]),
        None,
    )
    .await;

    let moved = move_ns(
        &state,
        warehouse_id,
        child.namespace_id(),
        &ident(&["PARENT", "child"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(
        stored_path(&pool, child.namespace_id()).await,
        vec!["parent".to_string(), "child".to_string()],
        "the stored path must be untouched"
    );
    assert_eq!(
        *moved.namespace.version(),
        *child.version(),
        "an ancestor-case-only destination must not bump the version"
    );
    assert_eq!(
        moved.namespace.updated_at(),
        child.updated_at(),
        "nor stamp updated_at"
    );
    assert!(
        moved.is_noop(),
        "callers rely on is_noop() to skip event emission"
    );
    assert!(!moved.changed_parent());
}

/// Helper: the id of a namespace by its exact stored path.
async fn get_namespace_ident(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    ns: &NamespaceIdent,
) -> uuid::Uuid {
    #[cfg(not(lakekeeper_test_mariadb))]
    return sqlx::query_scalar(
        "SELECT namespace_id FROM namespace WHERE warehouse_id = $1 AND namespace_name = $2",
    )
    .bind(*warehouse_id)
    .bind(&ns.as_ref()[..])
    .fetch_one(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    {
        let id: String = sqlx::query_scalar(
            "SELECT CAST(namespace_id AS CHAR) FROM namespace \
             WHERE warehouse_id = ? AND namespace_path = JSON_COMPACT(?)",
        )
        .bind(*warehouse_id)
        .bind(serde_json::to_string(&ns.as_ref()[..]).unwrap())
        .fetch_one(pool)
        .await
        .unwrap();
        uuid::Uuid::parse_str(&id).unwrap()
    }
}

#[sqlx::test]
async fn test_move_namespace_has_children_probe_adversarial_names(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // The guard answers "has descendants" from the first row after the source in the
    // unique index. These names all sort immediately around `child_7` without being its
    // descendants, so a bound that is even slightly too wide reports children that do not
    // exist — and a case-variant descendant must still be caught.
    let seven = initialize_namespace(state.clone(), warehouse_id, &ident(&["child_7"]), None).await;
    for path in [vec!["child_7x"], vec!["child_7.a"], vec!["child_8"]] {
        initialize_namespace(state.clone(), warehouse_id, &ident(&path), None).await;
    }

    move_ns(
        &state,
        warehouse_id,
        seven.namespace_id(),
        &ident(&["moved_7"]),
        false,
    )
    .await
    .expect("child_7x, child_7.a and child_8 are siblings, not descendants of child_7");

    // A descendant differing only in case must still be caught: the index collates
    // case-insensitively, so it sorts inside the descendant range.
    let cased = initialize_namespace(state.clone(), warehouse_id, &ident(&["Parent"]), None).await;
    initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["Parent", "kid"]),
        None,
    )
    .await;
    let err = move_ns(
        &state,
        warehouse_id,
        cased.namespace_id(),
        &ident(&["Elsewhere"]),
        false,
    )
    .await
    .expect_err("a descendant must block the move regardless of casing");
    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
        "unexpected error: {err:?}"
    );

    // A leaf element above every sentinel candidate must not escape the range.
    let high = initialize_namespace(state.clone(), warehouse_id, &ident(&["high"]), None).await;
    initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["high", "\u{ffff}"]),
        None,
    )
    .await;
    let err = move_ns(
        &state,
        warehouse_id,
        high.namespace_id(),
        &ident(&["high_moved"]),
        false,
    )
    .await
    .expect_err("a U+FFFF descendant must block the move");
    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
        "unexpected error: {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_to_current_path_is_noop(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    let child = initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["parent", "child"]),
        None,
    )
    .await;

    // Retrying a completed move must succeed rather than collide with itself.
    let moved = move_ns(
        &state,
        warehouse_id,
        child.namespace_id(),
        &ident(&["parent", "child"]),
        false,
    )
    .await
    .unwrap();

    assert_eq!(
        moved.namespace.canonical_ident(),
        &ident(&["parent", "child"])
    );
    assert_eq!(
        *moved.namespace.version(),
        *child.version(),
        "a no-op must not bump the version"
    );
    assert!(
        moved.is_noop(),
        "callers rely on is_noop() to skip event emission and tuple rewrites"
    );
    assert!(!moved.changed_parent());
}

#[sqlx::test]
async fn test_move_namespace_noop_succeeds_even_with_children(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let parent = initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["parent", "child"]),
        None,
    )
    .await;

    // The no-op is answered before the has-children guard: nothing moves, so the
    // guard is irrelevant and a retry must still succeed.
    move_ns(
        &state,
        warehouse_id,
        parent.namespace_id(),
        &ident(&["parent"]),
        false,
    )
    .await
    .unwrap();
}

#[sqlx::test]
async fn test_move_namespace_rejects_existing_destination(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let source = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["b"]), None).await;

    let err = move_ns(
        &state,
        warehouse_id,
        source.namespace_id(),
        &ident(&["b"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceAlreadyExists(_)),
        "expected NamespaceAlreadyExists, got {err:?}"
    );
    assert_eq!(
        stored_path(&pool, source.namespace_id()).await,
        vec!["a".to_string()],
        "a rejected move must not have changed the source"
    );
}

#[sqlx::test]
async fn test_move_namespace_rejects_existing_destination_different_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let source = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["taken"]), None).await;

    // Distinct rows collate equal, so this is a genuine collision.
    let err = move_ns(
        &state,
        warehouse_id,
        source.namespace_id(),
        &ident(&["TAKEN"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceAlreadyExists(_)),
        "expected NamespaceAlreadyExists, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_rejects_namespace_with_children(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let parent = initialize_namespace(state.clone(), warehouse_id, &ident(&["parent"]), None).await;
    initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["parent", "child"]),
        None,
    )
    .await;

    let err = move_ns(
        &state,
        warehouse_id,
        parent.namespace_id(),
        &ident(&["moved"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
        "expected NamespaceHasChildren, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_rejects_namespace_with_grandchildren_only(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let root = initialize_namespace(state.clone(), warehouse_id, &ident(&["root"]), None).await;
    let mid =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["root", "mid"]), None).await;
    initialize_namespace(
        state.clone(),
        warehouse_id,
        &ident(&["root", "mid", "leaf"]),
        None,
    )
    .await;

    // Remove the intermediate namespace at the DB level. The public API does not produce
    // this state on purpose — a non-recursive `drop_namespace` refuses while a child
    // exists — though its unlocked emptiness guard can still race a concurrent move into
    // it. This is exactly why the guard tests for *any* descendant rather than direct
    // children only: with a direct-children-only predicate, `root` would move here and
    // silently strand `root.mid.leaf` under a path that no longer resolves.
    delete_namespace_row(&pool, *mid.namespace_id()).await;

    let err = move_ns(
        &state,
        warehouse_id,
        root.namespace_id(),
        &ident(&["moved"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceHasChildren(_)),
        "expected NamespaceHasChildren for a grandchild-only descendant, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_rejects_protected_without_force(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["prot"]), None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_namespace_protected(warehouse_id, ns.namespace_id(), true, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let err = move_ns(
        &state,
        warehouse_id,
        ns.namespace_id(),
        &ident(&["moved"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceProtected(_)),
        "expected NamespaceProtected, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_force_moves_protected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["prot"]), None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_namespace_protected(warehouse_id, ns.namespace_id(), true, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let moved = move_ns(
        &state,
        warehouse_id,
        ns.namespace_id(),
        &ident(&["moved"]),
        true,
    )
    .await
    .unwrap();

    assert_eq!(moved.namespace.canonical_ident(), &ident(&["moved"]));
    assert!(
        moved.namespace.is_protected(),
        "force moves the namespace but must not clear protection"
    );
}

#[sqlx::test]
async fn test_move_namespace_rejects_missing_destination_parent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;

    let err = move_ns(
        &state,
        warehouse_id,
        ns.namespace_id(),
        &ident(&["nonexistent", "a"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceNotFound(_)),
        "expected NamespaceNotFound for the destination parent, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_rejects_move_into_self(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let ns = initialize_namespace(state.clone(), warehouse_id, &ident(&["a"]), None).await;

    let err = move_ns(
        &state,
        warehouse_id,
        ns.namespace_id(),
        &ident(&["a", "a"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(
            err,
            CatalogMoveNamespaceError::NamespaceCannotMoveIntoSelf(_)
        ),
        "expected NamespaceCannotMoveIntoSelf, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_unknown_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let err = move_ns(
        &state,
        warehouse_id,
        NamespaceId::new_random(),
        &ident(&["a"]),
        false,
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceNotFound(_)),
        "expected NamespaceNotFound, got {err:?}"
    );
}

#[sqlx::test]
async fn test_move_namespace_cascades_tabular_namespace_name(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    initialize_namespace(state.clone(), warehouse_id, &ident(&["old"]), None).await;
    initialize_namespace(state.clone(), warehouse_id, &ident(&["new"]), None).await;
    let source =
        initialize_namespace(state.clone(), warehouse_id, &ident(&["old", "child"]), None).await;

    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(source.namespace_ident().clone()),
        None,
        Some("tbl".to_string()),
    )
    .await;

    move_ns(
        &state,
        warehouse_id,
        source.namespace_id(),
        &ident(&["new", "child"]),
        false,
    )
    .await
    .unwrap();

    // `tabular.tabular_namespace_name` is a denormalised copy of the namespace path
    // with an ON UPDATE CASCADE foreign key, so the single UPDATE above must have
    // repaired every contained tabular.
    let cascaded = tabular_namespace_name(&pool, *table.table_id).await;

    assert_eq!(
        cascaded,
        vec!["new".to_string(), "child".to_string()],
        "the contained table's denormalised namespace path must follow the move"
    );
}

/// Deletes the namespace row, leaving whatever sits beneath it.
async fn delete_namespace_row(pool: &TestPool, namespace_id: Uuid) {
    #[cfg(not(lakekeeper_test_mariadb))]
    {
        let mut transaction = pool.begin().await.unwrap();
        // The test setup refuses a write that records no cache change.
        sqlx::query("SET LOCAL lakekeeper_test.unrecorded_write = on")
            .execute(&mut *transaction)
            .await
            .unwrap();
        sqlx::query("DELETE FROM namespace WHERE namespace_id = $1")
            .bind(namespace_id)
            .execute(&mut *transaction)
            .await
            .unwrap();
        transaction.commit().await.unwrap();
    }
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query("DELETE FROM namespace WHERE namespace_id = ?")
        .bind(namespace_id)
        .execute(pool)
        .await
        .unwrap();
}

/// The denormalised namespace path stored with the tabular.
async fn tabular_namespace_name(pool: &TestPool, tabular_id: Uuid) -> Vec<String> {
    #[cfg(not(lakekeeper_test_mariadb))]
    return sqlx::query_scalar("SELECT tabular_namespace_name FROM tabular WHERE tabular_id = $1")
        .bind(tabular_id)
        .fetch_one(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    {
        let json: String = sqlx::query_scalar(
            "SELECT CAST(tabular_namespace_name AS CHAR) FROM tabular WHERE tabular_id = ?",
        )
        .bind(tabular_id)
        .fetch_one(pool)
        .await
        .unwrap();
        serde_json::from_str(&json).unwrap()
    }
}

/// Renames the first path segment of the namespaces, as a move writes it.
async fn rename_first_segment(
    #[cfg(not(lakekeeper_test_mariadb))] transaction: &mut sqlx::PgConnection,
    #[cfg(lakekeeper_test_mariadb)] transaction: &mut sqlx::MySqlConnection,
    namespace_ids: &[Uuid],
    name: &str,
) {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "UPDATE namespace SET namespace_name = ARRAY[$2] || namespace_name[2:] \
         WHERE namespace_id = ANY($1)",
    )
    .bind(namespace_ids)
    .bind(name)
    .execute(transaction)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    {
        let marks = vec!["?"; namespace_ids.len()].join(", ");
        let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE namespace SET namespace_name = JSON_REPLACE(namespace_name, '$[0]', ?) \
             WHERE namespace_id IN ({marks})"
        )))
        .bind(name);
        for id in namespace_ids {
            query = query.bind(*id);
        }
        query.execute(transaction).await.unwrap();
    }
}

/// Points every version of the view at the namespace as its default.
async fn set_view_default_namespace(pool: &TestPool, view_id: Uuid, namespace_id: Uuid) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "UPDATE view_version SET default_namespace_id = $1 WHERE view_id = $2";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "UPDATE view_version SET default_namespace_id = ? WHERE view_id = ?";
    sqlx::query(statement)
        .bind(namespace_id)
        .bind(view_id)
        .execute(pool)
        .await
        .unwrap();
}

/// Guards the approximation in `is_same_namespace_path_ignoring_ascii_case` against the live
/// collation.
///
/// The helper decides whether a move re-parents a namespace, using ASCII case folding as a
/// stand-in for how the database compares namespace paths. The two need not agree in both
/// directions. When the database considers two paths equal and the helper does not, a move is
/// refused that could have been allowed: annoying, safe. The reverse is dangerous: if the helper
/// says "same" where the database says "different", the paths name different parents, and the
/// storage-layout guard would wave through a genuine re-parent and desync locations.
///
/// So the invariant is one-directional: helper-equal must imply collation-equal. A migration
/// that made the collation stricter breaks it here rather than silently weakening the guard.
///
/// The probe table copies its column type and collation from the real `namespace` table, so it
/// tracks the migration instead of restating it. All queries run on one connection because a
/// temporary table belongs to its connection.
#[sqlx::test]
async fn test_namespace_path_comparison_is_no_looser_than_the_collation(pool: TestPool) {
    use lakekeeper::service::is_same_namespace_path_ignoring_ascii_case;

    migrate(&pool).await;
    let mut conn = pool.acquire().await.unwrap();

    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "CREATE TEMP TABLE collation_probe AS
         SELECT 0::int AS i, namespace_name AS a, namespace_name AS b
         FROM namespace LIMIT 0",
    )
    .execute(&mut *conn)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        "CREATE TEMPORARY TABLE collation_probe AS
         SELECT 0 AS i, namespace_path AS a, namespace_path AS b
         FROM namespace LIMIT 0",
    )
    .execute(&mut *conn)
    .await
    .unwrap();

    // Straddling the boundary on purpose: plain case, non-ASCII case, accents, a ligature,
    // ignorable characters, sharp s, dotless i, prefix-similar names, differing depth.
    let pairs: Vec<(Vec<String>, Vec<String>)> = vec![
        (vec!["parent".into()], vec!["PARENT".into()]),
        (vec!["a".into(), "b".into()], vec!["A".into(), "B".into()]),
        (vec!["ärger".into()], vec!["ÄRGER".into()]),
        (vec!["türkçe".into()], vec!["TÜRKÇE".into()]),
        (vec!["straße".into()], vec!["STRASSE".into()]),
        (vec!["straße".into()], vec!["STRAßE".into()]),
        (vec!["resume".into()], vec!["résumé".into()]),
        (vec!["ﬁle".into()], vec!["file".into()]),
        (vec!["a\u{200d}b".into()], vec!["ab".into()]),
        (vec!["sun\u{ad}day".into()], vec!["sunday".into()]),
        (vec!["ıstanbul".into()], vec!["Istanbul".into()]),
        (vec!["child_7".into()], vec!["child_7x".into()]),
        (vec!["a".into()], vec!["a".into(), "b".into()]),
    ];

    for (i, (left, right)) in pairs.iter().enumerate() {
        #[cfg(not(lakekeeper_test_mariadb))]
        sqlx::query("INSERT INTO collation_probe (i, a, b) VALUES ($1, $2, $3)")
            .bind(i32::try_from(i).unwrap())
            .bind(left)
            .bind(right)
            .execute(&mut *conn)
            .await
            .unwrap();
        #[cfg(lakekeeper_test_mariadb)]
        sqlx::query("INSERT INTO collation_probe (i, a, b) VALUES (?, ?, ?)")
            .bind(i32::try_from(i).unwrap())
            .bind(serde_json::to_string(left).unwrap())
            .bind(serde_json::to_string(right).unwrap())
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "SELECT i, (a = b) FROM collation_probe ORDER BY i";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "SELECT i, CAST(a = b AS SIGNED) = 1 FROM collation_probe ORDER BY i";
    let collation: Vec<(i32, bool)> = sqlx::query_as(statement)
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    assert_eq!(collation.len(), pairs.len(), "every pair must be probed");

    let mut looser = Vec::new();
    for (i, collation_same) in collation {
        let (left, right) = &pairs[usize::try_from(i).unwrap()];
        if is_same_namespace_path_ignoring_ascii_case(left, right) && !collation_same {
            looser.push(format!("{left:?} vs {right:?}"));
        }
    }

    assert!(
        looser.is_empty(),
        "is_same_namespace_path_ignoring_ascii_case is looser than the database collation for \
         these paths, so the storage-layout guard could miss a real re-parent:\n  {}",
        looser.join("\n  ")
    );
}

/// The namespaces of a deactivated warehouse are not found by a move or by a change of their
/// properties, while an active warehouse accepts both.
#[sqlx::test]
async fn namespaces_of_a_deactivated_warehouse_are_not_found(pool: TestPool) {
    use lakekeeper::{
        api::management::v1::warehouse::WarehouseStatus,
        service::CatalogUpdateNamespacePropertiesError,
    };

    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let ident = |name: &str| NamespaceIdent::from_vec(vec![name.to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &ident("a"), None)
        .await
        .namespace_id();
    let properties = HashMap::from([("k".to_string(), "v".to_string())]);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::update_namespace_properties(warehouse_id, namespace_id, &properties, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err =
        Backend::update_namespace_properties(warehouse_id, namespace_id, &properties, &[], &mut t)
            .await
            .unwrap_err();
    drop(t);
    assert!(
        matches!(
            err,
            CatalogUpdateNamespacePropertiesError::NamespaceNotFound(_)
        ),
        "{err:?}"
    );

    let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let err = Backend::move_namespace(warehouse_id, namespace_id, &ident("b"), false, &mut t)
        .await
        .unwrap_err();
    drop(t);
    assert!(
        matches!(err, CatalogMoveNamespaceError::NamespaceNotFound(_)),
        "{err:?}"
    );
}

/// Namespaces created at the same instant are each listed once when paging through them: the
/// id breaks the tie.
#[sqlx::test]
async fn test_list_namespaces_pages_through_equal_creation_times(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let mut created = std::collections::HashSet::new();
    for name in ["a", "b", "c", "d", "e"] {
        let ident = NamespaceIdent::from_vec(vec![name.to_string()]).unwrap();
        created.insert(
            initialize_namespace(state.clone(), warehouse_id, &ident, None)
                .await
                .namespace_id(),
        );
    }
    #[cfg(not(lakekeeper_test_mariadb))]
    let instant = chrono::Utc::now();
    #[cfg(lakekeeper_test_mariadb)]
    let instant = chrono::Utc::now().naive_utc();
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query("SET LOCAL lakekeeper_test.unrecorded_write = on")
        .execute(&mut **transaction.transaction())
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE namespace SET created_at = {} WHERE warehouse_id = {}",
        lakekeeper_integration_tests::BIND[0],
        lakekeeper_integration_tests::BIND[1]
    )))
    .bind(instant)
    .bind(*warehouse_id)
    .execute(&mut **transaction.transaction())
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let mut listed = Vec::new();
    let mut token = lakekeeper::api::iceberg::v1::PageToken::Empty;
    loop {
        let mut transaction = ReadTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let page = Backend::list_namespaces(
            warehouse_id,
            &ListNamespacesQuery {
                page_token: token,
                page_size: Some(2),
                parent: None,
                return_uuids: false,
                return_protection_status: false,
            },
            transaction.committed_reads(),
        )
        .await
        .unwrap()
        .namespaces;
        let next = page.next_token().map(ToString::to_string);
        listed.extend(page.into_hashmap().into_keys());
        match next {
            Some(next) => token = lakekeeper::api::iceberg::v1::PageToken::Present(next),
            None => break,
        }
    }
    assert_eq!(listed.len(), 5, "{listed:?}");
    assert_eq!(
        listed.into_iter().collect::<std::collections::HashSet<_>>(),
        created
    );
}
