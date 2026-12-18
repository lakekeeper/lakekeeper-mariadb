//! Warehouse and project store behavior, on every backend.

use std::{collections::HashSet, sync::Arc};

use http::StatusCode;
use lakekeeper::{
    ProjectId, SecretId,
    api::{
        ErrorModel,
        iceberg::{types::PageToken, v1::PaginationQuery},
        management::v1::{DeleteWarehouseQuery, warehouse::TabularDeleteProfile},
    },
    service::{
        CatalogCreateWarehouseRequest, CatalogDeleteWarehouseError, CatalogRenameWarehouseError,
        CatalogStore as _, CatalogWarehouseOps as _, ManagedBy, ReadTransaction,
        UpdateWarehouseStorageProfileError, WarehouseFormatVersionPolicy, WarehouseStatus,
        WriteTransaction, authz::CatalogWarehouseAction, cache_invalidation::CacheKey,
        warehouse_cache::WAREHOUSE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    Backend, TestPool, change, change_log_head, committed_changes, delete_warehouse,
    initialize_namespace, initialize_warehouse, insert_statistics_history, memory_io_profile,
    migrate, test_state,
};

#[sqlx::test]
async fn test_get_warehouse_by_name(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    // A project of its own: the warehouse caches are shared by every test in the process.
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;

    let fetched_warehouse = Backend::get_warehouse_by_name(
        "TEST_WAREHOUSE",
        &Arc::new(project_id.clone()),
        WarehouseStatus::active(),
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(
        Some(warehouse_id),
        fetched_warehouse.map(|w| w.warehouse_id)
    );
    let spaced_warehouse = Backend::get_warehouse_by_name(
        "test_warehouse ",
        &Arc::new(project_id),
        WarehouseStatus::active(),
        state.clone(),
    )
    .await
    .unwrap();
    assert!(spaced_warehouse.is_none());
}

#[sqlx::test]
async fn test_managed_by_locks_spec(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // Default is self-managed: the guard allows mutation even without bypass.
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::ensure_warehouse_spec_mutable(
            warehouse_id,
            &CatalogWarehouseAction::Delete { force: false },
            false,
            t.transaction(),
        )
        .await
        .expect("self-managed warehouse spec is mutable by anyone");
        t.commit().await.unwrap();
    }

    // Mark the warehouse as managed by the instance.
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let wh = Backend::set_warehouse_managed_by(warehouse_id, ManagedBy::InstanceAdmin, &mut t)
            .await
            .unwrap();
        assert_eq!(wh.managed_by, ManagedBy::InstanceAdmin);
        t.commit().await.unwrap();
    }

    // The marker persists (fresh read, cache skipped).
    let fetched = Backend::get_warehouse_by_id_cache_aware(
        warehouse_id,
        WarehouseStatus::active_and_inactive(),
        lakekeeper::service::CachePolicy::Skip,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(fetched.managed_by, ManagedBy::InstanceAdmin);

    // A non-bypass caller is blocked with a 403 `WarehouseManaged`.
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let err = Backend::ensure_warehouse_spec_mutable(
            warehouse_id,
            &CatalogWarehouseAction::Delete { force: false },
            false,
            t.transaction(),
        )
        .await
        .expect_err("managed warehouse blocks non-bypass spec mutation");
        let model = ErrorModel::from(err);
        assert_eq!(model.code, StatusCode::FORBIDDEN.as_u16());
        assert_eq!(model.r#type, "WarehouseManaged");
        t.commit().await.unwrap();
    }

    // A bypass caller (instance admin / in-process) passes.
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::ensure_warehouse_spec_mutable(
            warehouse_id,
            &CatalogWarehouseAction::Delete { force: false },
            true,
            t.transaction(),
        )
        .await
        .expect("instance-admin bypass may mutate a managed warehouse");
        t.commit().await.unwrap();

        // A non-spec action (e.g. a read) is never locked, even on a managed
        // warehouse without bypass — the gate short-circuits on
        // `is_spec_mutation`.
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::ensure_warehouse_spec_mutable(
            warehouse_id,
            &CatalogWarehouseAction::GetMetadata,
            false,
            t.transaction(),
        )
        .await
        .expect("non-spec actions are not subject to the managed-by lock");
        t.commit().await.unwrap();
    }

    // Clearing the marker restores normal mutability (recovery path).
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let wh = Backend::set_warehouse_managed_by(warehouse_id, ManagedBy::SelfManaged, &mut t)
            .await
            .unwrap();
        assert_eq!(wh.managed_by, ManagedBy::SelfManaged);
        t.commit().await.unwrap();
    }
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::ensure_warehouse_spec_mutable(
            warehouse_id,
            &CatalogWarehouseAction::Delete { force: false },
            false,
            t.transaction(),
        )
        .await
        .expect("cleared warehouse is mutable again");
        t.commit().await.unwrap();
    }
}

#[sqlx::test]
async fn test_list_projects(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let project_id_1 = Arc::new(ProjectId::from(uuid::Uuid::new_v4()));
    initialize_warehouse(state.clone(), None, Some(&project_id_1), None, true).await;

    let mut trx = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let projects = Backend::list_projects(None, trx.transaction())
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.project_id)
        .collect::<Vec<_>>();
    trx.commit().await.unwrap();
    assert_eq!(projects.len(), 1);
    assert!(projects.contains(&project_id_1));

    let project_id_2 = Arc::new(ProjectId::from(uuid::Uuid::new_v4()));
    initialize_warehouse(state.clone(), None, Some(&project_id_2), None, true).await;

    let mut trx = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    let projects = Backend::list_projects(None, trx.transaction())
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.project_id)
        .collect::<Vec<_>>();
    trx.commit().await.unwrap();
    assert_eq!(projects.len(), 2);
    assert!(projects.contains(&project_id_1));
    assert!(projects.contains(&project_id_2));
    let mut trx = ReadTransaction::<Backend>::begin(state).await.unwrap();

    let projects = Backend::list_projects(
        Some(HashSet::from_iter(vec![(*project_id_1).clone()])),
        trx.transaction(),
    )
    .await
    .unwrap()
    .into_iter()
    .map(|p| p.project_id)
    .collect::<Vec<_>>();
    trx.commit().await.unwrap();

    assert_eq!(projects.len(), 1);
    assert!(projects.contains(&project_id_1));
}

#[sqlx::test]
async fn test_list_warehouses(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id_1) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let warehouses = Backend::list_warehouses(&project_id, None, state)
        .await
        .unwrap();
    assert_eq!(warehouses.len(), 1);
    // Check ids
    assert!(warehouses.iter().any(|w| w.warehouse_id == warehouse_id_1));
}

#[sqlx::test]
async fn test_list_warehouses_active_filter(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id_1) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;

    // Rename warehouse 1
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::rename_warehouse(warehouse_id_1, "new_name", &mut transaction)
        .await
        .unwrap();
    Backend::set_warehouse_status(warehouse_id_1, WarehouseStatus::Inactive, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    // Create warehouse 2
    let (_, warehouse_id_2) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, false).await;

    // Assert active whs
    let warehouses = Backend::list_warehouses(
        &project_id,
        Some(vec![WarehouseStatus::Active, WarehouseStatus::Inactive]),
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(warehouses.len(), 2);
    assert!(warehouses.iter().any(|w| w.warehouse_id == warehouse_id_1));
    assert!(warehouses.iter().any(|w| w.warehouse_id == warehouse_id_2));

    // Assert only active whs

    let warehouses = Backend::list_warehouses(&project_id, None, state)
        .await
        .unwrap();
    assert_eq!(warehouses.len(), 1);
    assert!(warehouses.iter().any(|w| w.warehouse_id == warehouse_id_2));
}

#[sqlx::test]
async fn test_rename_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::rename_warehouse(warehouse_id, "new_name", &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let warehouse = Backend::get_warehouse_by_id(warehouse_id, WarehouseStatus::active(), state)
        .await
        .unwrap();
    assert_eq!(warehouse.unwrap().name, "new_name");
}

/// Renaming or changing the storage of an inactive warehouse is not found.
#[sqlx::test]
async fn test_changes_to_an_inactive_warehouse_are_not_found(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let error = Backend::rename_warehouse(warehouse_id, "new_name", &mut transaction)
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        CatalogRenameWarehouseError::WarehouseIdNotFound(_)
    ));
    transaction.rollback().await.unwrap();

    let mut transaction = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let error =
        Backend::update_storage_profile(warehouse_id, memory_io_profile(), None, &mut transaction)
            .await
            .unwrap_err();
    assert!(matches!(
        error,
        UpdateWarehouseStorageProfileError::WarehouseIdNotFound(_)
    ));
}

#[sqlx::test]
async fn test_rename_project(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::create_project(&project_id, "old_name".to_string(), t.transaction())
            .await
            .unwrap();
        t.commit().await.unwrap();
    }

    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::rename_project(&project_id, "new_name", t.transaction())
            .await
            .unwrap();
        t.commit().await.unwrap();
    }

    let mut read_transaction = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let project = Backend::get_project(&project_id, read_transaction.transaction())
        .await
        .unwrap();
    assert_eq!(project.unwrap().name, "new_name");
}

#[sqlx::test]
async fn test_same_project_id(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(&project_id, "old_name".to_string(), t.transaction())
        .await
        .unwrap();
    let err = Backend::create_project(&project_id, "other_name".to_string(), t.transaction())
        .await
        .unwrap_err();
    assert_eq!(err.error.code, StatusCode::CONFLICT);
    t.commit().await.unwrap();
}

#[sqlx::test]
async fn test_cannot_drop_protected_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_warehouse_protected(warehouse_id, true, &mut trx)
        .await
        .unwrap();
    let e = delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: false },
        trx.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        e,
        CatalogDeleteWarehouseError::WarehouseProtected(_)
    ));
    Backend::set_warehouse_protected(warehouse_id, false, &mut trx)
        .await
        .unwrap();
    delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: false },
        trx.transaction(),
    )
    .await
    .unwrap();

    trx.commit().await.unwrap();
}

#[sqlx::test]
async fn test_can_force_drop_protected_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_warehouse_protected(warehouse_id, true, &mut trx)
        .await
        .unwrap();
    delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: true },
        trx.transaction(),
    )
    .await
    .unwrap();

    trx.commit().await.unwrap();
}

#[sqlx::test]
async fn test_warehouse_statistics_pagination(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    for i in 0..10 {
        insert_statistics_history(&mut t, warehouse_id, i).await;
    }
    t.commit().await.unwrap();

    let stats = Backend::get_warehouse_stats(
        warehouse_id,
        PaginationQuery {
            page_size: None,
            page_token: PageToken::NotSpecified,
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(stats.stats.len(), 11);

    let stats = Backend::get_warehouse_stats(
        warehouse_id,
        PaginationQuery {
            page_size: Some(3),
            page_token: PageToken::NotSpecified,
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(stats.stats.len(), 3);
    assert!(stats.next_page_token.is_some());

    let stats = Backend::get_warehouse_stats(
        warehouse_id,
        PaginationQuery {
            page_size: Some(5),
            page_token: stats.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(stats.stats.len(), 5);
    assert!(stats.next_page_token.is_some());

    let stats = Backend::get_warehouse_stats(
        warehouse_id,
        PaginationQuery {
            page_size: Some(5),
            page_token: stats.next_page_token.into(),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(stats.stats.len(), 3);
    assert!(stats.next_page_token.is_some());

    // last page is empty
    let stats = Backend::get_warehouse_stats(
        warehouse_id,
        PaginationQuery {
            page_size: Some(5),
            page_token: stats.next_page_token.into(),
        },
        state,
    )
    .await
    .unwrap();

    assert_eq!(stats.stats.len(), 0);
    assert!(stats.next_page_token.is_none());
}

/// The delete reports the secret of the row it removed, so the caller cleans up
/// the right credential. Sourced from the DELETE's own RETURNING rather than a
/// prior read, which a concurrent credential rotation could invalidate.
#[sqlx::test]
async fn test_delete_warehouse_reports_the_deleted_rows_secret(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, without_secret) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;

    let secret_id = SecretId::from(uuid::Uuid::now_v7());
    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let with_secret = Backend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name(format!("secret-owner-{}", uuid::Uuid::now_v7()))
            .storage_profile(memory_io_profile())
            .storage_secret_id(Some(secret_id))
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut trx,
    )
    .await
    .unwrap();

    assert_eq!(
        Backend::delete_warehouse(
            with_secret.warehouse_id,
            DeleteWarehouseQuery { force: false },
            &mut trx,
        )
        .await
        .unwrap(),
        Some(secret_id)
    );
    // A warehouse without a credential reports nothing to clean up.
    assert_eq!(
        Backend::delete_warehouse(
            without_secret,
            DeleteWarehouseQuery { force: false },
            &mut trx,
        )
        .await
        .unwrap(),
        None
    );
    trx.commit().await.unwrap();
}

/// Every warehouse write records the cache keys it changes: the warehouse, the name it
/// had, and the storage secret it replaced or removed.
#[sqlx::test]
async fn warehouse_writes_record_their_cache_keys(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let id = warehouse_id.to_string();
    let name = |name: &str| {
        CacheKey::WarehouseName {
            project_id: project_id.clone(),
            name: name.to_string(),
        }
        .encode()
    };
    let first_secret = SecretId::from(uuid::Uuid::now_v7());
    let second_secret = SecretId::from(uuid::Uuid::now_v7());
    let begin = || WriteTransaction::<Backend>::begin(state.clone());
    let mut logged = Vec::new();

    let mut t = begin().await.unwrap();
    let created = Backend::create_warehouse(
        &project_id,
        CatalogCreateWarehouseRequest::builder()
            .warehouse_name("second".to_string())
            .storage_profile(memory_io_profile())
            .delete_profile(TabularDeleteProfile::Hard {})
            .build(),
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::rename_warehouse(warehouse_id, "renamed", &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_warehouse_protected(warehouse_id, true, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_warehouse_managed_by(warehouse_id, ManagedBy::InstanceAdmin, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_warehouse_deletion_profile(warehouse_id, &TabularDeleteProfile::Hard {}, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_warehouse_format_version_policy(
        warehouse_id,
        &WarehouseFormatVersionPolicy::default(),
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::set_warehouse_status(warehouse_id, WarehouseStatus::Active, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    let first = Backend::update_storage_profile(
        warehouse_id,
        memory_io_profile(),
        Some(first_secret),
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    let second = Backend::update_storage_profile(
        warehouse_id,
        memory_io_profile(),
        Some(second_secret),
        &mut t,
    )
    .await
    .unwrap();
    logged.push(committed_changes(t, &pool).await);

    let mut t = begin().await.unwrap();
    Backend::delete_warehouse(warehouse_id, DeleteWarehouseQuery { force: true }, &mut t)
        .await
        .unwrap();
    logged.push(committed_changes(t, &pool).await);

    assert_eq!(
        (first.previous_secret_id, second.previous_secret_id),
        (None, Some(first_secret))
    );
    let warehouse_only = vec![change("warehouse", &[&id])];
    assert_eq!(
        logged,
        vec![
            vec![change("warehouse", &[&created.warehouse_id.to_string()])],
            vec![change("warehouse", &[&id, &name("test_warehouse")])],
            warehouse_only.clone(),
            warehouse_only.clone(),
            warehouse_only.clone(),
            warehouse_only.clone(),
            warehouse_only.clone(),
            warehouse_only.clone(),
            warehouse_only.clone(),
            vec![
                change("warehouse", &[&id]),
                change("secret", &[&first_secret.to_string()]),
            ],
            vec![
                change("warehouse", &[&id, &name("renamed")]),
                change("secret", &[&second_secret.to_string()]),
            ],
        ]
    );
}

/// Committing a write evicts the changed warehouse from this instance's cache; a rollback
/// records nothing and keeps the cached entry.
#[sqlx::test]
async fn committed_writes_evict_locally_and_rolled_back_writes_do_not(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let warm = || async {
        Backend::get_warehouse_by_id(warehouse_id, WarehouseStatus::active(), state.clone())
            .await
            .unwrap()
            .unwrap();
        WAREHOUSE_CACHE.get(&warehouse_id).await.is_some()
    };

    assert!(warm().await);
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::rename_warehouse(warehouse_id, "rolled-back", &mut t)
        .await
        .unwrap();
    let before = change_log_head(&pool).await;
    t.rollback().await.unwrap();
    let after = change_log_head(&pool).await;
    let cached_after_rollback = WAREHOUSE_CACHE.get(&warehouse_id).await.is_some();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::rename_warehouse(warehouse_id, "committed", &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(
        (
            after - before,
            cached_after_rollback,
            WAREHOUSE_CACHE.get(&warehouse_id).await.is_some()
        ),
        (0, true, false)
    );
}

#[sqlx::test]
async fn test_delete_warehouse_with_namespace_is_not_empty(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    initialize_namespace(
        state.clone(),
        warehouse_id,
        &iceberg::NamespaceIdent::new("ns".to_string()),
        None,
    )
    .await;

    let mut trx = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let err = delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: false },
        trx.transaction(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, CatalogDeleteWarehouseError::WarehouseNotEmpty(_)),
        "{err:?}"
    );
}

#[sqlx::test]
async fn test_delete_non_existing_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::from(uuid::Uuid::new_v4());
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project_id), None, true).await;
    let mut trx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: false },
        trx.transaction(),
    )
    .await
    .unwrap();
    let e = delete_warehouse(
        warehouse_id,
        DeleteWarehouseQuery { force: false },
        trx.transaction(),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        e,
        CatalogDeleteWarehouseError::WarehouseIdNotFound(_)
    ));
}

// ── create_roles `OnRoleConflict::UpdateMetadata` semantics ────────────
