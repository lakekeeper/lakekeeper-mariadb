//! Dropping, searching and listing tabulars, on every backend.

use iceberg::{NamespaceIdent, TableIdent};
use lakekeeper::{
    WarehouseId,
    api::{
        iceberg::v1::{PageToken, PaginationQuery},
        management::v1::warehouse::WarehouseStatus,
    },
    service::{
        CatalogTabularOps as _, ClearTabularDeletedAtError, DropTabularError, RenameTabularError,
        SetTabularProtectionError, TabularId, TabularListFlags, WriteTransaction,
    },
};
use lakekeeper_integration_tests::{
    Backend, InitializedTable, TestPool, clear_tabular_deleted_at, drop_tabular,
    get_tabular_infos_by_idents, get_tabular_infos_by_ids, initialize_namespace, initialize_table,
    initialize_warehouse, insert_unrelated_task, list_tabulars, mark_tabular_as_deleted, migrate,
    rename_tabular, set_tabular_protected, set_warehouse_status, test_state,
};
use uuid::Uuid;

async fn setup_test_tabular(pool: &TestPool, protected: bool) -> (WarehouseId, InitializedTable) {
    let state = test_state(pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
    if protected {
        let mut transaction = WriteTransaction::<Backend>::begin(state).await.unwrap();
        set_tabular_protected(
            warehouse_id,
            TabularId::Table(table.table_id),
            true,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
    }
    (warehouse_id, table)
}

async fn location_of(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    table: &InitializedTable,
) -> lakekeeper_io::Location {
    get_tabular_infos_by_ids(
        warehouse_id,
        &[table.table_id.into()],
        TabularListFlags::active(),
        pool,
    )
    .await
    .unwrap()[0]
        .location()
        .clone()
}

async fn drop_in_new_transaction(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    tabular_id: TabularId,
    force: bool,
) -> Result<lakekeeper_io::Location, DropTabularError> {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    drop_tabular(warehouse_id, tabular_id, force, &mut transaction).await
}

#[sqlx::test]
async fn undrop_refuses_running_and_stopping_expiration_tasks(pool: TestPool) {
    use lakekeeper::service::tasks::{
        ScheduleTaskMetadata, TaskEntity, TaskInput, TaskQueueName, WarehouseTaskEntityId,
    };
    use lakekeeper_integration_tests::{Conn, queue_task_batch, set_picked, setup_warehouse};

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let state = test_state(&pool);
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
    let id = TabularId::Table(table.table_id);
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    mark_tabular_as_deleted(warehouse_id, id, false, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let mut conn = Conn::new(&pool);
    for queue in ["soft_deletion", "tabular_expiration"] {
        let queued = queue_task_batch(
            &mut conn,
            &TaskQueueName::from(queue),
            vec![TaskInput {
                task_metadata: ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id: None,
                    entity: TaskEntity::EntityInWarehouse {
                        entity_id: WarehouseTaskEntityId::Table {
                            table_id: table.table_id,
                        },
                        entity_name: vec![table.table_ident.name.clone()],
                        warehouse_id,
                    },
                    scheduled_for: None,
                },
                payload: serde_json::json!({}),
            }],
        )
        .await
        .unwrap();
        assert_eq!(queued.len(), 1);
        for status in ["running", "should-stop"] {
            set_picked(&pool, queued[0].task_id, status, chrono::Utc::now()).await;
            let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
                .await
                .unwrap();
            let err = clear_tabular_deleted_at(&[id], warehouse_id, &mut transaction)
                .await
                .unwrap_err();
            drop(transaction);
            assert!(
                matches!(
                    err,
                    ClearTabularDeletedAtError::TabularHasRunningExpiration(_)
                ),
                "{queue}/{status}: {err:?}"
            );
            let stored = get_tabular_infos_by_ids(
                warehouse_id,
                &[id],
                TabularListFlags::only_deleted(),
                &pool,
            )
            .await
            .unwrap();
            assert_eq!(stored.len(), 1);
            assert_eq!(stored[0].tabular_id(), id);
        }
        lakekeeper_integration_tests::record_success(
            lakekeeper::service::tasks::TaskAttemptId {
                task_id: queued[0].task_id,
                attempt: 1,
            },
            &mut conn,
            None,
        )
        .await
        .unwrap();
    }
    let mut transaction = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let restored = clear_tabular_deleted_at(&[id], warehouse_id, &mut transaction)
        .await
        .unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].tabular_id(), id);
    transaction.commit().await.unwrap();
}

#[sqlx::test]
async fn test_drop_tabular_table_not_found_returns_404(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let error = drop_in_new_transaction(
        &pool,
        warehouse_id,
        TabularId::Table(Uuid::now_v7().into()),
        false,
    )
    .await
    .unwrap_err();

    assert!(matches!(error, DropTabularError::TabularNotFound(_)));
}

#[sqlx::test]
async fn test_drop_tabular_view_not_found_returns_404(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let error = drop_in_new_transaction(
        &pool,
        warehouse_id,
        TabularId::View(Uuid::now_v7().into()),
        false,
    )
    .await
    .unwrap_err();

    assert!(matches!(error, DropTabularError::TabularNotFound(_)));
}

#[sqlx::test]
async fn test_drop_tabular_protected_table_without_force_returns_protected_error(pool: TestPool) {
    migrate(&pool).await;
    let (warehouse_id, table) = setup_test_tabular(&pool, true).await;

    let error =
        drop_in_new_transaction(&pool, warehouse_id, TabularId::Table(table.table_id), false)
            .await
            .unwrap_err();

    assert!(matches!(
        error,
        DropTabularError::ProtectedTabularDeletionWithoutForce(_)
    ));
}

#[sqlx::test]
async fn test_drop_tabular_protected_table_with_force_succeeds(pool: TestPool) {
    migrate(&pool).await;
    let (warehouse_id, table) = setup_test_tabular(&pool, true).await;
    let location = location_of(&pool, warehouse_id, &table).await;

    let dropped =
        drop_in_new_transaction(&pool, warehouse_id, TabularId::Table(table.table_id), true)
            .await
            .unwrap();

    assert_eq!(dropped, location);
}

#[sqlx::test]
async fn test_drop_tabular_succeeds(pool: TestPool) {
    migrate(&pool).await;
    let (warehouse_id, table) = setup_test_tabular(&pool, false).await;
    let location = location_of(&pool, warehouse_id, &table).await;

    let dropped =
        drop_in_new_transaction(&pool, warehouse_id, TabularId::Table(table.table_id), false)
            .await
            .unwrap();

    assert_eq!(dropped, location);
}

/// Expiry drops soft-deleted tabulars of inactive warehouses too.
#[sqlx::test]
async fn test_drop_tabular_inactive_warehouse_succeeds(pool: TestPool) {
    migrate(&pool).await;
    let (warehouse_id, table) = setup_test_tabular(&pool, false).await;
    let location = location_of(&pool, warehouse_id, &table).await;

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let dropped =
        drop_in_new_transaction(&pool, warehouse_id, TabularId::Table(table.table_id), false)
            .await
            .unwrap();

    assert_eq!(dropped, location);
}

#[sqlx::test]
async fn test_search_tabular_no_results(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let res = Backend::search_tabular(warehouse_id, "non_existent_table", state)
        .await
        .unwrap();

    assert!(res.search_results.is_empty());
}

/// A term with the namespace path finds a table in a nested namespace.
#[sqlx::test]
async fn test_search_tabular_finds_a_table_through_a_nested_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let parent = NamespaceIdent::from_vec(vec!["parent".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &parent, None).await;
    let ident = NamespaceIdent::from_vec(vec!["parent".to_string(), "child".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &ident, None).await;
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(ident),
        None,
        Some("orders".to_string()),
    )
    .await;

    let res = Backend::search_tabular(warehouse_id, "parent.child.orders", state)
        .await
        .unwrap();

    assert_eq!(res.search_results.len(), 1);
    assert_eq!(
        res.search_results[0].tabular.tabular_id(),
        TabularId::Table(table.table_id)
    );
}

async fn region_tables(
    state: &lakekeeper_integration_tests::CatalogState,
    warehouse_id: WarehouseId,
    namespaces: &[&str],
) -> Vec<(String, InitializedTable)> {
    let mut tables = Vec::new();
    for namespace in namespaces {
        let ident = NamespaceIdent::from_vec(vec![(*namespace).to_string()]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &ident, None).await;
        for number in [10, 101, 1011, 42, 420] {
            let name = format!("test_region_{number}");
            let table = initialize_table(
                warehouse_id,
                state.clone(),
                false,
                Some(ident.clone()),
                None,
                Some(name.clone()),
            )
            .await;
            tables.push(((*namespace).to_string(), table));
        }
    }
    tables
}

/// The table `finance_ns.test_region_42` among ten with similar names, searched by the
/// namespace and name it has.
#[sqlx::test]
async fn test_search_tabular(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let tables = region_tables(&state, warehouse_id, &["hr_ns", "finance_ns"]).await;
    let best_match = finance_region_42(&tables);

    let res = Backend::search_tabular(warehouse_id, "finance_ns.test_region_42", state)
        .await
        .unwrap()
        .search_results[0]
        .clone();

    // The best match comes first.
    assert_eq!(res.tabular.tabular_id(), TabularId::Table(best_match));
    assert_eq!(
        res.tabular.tabular_ident().namespace.clone().inner(),
        vec!["finance_ns".to_string()]
    );
    assert_eq!(res.tabular.tabular_ident().name, "test_region_42");
}

fn finance_region_42(tables: &[(String, InitializedTable)]) -> lakekeeper::service::TableId {
    tables
        .iter()
        .find(|(namespace, table)| {
            namespace == "finance_ns" && table.table_ident.name == "test_region_42"
        })
        .map(|(_, table)| table.table_id)
        .unwrap()
}

/// Postgres ranks by trigram similarity, so a term that only resembles the name finds it.
#[cfg(not(lakekeeper_test_mariadb))]
#[sqlx::test]
async fn test_search_tabular_by_similar_name(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let tables = region_tables(&state, warehouse_id, &["hr_ns", "finance_ns"]).await;
    let best_match = finance_region_42(&tables);

    let res = Backend::search_tabular(warehouse_id, "finance.table42", state)
        .await
        .unwrap()
        .search_results[0]
        .clone();

    assert_eq!(res.tabular.tabular_id(), TabularId::Table(best_match));
}

/// MariaDB matches the search term as part of `namespace.name`; a term that only resembles the
/// name finds nothing.
#[cfg(lakekeeper_test_mariadb)]
#[sqlx::test]
async fn test_search_tabular_does_not_match_similar_names(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    region_tables(&state, warehouse_id, &["hr_ns", "finance_ns"]).await;

    let res = Backend::search_tabular(warehouse_id, "finance.table42", state)
        .await
        .unwrap();

    assert!(res.search_results.is_empty());
}

#[sqlx::test]
async fn test_search_tabular_by_uuid(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let tables = region_tables(&state, warehouse_id, &["hr_ns"]).await;
    let to_search = tables
        .iter()
        .find(|(_, table)| table.table_ident.name == "test_region_42")
        .map(|(_, table)| table.table_id)
        .unwrap();

    let results = Backend::search_tabular(warehouse_id, &(*to_search).to_string(), state)
        .await
        .unwrap()
        .search_results;
    assert_eq!(results.len(), 1);
    let res = &results[0];

    assert_eq!(res.tabular.tabular_id(), TabularId::Table(to_search));
    assert_eq!(
        res.tabular.tabular_ident().namespace.clone().inner(),
        vec!["hr_ns".to_string()]
    );
    assert_eq!(res.tabular.tabular_ident().name, "test_region_42");
}

/// `list_tabulars` joins `task` only to decorate rows with soft-deletion info, and the join
/// is restricted to the soft-deletion queues. A tabular with tasks in other queues must not
/// join more than once: duplicate joined rows surface as short pages, because the page limit
/// counts joined rows. One tabular carries two tasks in unrelated queues, and a page of two
/// must still return both tabulars.
#[sqlx::test]
async fn test_list_tabulars_unaffected_by_tasks_in_unrelated_queues(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["unrelated_queue_ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let mut tables = Vec::new();
    for name in ["table_one", "table_two"] {
        tables.push(
            initialize_table(
                warehouse_id,
                state.clone(),
                false,
                Some(namespace.clone()),
                None,
                Some(name.to_string()),
            )
            .await,
        );
    }

    for queue_name in ["tabular_purge", "statistics"] {
        insert_unrelated_task(
            &pool,
            warehouse_id,
            *tables[0].table_id,
            "table_one",
            queue_name,
        )
        .await;
    }

    let listed = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(2),
        },
    )
    .await
    .unwrap();

    assert_eq!(
        listed.len(),
        2,
        "a page of 2 must return both tabulars; tasks in unrelated queues must not \
         join and consume page slots"
    );
    for (_, info) in listed.iter() {
        assert!(
            info.expiration_task().is_none(),
            "a task in an unrelated queue must not be reported as a pending deletion"
        );
    }
}

async fn in_transaction<T>(
    pool: &TestPool,
    f: impl AsyncFnOnce(&mut WriteTransaction<Backend>) -> T,
) -> T {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    let result = f(&mut transaction).await;
    transaction.commit().await.unwrap();
    result
}

#[sqlx::test]
async fn looking_up_no_tabulars_finds_none(pool: TestPool) {
    migrate(&pool).await;
    let (_, warehouse_id) = initialize_warehouse(test_state(&pool), None, None, None, true).await;

    assert!(
        get_tabular_infos_by_ids(warehouse_id, &[], TabularListFlags::all(), &pool)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        get_tabular_infos_by_idents(warehouse_id, &[], TabularListFlags::all(), &pool)
            .await
            .unwrap()
            .is_empty()
    );
}

#[sqlx::test]
async fn searching_for_an_empty_term_finds_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let found = Backend::search_tabular(warehouse_id, "", state)
        .await
        .unwrap();

    assert!(found.search_results.is_empty());
}

/// Protecting a tabular that does not exist is not found, also in a warehouse that has others.
#[sqlx::test]
async fn protecting_a_missing_tabular_is_not_found(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace),
        None,
        Some("other".to_string()),
    )
    .await;

    let mut transaction = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let result = set_tabular_protected(
        warehouse_id,
        TabularId::Table(Uuid::now_v7().into()),
        true,
        &mut transaction,
    )
    .await;

    assert!(
        matches!(result, Err(SetTabularProtectionError::TabularNotFound(_))),
        "{result:?}"
    );
}

/// Restoring a soft-deleted table gives it back, restoring one that never existed is not found,
/// and restoring it while another table took its name is refused.
#[sqlx::test]
async fn restoring_soft_deleted_tabulars(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let first = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("t".to_string()),
    )
    .await;
    let id = TabularId::Table(first.table_id);
    in_transaction(&pool, async |t| {
        mark_tabular_as_deleted(warehouse_id, id, false, t)
            .await
            .unwrap();
    })
    .await;

    let missing = in_transaction(&pool, async |t| {
        clear_tabular_deleted_at(&[TabularId::Table(Uuid::now_v7().into())], warehouse_id, t).await
    })
    .await;
    assert!(
        matches!(missing, Err(ClearTabularDeletedAtError::TabularNotFound(_))),
        "{missing:?}"
    );

    // Another table takes the name while this one is deleted.
    initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace),
        None,
        Some("t".to_string()),
    )
    .await;
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = clear_tabular_deleted_at(&[id], warehouse_id, &mut transaction)
        .await
        .unwrap_err();
    drop(transaction);
    assert!(
        matches!(
            err,
            lakekeeper::service::ClearTabularDeletedAtError::TabularAlreadyExists(_)
        ),
        "{err:?}"
    );
}

/// A live table is renamed, and a soft-deleted one is not found under its old name.
#[sqlx::test]
async fn renaming_a_soft_deleted_table_is_not_found(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let mut tables = Vec::new();
    for name in ["live", "dropped"] {
        tables.push(
            initialize_table(
                warehouse_id,
                state.clone(),
                false,
                Some(namespace.clone()),
                None,
                Some(name.to_string()),
            )
            .await,
        );
    }
    let ident = |name: &str| TableIdent::new(namespace.clone(), name.to_string());
    let dropped = TabularId::Table(tables[1].table_id);
    in_transaction(&pool, async |t| {
        mark_tabular_as_deleted(warehouse_id, dropped, false, t)
            .await
            .unwrap();
    })
    .await;

    let renamed = in_transaction(&pool, async |t| {
        rename_tabular(
            warehouse_id,
            TabularId::Table(tables[0].table_id),
            namespace_id,
            namespace_id,
            &ident("live"),
            &ident("renamed"),
            t,
        )
        .await
    })
    .await;
    renamed.unwrap();

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = rename_tabular(
        warehouse_id,
        dropped,
        namespace_id,
        namespace_id,
        &ident("dropped"),
        &ident("revived"),
        &mut transaction,
    )
    .await
    .unwrap_err();
    drop(transaction);
    assert!(
        matches!(err, RenameTabularError::TabularNotFound(_)),
        "{err:?}"
    );
}

/// Renaming, protecting and soft-deleting one tabular leaves the other tabulars of the warehouse
/// as they were, and each call answers with the tabular it changed.
#[sqlx::test]
async fn changes_of_one_tabular_leave_the_others_alone(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let mut ids = Vec::new();
    for name in ["first", "second", "third"] {
        let table = initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(namespace.clone()),
            None,
            Some(name.to_string()),
        )
        .await;
        ids.push(TabularId::Table(table.table_id));
    }
    let ident = |name: &str| TableIdent::new(namespace.clone(), name.to_string());
    let state_of = async || {
        let mut infos =
            get_tabular_infos_by_ids(warehouse_id, &ids, TabularListFlags::active(), &pool)
                .await
                .unwrap();
        infos.sort_by_key(|info| ids.iter().position(|id| *id == info.tabular_id()));
        infos
            .iter()
            .map(|info| (info.tabular_ident().name.clone(), info.protected()))
            .collect::<Vec<_>>()
    };

    let protected = in_transaction(&pool, async |t| {
        set_tabular_protected(warehouse_id, ids[0], true, t).await
    })
    .await
    .unwrap();
    assert_eq!(protected.tabular_id(), ids[0]);
    assert_eq!(
        state_of().await,
        [("first", true), ("second", false), ("third", false)]
            .map(|(name, protected)| (name.to_string(), protected))
    );

    let renamed = in_transaction(&pool, async |t| {
        rename_tabular(
            warehouse_id,
            ids[1],
            namespace_id,
            namespace_id,
            &ident("second"),
            &ident("renamed"),
            t,
        )
        .await
    })
    .await
    .unwrap();
    assert_eq!(renamed.tabular_id(), ids[1]);
    assert_eq!(
        state_of().await,
        [("first", true), ("renamed", false), ("third", false)]
            .map(|(name, protected)| (name.to_string(), protected))
    );

    // The protected first table does not decide for the third.
    let deleted = in_transaction(&pool, async |t| {
        mark_tabular_as_deleted(warehouse_id, ids[2], false, t).await
    })
    .await
    .unwrap();
    assert_eq!(deleted.tabular_id(), ids[2]);
}

/// A tabular of a deactivated warehouse is not found by a rename or a change of its protection.
#[sqlx::test]
async fn tabulars_of_a_deactivated_warehouse_are_not_found(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("t".to_string()),
    )
    .await;
    let id = TabularId::Table(table.table_id);
    in_transaction(&pool, async |t| {
        set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, t)
            .await
            .unwrap();
    })
    .await;

    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = rename_tabular(
        warehouse_id,
        id,
        namespace_id,
        namespace_id,
        &TableIdent::new(namespace.clone(), "t".to_string()),
        &TableIdent::new(namespace, "renamed".to_string()),
        &mut transaction,
    )
    .await
    .unwrap_err();
    drop(transaction);
    assert!(
        matches!(err, RenameTabularError::TabularNotFound(_)),
        "{err:?}"
    );

    let mut transaction = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let err = set_tabular_protected(warehouse_id, id, true, &mut transaction)
        .await
        .unwrap_err();
    drop(transaction);
    assert!(
        matches!(err, SetTabularProtectionError::TabularNotFound(_)),
        "{err:?}"
    );
}
