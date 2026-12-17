//! Writes that serialize on a resource wait for each other, and one that waits too long is a
//! retryable conflict, on MariaDB.

use std::{sync::Arc, time::Duration};

use lakekeeper::{
    api::management::v1::DeleteWarehouseQuery,
    service::{
        AddRoleMembersError, ApplyGrantsStoreError, ArcProjectId, CatalogDeleteWarehouseError,
        CatalogRoleAssignmentOps as _, CatalogStore as _, WarehouseId, WriteTransaction,
        authz::GrantResource,
    },
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, initialize_warehouse, migrate, seed_user, test_state,
};
use sqlx::mysql::MySqlPoolOptions;

use crate::{
    grant_store_ops::user_spec,
    role_assignment_store_ops::{create_managed_role, make_project},
};

/// A state whose connections give up a lock wait after one second.
async fn impatient_state(pool: &TestPool) -> CatalogState {
    let impatient = MySqlPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET SESSION innodb_lock_wait_timeout = 1")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    CatalogState::from_pools(impatient.clone(), impatient)
}

/// Two diffs on one resource run one after the other: the second waits for the first to commit,
/// and a second that waits too long is a retryable conflict.
#[sqlx::test]
async fn a_diff_holds_the_resource_lock_until_commit(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let alice = seed_user(&pool, "oidc~alice").await;
    let bob = seed_user(&pool, "oidc~bob").await;
    let first = user_spec(&alice, GrantResource::Server, "admin");
    let second = user_spec(&bob, GrantResource::Server, "admin");

    let mut holder = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::apply_grants_impl(std::slice::from_ref(&first), &[], holder.transaction())
        .await
        .unwrap();

    let mut waiting = WriteTransaction::<Backend>::begin(impatient_state(&pool).await)
        .await
        .unwrap();
    let err = Backend::apply_grants_impl(std::slice::from_ref(&second), &[], waiting.transaction())
        .await
        .unwrap_err();
    assert!(
        matches!(err, ApplyGrantsStoreError::GrantLockTimeout(_)),
        "{err:?}"
    );
    drop(waiting);

    // Released by the commit: no manual unlock, no leak.
    holder.commit().await.unwrap();
    let mut after = WriteTransaction::<Backend>::begin(impatient_state(&pool).await)
        .await
        .unwrap();
    Backend::apply_grants_impl(std::slice::from_ref(&second), &[], after.transaction())
        .await
        .unwrap();
    after.commit().await.unwrap();
}

/// Changing the memberships of one project waits for another change to the same project, and a
/// wait that runs out is the typed lock timeout.
#[sqlx::test]
async fn a_role_membership_change_waits_for_the_projects_other_change(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let first_child = create_managed_role(&state, &project_id, "first").await;
    let second_child = create_managed_role(&state, &project_id, "second").await;
    let project: ArcProjectId = Arc::new(project_id);

    let mut holder = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project, parent, &[first_child], &mut holder)
        .await
        .unwrap();

    let mut waiting = WriteTransaction::<Backend>::begin(impatient_state(&pool).await)
        .await
        .unwrap();
    let err = Backend::add_role_members(&project, parent, &[second_child], &mut waiting)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipLockTimeout(timeout) = err else {
        panic!("expected a lock timeout, got {err:?}");
    };
    assert_eq!(timeout.project_id.as_ref(), project.as_ref());
    drop(waiting);

    holder.commit().await.unwrap();
}

/// A task that another transaction inserted for the warehouse before the delete took its lock
/// makes the delete wait for that transaction; once it committed, the delete is refused for the
/// unfinished task, as the same error a check for tasks would give.
#[sqlx::test]
async fn a_task_inserted_while_a_warehouse_is_deleted_refuses_the_delete(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id): (_, WarehouseId) =
        initialize_warehouse(state.clone(), None, None, None, true).await;

    let mut inserter = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO task (task_id, warehouse_id, queue_name, status, scheduled_for, task_data,
                           entity_id, entity_type, entity_name, project_id)
         SELECT UUID_V7(), w.warehouse_id, 'concurrent-queue', 'scheduled', UTC_TIMESTAMP(6), '{}',
                UUID_V7(), 'table', JSON_ARRAY('t'), w.project_id
         FROM warehouse w WHERE w.warehouse_id = ?",
    )
    .bind(*warehouse_id)
    .execute(&mut **inserter.transaction())
    .await
    .unwrap();

    let delete = {
        let state = state.clone();
        tokio::spawn(async move {
            let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
            Backend::delete_warehouse_impl(
                warehouse_id,
                DeleteWarehouseQuery { force: false },
                t.transaction(),
            )
            .await
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !delete.is_finished(),
        "the delete did not wait for the insert"
    );
    inserter.commit().await.unwrap();

    let err = delete.await.unwrap().unwrap_err();
    assert!(
        matches!(
            err,
            CatalogDeleteWarehouseError::WarehouseHasUnfinishedTasks(_)
        ),
        "{err:?}"
    );
}

/// The locks the catalog takes belong to its database: another database of the same server,
/// with its own catalog, holds the same locks without any of them waiting for the other.
#[sqlx::test]
async fn the_locks_of_two_catalogs_on_one_server_do_not_meet(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let other_database = format!("lk_other_{}", uuid::Uuid::now_v7().simple());
    let mut admin = pool.acquire().await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE DATABASE `{other_database}`"
    )))
    .execute(&mut *admin)
    .await
    .unwrap();
    let other_pool = MySqlPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone().database(&other_database))
        .await
        .unwrap();
    let other_state = CatalogState::from_pools(other_pool.clone(), other_pool.clone());

    let held = Backend::try_acquire_maintenance_lock(&state, 42)
        .await
        .unwrap();
    let other_held = Backend::try_acquire_maintenance_lock(&other_state, 42)
        .await
        .unwrap();
    let (acquired, other_acquired) = (held.is_some(), other_held.is_some());
    drop(held);
    drop(other_held);

    // The guards are gone, and with them the connections that held the locks.
    other_pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE `{other_database}`"
    )))
    .execute(&mut *admin)
    .await
    .unwrap();

    assert!(acquired);
    assert!(
        other_acquired,
        "the lock of a catalog in another database was held"
    );
}

/// Locks the row of the secret `id` until the end of the transaction.
async fn lock_secret(
    transaction: &mut sqlx::Transaction<'static, sqlx::MySql>,
    id: uuid::Uuid,
) -> sqlx::Result<()> {
    sqlx::query("SELECT secret_id FROM secret WHERE secret_id = ? FOR UPDATE")
        .bind(id)
        .fetch_all(&mut **transaction)
        .await
        .map(|_| ())
}

/// Two transactions that take two rows in opposite order deadlock, the server ends one of them,
/// and the catalog reports it as a retryable conflict.
#[sqlx::test]
async fn a_deadlock_is_a_retryable_conflict(pool: TestPool) {
    migrate(&pool).await;
    let (first, second) = (uuid::Uuid::now_v7(), uuid::Uuid::now_v7());
    for id in [first, second] {
        sqlx::query("INSERT INTO secret (secret_id, secret) VALUES (?, 'x')")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
    }
    let mut one = pool.begin().await.unwrap();
    let mut two = pool.begin().await.unwrap();
    lock_secret(&mut one, first).await.unwrap();
    lock_secret(&mut two, second).await.unwrap();

    let waiting = tokio::spawn(async move {
        let result = lock_secret(&mut one, second).await;
        (result, one)
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    let crossing = lock_secret(&mut two, first).await;
    let (waited, _one) = waiting.await.unwrap();

    let victims: Vec<sqlx::Error> = [waited, crossing]
        .into_iter()
        .filter_map(Result::err)
        .collect();
    assert_eq!(victims.len(), 1, "exactly one transaction is the victim");
    let victim = victims.into_iter().next().unwrap();
    assert_eq!(
        victim
            .as_database_error()
            .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
            .map(sqlx::mysql::MySqlDatabaseError::number),
        Some(1213),
        "{victim:?}"
    );
    assert_eq!(
        lakekeeper_storage_mariadb::test_utils::backend_error_type(victim),
        lakekeeper::service::CatalogBackendErrorType::ConcurrentModification
    );
}
