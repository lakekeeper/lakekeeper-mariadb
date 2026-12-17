//! A check of an idempotency key sometimes cleans up expired records, one instance at a time,
//! on MariaDB.

use std::time::Duration;

use lakekeeper::{
    WarehouseId,
    api::endpoints::EndpointFlat,
    service::{
        CatalogStore as _, WriteTransaction,
        idempotency::{IdempotencyInfo, IdempotencyKey},
    },
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, initialize_warehouse, migrate, test_state,
};
use lakekeeper_storage_mariadb::test_utils::{IDEMPOTENCY_CLEANUP_LOCK, database_lock_name};
use uuid::Uuid;

const ENDPOINT: EndpointFlat = EndpointFlat::CatalogV1UpdateTable;

fn key() -> IdempotencyKey {
    IdempotencyKey::parse(&Uuid::now_v7().to_string()).unwrap()
}

async fn record(state: &CatalogState, warehouse_id: WarehouseId, key: &IdempotencyKey) {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let inserted = Backend::try_insert_idempotency_key_impl(
        warehouse_id,
        &IdempotencyInfo {
            key: *key,
            endpoint: ENDPOINT,
            http_status: http::StatusCode::OK,
        },
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert!(inserted);
}

async fn records(pool: &TestPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM idempotency_record")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Makes the record of `key` older than any retention.
async fn expire(pool: &TestPool, key: &IdempotencyKey) {
    sqlx::query(
        "UPDATE idempotency_record SET created_at = UTC_TIMESTAMP(6) - INTERVAL 30 DAY
         WHERE idempotency_key = ?",
    )
    .bind(key.as_uuid())
    .execute(pool)
    .await
    .unwrap();
}

/// About one check in a hundred starts a cleanup in the background. Checks until `done` holds,
/// with a bound that makes a cleanup that never starts all but impossible.
async fn check_until(
    state: &CatalogState,
    warehouse_id: WarehouseId,
    done: impl AsyncFn() -> bool,
) -> bool {
    for _ in 0..300 {
        for _ in 0..20 {
            Backend::check_idempotency_key_impl(warehouse_id, &key(), ENDPOINT, state.clone())
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        if done().await {
            return true;
        }
    }
    false
}

#[sqlx::test]
async fn checks_clean_up_the_expired_records_and_keep_the_others(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (expired, current) = (key(), key());
    record(&state, warehouse_id, &expired).await;
    record(&state, warehouse_id, &current).await;
    expire(&pool, &expired).await;
    assert_eq!(records(&pool).await, 2);

    let cleaned = check_until(&state, warehouse_id, async || records(&pool).await == 1).await;
    assert!(
        cleaned,
        "no check cleaned up the expired record; {} left",
        records(&pool).await
    );
    assert_eq!(records(&pool).await, 1);
    let remaining: String =
        sqlx::query_scalar("SELECT CAST(idempotency_key AS CHAR) FROM idempotency_record")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining.parse::<Uuid>().unwrap(), current.as_uuid());
}

#[sqlx::test]
async fn a_cleanup_does_not_run_while_another_instance_holds_the_lock(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let expired = key();
    record(&state, warehouse_id, &expired).await;
    expire(&pool, &expired).await;

    let mut other_instance = pool.acquire().await.unwrap();
    let lock = database_lock_name(&mut other_instance, IDEMPOTENCY_CLEANUP_LOCK)
        .await
        .unwrap();
    let locked: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
        .bind(lock)
        .fetch_one(&mut *other_instance)
        .await
        .unwrap();
    assert_eq!(locked, Some(1));

    let cleaned = check_until(&state, warehouse_id, async || records(&pool).await == 0).await;

    assert!(!cleaned, "a cleanup ran under the lock");
    assert_eq!(records(&pool).await, 1);
}
