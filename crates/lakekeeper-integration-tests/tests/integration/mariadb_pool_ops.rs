//! The pools, the health and the maintenance lock of the MariaDB catalog.

use std::time::Duration;

use lakekeeper::service::health::{HealthExt as _, HealthStatus};
use lakekeeper_integration_tests::{Backend, TestPool, test_state};
use lakekeeper_storage_mariadb::{CatalogState, config::CONFIG};

/// Every connection of the catalog runs READ COMMITTED, which the queries are written for, and
/// UTC, which the timestamps are stored in.
#[sqlx::test(migrations = false)]
async fn catalog_sessions_use_read_committed_and_utc(pool: TestPool) {
    let state = test_state(&pool);

    for pool in [state.read_pool(), state.write_pool()] {
        let (isolation, time_zone): (String, String) =
            sqlx::query_as("SELECT @@transaction_isolation, @@time_zone")
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(isolation, "READ-COMMITTED");
        assert_eq!(time_zone, "+00:00");
    }
}

/// A health that was never checked is unknown; a check of working pools reports them healthy.
#[sqlx::test(migrations = false)]
async fn health_is_unknown_until_checked_and_then_healthy(pool: TestPool) {
    let state = test_state(&pool);
    let statuses = |health: Vec<lakekeeper::service::health::Health>| {
        health
            .into_iter()
            .map(|h| {
                let h = serde_json::to_value(h).unwrap();
                (
                    h["name"].as_str().unwrap().to_string(),
                    serde_json::from_value::<HealthStatus>(h["status"].clone()).unwrap(),
                )
            })
            .collect::<Vec<_>>()
    };

    assert_eq!(
        statuses(state.health().await),
        vec![
            ("read_pool".to_string(), HealthStatus::Unknown),
            ("write_pool".to_string(), HealthStatus::Unknown),
        ]
    );
    state.update_health().await;
    assert_eq!(
        statuses(state.health().await),
        vec![
            ("read_pool".to_string(), HealthStatus::Healthy),
            ("write_pool".to_string(), HealthStatus::Healthy),
        ]
    );
}

/// A pool whose server is gone is reported unhealthy.
#[sqlx::test(migrations = false)]
async fn a_closed_pool_is_unhealthy(pool: TestPool) {
    let closed = test_state(&pool).read_pool();
    closed.close().await;
    let state = CatalogState::from_pools(closed, pool.clone());

    state.update_health().await;

    let statuses = state
        .health()
        .await
        .into_iter()
        .map(|h| serde_json::to_value(h).unwrap()["status"].clone())
        .collect::<Vec<_>>();
    assert_eq!(
        statuses,
        vec![
            serde_json::to_value(HealthStatus::Unhealthy).unwrap(),
            serde_json::to_value(HealthStatus::Healthy).unwrap(),
        ]
    );
}

/// One process holds the maintenance lock of a key at a time; it is free again when the holder
/// drops it, and other keys are independent.
#[sqlx::test(migrations = false)]
async fn the_maintenance_lock_is_exclusive_until_dropped(pool: TestPool) {
    let state: CatalogState = test_state(&pool);

    let held = Backend::try_acquire_maintenance_lock(&state, 7)
        .await
        .unwrap()
        .expect("the lock was free");
    assert!(
        Backend::try_acquire_maintenance_lock(&state, 7)
            .await
            .unwrap()
            .is_none(),
        "a second holder got the lock"
    );
    assert!(
        Backend::try_acquire_maintenance_lock(&state, 8)
            .await
            .unwrap()
            .is_some(),
        "another key was locked"
    );

    drop(held);
    // The server frees the lock when it notices the closed connection.
    let mut reacquired = false;
    for _ in 0..50 {
        if Backend::try_acquire_maintenance_lock(&state, 7)
            .await
            .unwrap()
            .is_some()
        {
            reacquired = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(reacquired, "the lock was not released with its holder");
}

/// The writer pool comes from the write URL, and the reader pool from the read URL or, without
/// one, from the write URL. Without any, they fail naming the write setting.
#[tokio::test]
async fn the_configured_pools_connect_or_name_the_missing_setting() {
    let writer = lakekeeper_storage_mariadb::get_writer_pool(1).await;
    let reader = lakekeeper_storage_mariadb::get_reader_pool(1).await;
    let reader_url = CONFIG
        .mariadb_database_url_read
        .as_ref()
        .or(CONFIG.mariadb_database_url_write.as_ref());

    match (CONFIG.mariadb_database_url_write.as_ref(), writer) {
        (None, Err(e)) => assert!(
            e.to_string()
                .contains("LAKEKEEPER__MARIADB_DATABASE_URL_WRITE is not set"),
            "{e}"
        ),
        (Some(_), Ok(pool)) => {
            let isolation: String = sqlx::query_scalar("SELECT @@transaction_isolation")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(isolation, "READ-COMMITTED");
        }
        (url, pool) => panic!("write url {url:?} gave {:?}", pool.map(|_| ())),
    }
    match (reader_url, reader) {
        (None, Err(e)) => assert!(
            e.to_string()
                .contains("LAKEKEEPER__MARIADB_DATABASE_URL_WRITE is not set"),
            "{e}"
        ),
        (Some(_), Ok(_)) => {}
        (url, pool) => panic!("read url {url:?} gave {:?}", pool.map(|_| ())),
    }
}
