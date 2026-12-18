//! The cache change log as the poller reads it and as retention prunes it, on every backend.

use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};

use lakekeeper::service::{
    CatalogStore as _, SecretId, WriteTransaction,
    cache_invalidation::{
        BoxedCacheChangeLog, CacheKey, ChangeSet, LoggedChange, PollOutcome, ResetReason,
    },
};
use lakekeeper_integration_tests::{Backend, TestPool, change_log_head, migrate, test_state};
use uuid::Uuid;

const RETENTION: Duration = Duration::from_secs(3600);

fn secret(n: u128) -> SecretId {
    SecretId::from(Uuid::from_u128(n))
}

fn key(n: u128) -> String {
    Uuid::from_u128(n).to_string()
}

fn changes(keys: &[u128]) -> PollOutcome {
    PollOutcome::Changes(
        keys.iter()
            .map(|n| LoggedChange {
                domain: "secret".to_string(),
                keys: vec![key(*n)],
            })
            .collect(),
    )
}

async fn record_in(transaction: &mut WriteTransaction<Backend>, n: u128) {
    let mut change_set = ChangeSet::new();
    change_set.insert(CacheKey::Secret(secret(n)));
    Backend::record_cache_changes_impl(&change_set, transaction.transaction())
        .await
        .unwrap();
}

async fn record(pool: &TestPool, n: u128) {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    record_in(&mut transaction, n).await;
    transaction.commit().await.unwrap();
}

async fn started(pool: &TestPool) -> BoxedCacheChangeLog {
    let mut log = Backend::cache_change_log(test_state(pool));
    assert_eq!(log.poll().await.unwrap(), changes(&[]));
    log
}

/// Makes the row recorded for `n` look `minutes` old.
async fn age(pool: &TestPool, n: u128, minutes: i32) {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "UPDATE cache_change_log SET changed_at = now() - make_interval(mins => $2)
         WHERE keys[1] = $1",
    )
    .bind(key(n))
    .bind(minutes)
    .execute(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        "UPDATE cache_change_log SET changed_at = UTC_TIMESTAMP(6) - INTERVAL ? MINUTE
         WHERE JSON_UNQUOTE(JSON_EXTRACT(`keys`, '$[0]')) = ?",
    )
    .bind(minutes)
    .bind(key(n))
    .execute(pool)
    .await
    .unwrap();
}

async fn remaining_keys(pool: &TestPool) -> Vec<String> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "SELECT keys[1] FROM cache_change_log ORDER BY id";
    #[cfg(lakekeeper_test_mariadb)]
    let statement =
        "SELECT JSON_UNQUOTE(JSON_EXTRACT(`keys`, '$[0]')) FROM cache_change_log ORDER BY id";
    sqlx::query_scalar(statement).fetch_all(pool).await.unwrap()
}

/// Empties the log, which the migrations may have written to.
async fn clear_log(pool: &TestPool) {
    sqlx::query("DELETE FROM cache_change_log")
        .execute(pool)
        .await
        .unwrap();
}

async fn rows_in_log(pool: &TestPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM cache_change_log")
        .fetch_one(pool)
        .await
        .unwrap()
}

#[sqlx::test]
async fn the_first_poll_starts_the_log_and_returns_nothing(pool: TestPool) {
    migrate(&pool).await;
    record(&pool, 1).await;
    let mut log = started(&pool).await;

    record(&pool, 2).await;
    record(&pool, 3).await;

    assert_eq!(log.poll().await.unwrap(), changes(&[2, 3]));
    assert_eq!(log.poll().await.unwrap(), changes(&[]));
}

#[sqlx::test]
async fn a_transaction_running_at_the_start_is_returned_when_it_commits(pool: TestPool) {
    migrate(&pool).await;
    let mut running = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    record_in(&mut running, 1).await;
    let mut log = started(&pool).await;
    assert_eq!(log.poll().await.unwrap(), changes(&[]));

    running.commit().await.unwrap();
    assert_eq!(log.poll().await.unwrap(), changes(&[1]));
}

/// A transaction that is open at the start may commit after a later one: its row has the smaller
/// id, and the first poll must not put the floor above it.
#[sqlx::test]
async fn an_open_transaction_is_returned_when_a_later_one_committed_before_the_start(
    pool: TestPool,
) {
    migrate(&pool).await;
    let mut earlier = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    record_in(&mut earlier, 1).await;
    record(&pool, 2).await;
    let mut log = started(&pool).await;
    assert_eq!(log.poll().await.unwrap(), changes(&[]));

    earlier.commit().await.unwrap();
    assert_eq!(log.poll().await.unwrap(), changes(&[1]));
    assert_eq!(log.poll().await.unwrap(), changes(&[]));
}

/// A row that cannot be decoded fails the poll. The retry must still return the rows of that
/// batch that came before it: none of them is lost.
#[cfg(lakekeeper_test_mariadb)]
#[sqlx::test]
async fn a_failed_poll_loses_none_of_the_rows_before_the_undecodable_one(pool: TestPool) {
    migrate(&pool).await;
    let mut log = started(&pool).await;
    record(&pool, 1).await;
    // A JSON array the table accepts, but not a list of keys.
    sqlx::query("INSERT INTO cache_change_log (domain, `keys`) VALUES ('secret', '[1]')")
        .execute(&pool)
        .await
        .unwrap();
    record(&pool, 3).await;

    assert!(log.poll().await.is_err());
    sqlx::query("DELETE FROM cache_change_log WHERE `keys` = '[1]'")
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(log.poll().await.unwrap(), changes(&[1, 3]));
    assert_eq!(log.poll().await.unwrap(), changes(&[]));
}

#[sqlx::test]
async fn a_transaction_open_across_polls_is_returned_once_after_it_commits(pool: TestPool) {
    migrate(&pool).await;
    let mut log = started(&pool).await;
    let mut long = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    record_in(&mut long, 1).await;
    record(&pool, 10).await;
    assert_eq!(log.poll().await.unwrap(), changes(&[10]));

    record_in(&mut long, 2).await;
    record(&pool, 11).await;
    assert_eq!(log.poll().await.unwrap(), changes(&[11]));

    record_in(&mut long, 3).await;
    long.commit().await.unwrap();
    record(&pool, 12).await;
    let PollOutcome::Changes(returned) = log.poll().await.unwrap() else {
        panic!("the poll reset");
    };
    let mut returned: Vec<String> = returned.into_iter().flat_map(|c| c.keys).collect();
    returned.sort();
    let mut expected = vec![key(1), key(2), key(3), key(12)];
    expected.sort();
    assert_eq!(returned, expected);
    assert_eq!(log.poll().await.unwrap(), changes(&[]));
}

#[sqlx::test]
async fn more_rows_than_a_poll_returns_reset_and_the_next_poll_returns_the_later_changes(
    pool: TestPool,
) {
    migrate(&pool).await;
    let mut log = started(&pool).await;
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    for n in 0..1001 {
        record_in(&mut transaction, n).await;
    }
    transaction.commit().await.unwrap();

    assert_eq!(
        log.poll().await.unwrap(),
        PollOutcome::Reset(ResetReason::Overflow)
    );
    record(&pool, 5000).await;
    assert_eq!(log.poll().await.unwrap(), changes(&[5000]));
}

#[sqlx::test]
async fn exactly_as_many_rows_as_a_poll_returns_are_not_an_overflow(pool: TestPool) {
    migrate(&pool).await;
    let mut log = started(&pool).await;
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    for n in 0..1000 {
        record_in(&mut transaction, n).await;
    }
    transaction.commit().await.unwrap();

    let outcome = log.poll().await.unwrap();
    let PollOutcome::Changes(returned) = outcome else {
        panic!("expected the changes, got {outcome:?}");
    };
    assert_eq!(returned.into_iter().flat_map(|c| c.keys).count(), 1000);
}

#[sqlx::test]
async fn many_keys_are_split_into_rows_of_at_most_1000(pool: TestPool) {
    migrate(&pool).await;
    let mut log = started(&pool).await;
    let mut change_set = ChangeSet::new();
    for n in 0..2500 {
        change_set.insert(CacheKey::Secret(secret(n)));
    }
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    Backend::record_cache_changes_impl(&change_set, transaction.transaction())
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let PollOutcome::Changes(rows) = log.poll().await.unwrap() else {
        panic!("the poll reset");
    };
    let mut sizes: Vec<usize> = rows.iter().map(|row| row.keys.len()).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [500, 1000, 1000]);
}

#[sqlx::test]
async fn an_empty_change_set_records_nothing(pool: TestPool) {
    migrate(&pool).await;
    let head = change_log_head(&pool).await;
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    Backend::record_cache_changes_impl(&ChangeSet::new(), transaction.transaction())
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(change_log_head(&pool).await, head);
}

#[sqlx::test]
async fn concurrent_writers_lose_no_committed_row(pool: TestPool) {
    migrate(&pool).await;
    const SEEDS: u128 = 12;
    const WRITERS: u128 = 4;
    const TRANSACTIONS: u128 = 15;
    for seed in 0..SEEDS {
        let mut rng = fastrand::Rng::with_seed(seed as u64);
        let mut log = started(&pool).await;
        let writers: Vec<_> = (0..WRITERS)
            .map(|writer| {
                let pool = pool.clone();
                tokio::spawn(async move {
                    let mut committed = HashSet::new();
                    for i in 0..TRANSACTIONS {
                        let n = 1_000 + seed * 10_000 + writer * 100 + i;
                        let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
                            .await
                            .unwrap();
                        record_in(&mut transaction, n).await;
                        if i % 3 == 0 {
                            drop(transaction);
                        } else {
                            transaction.commit().await.unwrap();
                            committed.insert(key(n));
                        }
                    }
                    committed
                })
            })
            .collect();

        let mut seen: HashMap<String, usize> = HashMap::new();
        let mut poll = async |log: &mut BoxedCacheChangeLog| match log.poll().await.unwrap() {
            PollOutcome::Changes(changes) => {
                for key in changes.into_iter().flat_map(|c| c.keys) {
                    *seen.entry(key).or_default() += 1;
                }
            }
            PollOutcome::Reset(reason) => panic!("seed {seed}: reset {reason:?}"),
        };
        while !writers.iter().all(tokio::task::JoinHandle::is_finished) {
            poll(&mut log).await;
            tokio::time::sleep(Duration::from_millis(rng.u64(0..3))).await;
        }
        let mut expected = HashSet::new();
        for writer in writers {
            expected.extend(writer.await.unwrap());
        }
        poll(&mut log).await;

        assert!(
            seen.values().all(|count| *count == 1),
            "seed {seed}: a row was returned twice"
        );
        assert_eq!(
            seen.into_keys().collect::<HashSet<_>>(),
            expected,
            "seed {seed}"
        );
    }
}

#[sqlx::test]
async fn deletes_the_rows_older_than_the_retention(pool: TestPool) {
    migrate(&pool).await;
    clear_log(&pool).await;
    for n in [1, 2, 3] {
        record(&pool, n).await;
    }
    age(&pool, 1, 61).await;
    age(&pool, 2, 59).await;

    assert_eq!(
        Backend::prune_cache_change_log(test_state(&pool), RETENTION)
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(remaining_keys(&pool).await, [key(2), key(3)]);
}

#[sqlx::test]
async fn deletes_every_old_row(pool: TestPool) {
    migrate(&pool).await;
    clear_log(&pool).await;
    for n in 1..=5 {
        record(&pool, n).await;
        age(&pool, n, 120).await;
    }

    assert_eq!(
        Backend::prune_cache_change_log(test_state(&pool), RETENTION)
            .await
            .unwrap(),
        Some(5)
    );
    assert_eq!(rows_in_log(&pool).await, 0);
}

/// Another instance holds the lock of pruning.
#[cfg(lakekeeper_test_mariadb)]
#[sqlx::test]
async fn a_run_skips_while_another_instance_prunes_the_log(pool: TestPool) {
    migrate(&pool).await;
    clear_log(&pool).await;
    record(&pool, 1).await;
    age(&pool, 1, 120).await;
    let mut holder = pool.acquire().await.unwrap();
    let lock = lakekeeper_storage_mariadb::test_utils::database_lock_name(
        &mut holder,
        lakekeeper_storage_mariadb::test_utils::PRUNE_LOCK,
    )
    .await
    .unwrap();
    let locked: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
        .bind(lock)
        .fetch_one(&mut *holder)
        .await
        .unwrap();
    assert_eq!(locked, Some(1));

    assert_eq!(
        Backend::prune_cache_change_log(test_state(&pool), RETENTION)
            .await
            .unwrap(),
        None
    );
    assert_eq!(remaining_keys(&pool).await, [key(1)]);
}
