//! Transactions of the MariaDB catalog: read-only transactions and the outcome of a commit.

use lakekeeper::service::{COMMIT_STATE_UNKNOWN_ERROR_TYPE, ReadTransaction, WriteTransaction};
use lakekeeper_integration_tests::{Backend, TestPool, migrate, test_state};

async fn probe_rows(pool: &TestPool) -> i64 {
    sqlx::query_scalar("SELECT COUNT(*) FROM commit_probe")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Starts a transaction that inserts into `commit_probe`; returns it and its connection id.
async fn insert_probe(pool: &TestPool) -> (WriteTransaction<Backend>, u64) {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    sqlx::query("INSERT INTO commit_probe VALUES (1)")
        .execute(&mut **transaction.transaction())
        .await
        .unwrap();
    let connection_id = sqlx::query_scalar("SELECT CONNECTION_ID()")
        .fetch_one(&mut **transaction.transaction())
        .await
        .unwrap();
    (transaction, connection_id)
}

async fn create_probe_table(pool: &TestPool) {
    sqlx::query("CREATE TABLE commit_probe (id INT) ENGINE = InnoDB")
        .execute(pool)
        .await
        .unwrap();
}

#[sqlx::test]
async fn read_transactions_refuse_writes(pool: TestPool) {
    migrate(&pool).await;
    let mut transaction = ReadTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();

    let error = sqlx::query("DELETE FROM cache_change_log")
        .execute(&mut **transaction.transaction())
        .await
        .unwrap_err();

    // 1792: ER_CANT_EXECUTE_IN_READ_ONLY_TRANSACTION
    let number = error
        .as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .map(sqlx::mysql::MySqlDatabaseError::number);
    assert_eq!(number, Some(1792));
}

#[sqlx::test(migrations = false)]
async fn commit_on_killed_session_is_unknown(pool: TestPool) {
    create_probe_table(&pool).await;
    let (transaction, connection_id) = insert_probe(&pool).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "KILL CONNECTION {connection_id}"
    )))
    .execute(&pool)
    .await
    .unwrap();

    let error = transaction.commit().await.unwrap_err();

    assert_eq!(error.error.r#type, COMMIT_STATE_UNKNOWN_ERROR_TYPE);
    assert_eq!(probe_rows(&pool).await, 0);
}

#[sqlx::test(migrations = false)]
async fn commit_after_idle_write_transaction_timeout_is_unknown_and_rolled_back(pool: TestPool) {
    create_probe_table(&pool).await;
    let (mut transaction, _) = insert_probe(&pool).await;
    sqlx::query("SET SESSION idle_write_transaction_timeout = 1")
        .execute(&mut **transaction.transaction())
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(2500)).await;

    let error = transaction.commit().await.unwrap_err();

    // The server closes the connection, so the client cannot tell the outcome.
    assert_eq!(error.error.r#type, COMMIT_STATE_UNKNOWN_ERROR_TYPE);
    assert_eq!(probe_rows(&pool).await, 0);
}
