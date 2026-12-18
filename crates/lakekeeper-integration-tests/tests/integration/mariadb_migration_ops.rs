//! Migrating a MariaDB catalog: its status, repeating a migration, and migrating concurrently.

use lakekeeper_integration_tests::TestPool;
use lakekeeper_storage_mariadb::{
    MigrationState,
    test_utils::{database_lock_name, migrate_database, migration_status_of},
};

#[sqlx::test(migrations = false)]
async fn the_status_follows_the_migrations_of_the_database(pool: TestPool) {
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::NoMigrationsTable
    ));

    migrate_database(&pool).await.unwrap();
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::Complete
    ));

    // A migration the database has but this version does not know.
    sqlx::query(
        "INSERT INTO _sqlx_migrations
         (version, description, success, checksum, execution_time)
         VALUES (99991231000000, 'from a newer version', 1, X'00', 0)",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::Ahead
    ));
    sqlx::query("DELETE FROM _sqlx_migrations WHERE version = 99991231000000")
        .execute(&pool)
        .await
        .unwrap();

    // A migration this version has but the database lacks.
    sqlx::query("DELETE FROM _sqlx_migrations ORDER BY version DESC LIMIT 1")
        .execute(&pool)
        .await
        .unwrap();
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::Missing
    ));
}

/// A migration that finds its work done changes nothing, and the server id stays.
#[sqlx::test(migrations = false)]
async fn migrating_again_keeps_the_server_id(pool: TestPool) {
    let first = migrate_database(&pool).await.unwrap();
    let second = migrate_database(&pool).await.unwrap();

    assert_eq!(first, second);
    let servers: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM server")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(servers, 1);
}

/// Instances that start together migrate one after the other and agree on the server id.
#[sqlx::test(migrations = false)]
async fn concurrent_migrations_agree_on_the_server_id(pool: TestPool) {
    let runs = (0..4).map(|_| {
        let pool = pool.clone();
        tokio::spawn(async move { migrate_database(&pool).await })
    });

    let ids: Vec<_> = futures::future::join_all(runs)
        .await
        .into_iter()
        .map(|run| run.unwrap().unwrap())
        .collect();

    assert!(ids.windows(2).all(|pair| pair[0] == pair[1]), "{ids:?}");
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::Complete
    ));
}

/// A migration waits while another migrator holds the lock of the database, and goes on once it
/// is released.
#[sqlx::test(migrations = false)]
async fn a_migration_waits_for_the_migrator_that_holds_the_lock(pool: TestPool) {
    let mut holder = pool.acquire().await.unwrap();
    let name = database_lock_name(&mut holder, "migrate").await.unwrap();
    let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 10)")
        .bind(&name)
        .fetch_one(&mut *holder)
        .await
        .unwrap();
    assert_eq!(acquired, Some(1));

    let migration = tokio::spawn({
        let pool = pool.clone();
        async move { migrate_database(&pool).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(
        !migration.is_finished(),
        "the migration did not wait for the lock"
    );
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::NoMigrationsTable
    ));

    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&name)
        .execute(&mut *holder)
        .await
        .unwrap();
    migration.await.unwrap().unwrap();
    assert!(matches!(
        migration_status_of(&pool).await.unwrap(),
        MigrationState::Complete
    ));
}

/// A migration holds one connection for its lock and does all its work on it, so a pool of one
/// connection migrates, and migrates again.
#[sqlx::test(migrations = false)]
async fn a_pool_of_one_connection_can_migrate(pool: TestPool) {
    let single = sqlx::mysql::MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();

    let first = migrate_database(&single).await.unwrap();
    assert_eq!(migrate_database(&single).await.unwrap(), first);
    assert!(matches!(
        migration_status_of(&single).await.unwrap(),
        MigrationState::Complete
    ));
}
