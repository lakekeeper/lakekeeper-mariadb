use std::collections::HashSet;

use lakekeeper::service::ServerId;
use sqlx::{MySqlPool, migrate::Migrator};

use crate::{MigrationState, server::get_or_set_server_id};

static MIGRATOR: Migrator = sqlx::migrate!();

/// How long a migrator waits for another one to finish, in seconds.
const MIGRATION_LOCK_TIMEOUT: u32 = 3600;

/// Applies the embedded migrations and returns the server id, creating it on first run.
///
/// Concurrent migrators are serialized by a lock of the database. sqlx has its own, but takes it
/// after it looked for an unfinished migration, and a migration of MariaDB is not one
/// transaction: a second migrator would find the first one's migration unfinished and fail.
/// Everything runs on the connection that holds the lock, so a pool of one connection is enough.
pub(crate) async fn migrate(pool: &MySqlPool) -> anyhow::Result<ServerId> {
    let mut lock = pool.acquire().await?;
    let name = crate::dbutils::database_lock_name(&mut lock, "migrate").await?;
    let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, ?)")
        .bind(&name)
        .bind(MIGRATION_LOCK_TIMEOUT)
        .fetch_one(&mut *lock)
        .await?;
    if acquired != Some(1) {
        anyhow::bail!("Another migration of the database did not finish in time");
    }
    // A migrator that fails or is cancelled must not keep the lock: the connection is closed.
    lock.close_on_drop();

    let migrated = async {
        // `run` takes anything that can acquire a connection, which the compiler cannot prove
        // for a connection inside an async trait method; `run_direct` takes the connection.
        MIGRATOR.run_direct(None, &mut *lock, false).await?;
        get_or_set_server_id(&mut lock).await
    }
    .await;
    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&name)
        .execute(&mut *lock)
        .await?;
    migrated
}

pub(crate) async fn migration_status(pool: &MySqlPool) -> anyhow::Result<MigrationState> {
    let has_table: bool = sqlx::query_scalar(
        "SELECT COUNT(*) > 0 FROM information_schema.tables
         WHERE table_schema = DATABASE() AND table_name = '_sqlx_migrations'",
    )
    .fetch_one(pool)
    .await?;
    if !has_table {
        return Ok(MigrationState::NoMigrationsTable);
    }

    let applied: HashSet<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations WHERE success")
            .fetch_all(pool)
            .await?
            .into_iter()
            .collect();
    let known: HashSet<i64> = MIGRATOR.iter().map(|m| m.version).collect();

    Ok(if !applied.is_subset(&known) {
        MigrationState::Ahead
    } else if !known.is_subset(&applied) {
        MigrationState::Missing
    } else {
        MigrationState::Complete
    })
}
