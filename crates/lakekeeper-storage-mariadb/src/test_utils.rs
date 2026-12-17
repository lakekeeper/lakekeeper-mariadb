use sqlx::MySqlPool;

use crate::{CatalogState, SecretsState, migrations};

/// A pool on the test's database with the connection settings of the server's pools, READ
/// COMMITTED and UTC. The test's own pool has the server defaults.
fn catalog_pool(pool: &MySqlPool) -> MySqlPool {
    crate::pool_options(10).connect_lazy_with(pool.connect_options().as_ref().clone())
}

pub fn test_state(pool: &MySqlPool) -> CatalogState {
    let pool = catalog_pool(pool);
    CatalogState::from_pools(pool.clone(), pool)
}

pub fn test_secret_store(pool: &MySqlPool) -> SecretsState {
    let pool = catalog_pool(pool);
    SecretsState::from_pools(pool.clone(), pool)
}

/// Applies the embedded migrations to the database of `pool` and returns the server id.
///
/// # Errors
/// If a migration fails.
pub async fn migrate_database(pool: &MySqlPool) -> anyhow::Result<lakekeeper::service::ServerId> {
    migrations::migrate(pool).await
}

/// How the migrations of the database of `pool` compare with the embedded ones.
///
/// # Errors
/// If the database cannot be read.
pub async fn migration_status_of(pool: &MySqlPool) -> anyhow::Result<crate::MigrationState> {
    migrations::migration_status(pool).await
}

/// The name of the `GET_LOCK` lock `name` of the database of `conn`, as the catalog takes it.
///
/// # Errors
/// If the database cannot be read.
pub async fn database_lock_name(
    conn: &mut sqlx::MySqlConnection,
    name: &str,
) -> sqlx::Result<String> {
    crate::dbutils::database_lock_name(conn, name).await
}

/// The statement that claims the due task schedules.
pub const DUE_SCHEDULES: &str = crate::task_schedule::DUE_SCHEDULES;

/// The lock of the pruning of the change log.
pub const PRUNE_LOCK: &str = crate::cache_change_log::PRUNE_LOCK;

/// The lock of the cleanup of idempotency records.
pub const IDEMPOTENCY_CLEANUP_LOCK: &str = crate::idempotency::CLEANUP_LOCK;

/// How the catalog classifies a database error: a retryable conflict or an unexpected failure.
#[must_use]
pub fn backend_error_type(error: sqlx::Error) -> lakekeeper::service::CatalogBackendErrorType {
    crate::dbutils::backend_error(error).r#type
}
