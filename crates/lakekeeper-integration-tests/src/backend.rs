//! The catalog backend the integration tests run against, and the setup helpers of
//! [`crate::test_utils`] bound to it. Tests name the backend only through these.

use lakekeeper::service::CatalogStore;

pub use crate::test_utils::{
    TestBackend, TestWarehouseResponse, memory_io_profile, random_request_metadata,
    s3_compatible_profile,
};

#[cfg(not(lakekeeper_test_mariadb))]
pub type Backend = lakekeeper_storage_postgres::PostgresBackend;
#[cfg(lakekeeper_test_mariadb)]
pub type Backend = lakekeeper_storage_mariadb::MariaDbBackend;
pub type CatalogState = <Backend as CatalogStore>::State;
pub type SecretsState = <Backend as TestBackend>::SecretStore;
pub type TestPool = <Backend as TestBackend>::TestPool;

crate::bind_test_backend!(Backend);

#[async_trait::async_trait]
impl TestBackend for lakekeeper_storage_postgres::PostgresBackend {
    type TestPool = sqlx::PgPool;
    type SecretStore = lakekeeper_storage_postgres::SecretsState;

    async fn prepare_test_db(pool: &Self::TestPool) {
        lakekeeper_storage_postgres::migrations::migrate_core_only(pool)
            .await
            .unwrap();
        lakekeeper_storage_postgres::test_utils::require_cache_changes(pool).await;
    }

    fn test_state(pool: &Self::TestPool) -> Self::State {
        lakekeeper_storage_postgres::CatalogState::from_pools(pool.clone(), pool.clone())
    }

    fn test_secret_store(pool: &Self::TestPool) -> Self::SecretStore {
        Self::SecretStore::from_pools(pool.clone(), pool.clone())
    }

    fn secret_store(state: &Self::State) -> Self::SecretStore {
        Self::SecretStore::from_pools(state.read_pool(), state.write_pool())
    }
}

#[async_trait::async_trait]
impl TestBackend for lakekeeper_storage_mariadb::MariaDbBackend {
    type TestPool = sqlx::MySqlPool;
    type SecretStore = lakekeeper_storage_mariadb::SecretsState;

    async fn prepare_test_db(pool: &Self::TestPool) {
        lakekeeper_storage_mariadb::test_utils::migrate_database(pool)
            .await
            .unwrap();
    }

    fn test_state(pool: &Self::TestPool) -> Self::State {
        lakekeeper_storage_mariadb::test_utils::test_state(pool)
    }

    fn test_secret_store(pool: &Self::TestPool) -> Self::SecretStore {
        lakekeeper_storage_mariadb::test_utils::test_secret_store(pool)
    }

    fn secret_store(state: &Self::State) -> Self::SecretStore {
        lakekeeper_storage_mariadb::MariaDbBackend::secret_store(state)
    }
}
