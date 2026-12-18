use std::sync::Arc;

use anyhow::Context;
use lakekeeper::service::{
    ServerId,
    endpoint_statistics::EndpointStatisticsSink,
    health::{HealthExt, HealthStatus},
};

use crate::{
    CatalogState, MariaDbBackend, MariaDbMaintenanceLock, MariaDbStatisticsSink, ReadWrite,
    SecretsState,
    config::{CONFIG, DEFAULT_ENCRYPTION_KEY},
    get_reader_pool, get_writer_pool, migrations,
};

#[derive(Debug)]
pub struct Migrated<S> {
    pub server_id: ServerId,
    pub state: S,
    pub namespace_path_casing_repair_pending: bool,
}

#[derive(Debug, Copy, Clone)]
pub enum MigrationState {
    Complete,
    Missing,
    NoMigrationsTable,
    Ahead,
    SchemaMismatch,
}

impl MariaDbBackend {
    pub async fn connect() -> anyhow::Result<CatalogState> {
        let (read, write) = tokio::try_join!(
            get_reader_pool(CONFIG.mariadb_read_pool_connections),
            get_writer_pool(CONFIG.mariadb_write_pool_connections),
        )?;
        Ok(CatalogState::from_pools(read, write))
    }

    pub async fn connect_writer() -> anyhow::Result<CatalogState> {
        let pool = get_writer_pool(CONFIG.mariadb_write_pool_connections).await?;
        Ok(CatalogState::from_pools(pool.clone(), pool))
    }

    pub fn spawn_pool_metrics(_state: &CatalogState) {}

    pub fn secret_store(state: &CatalogState) -> SecretsState {
        if CONFIG.mariadb_encryption_key == DEFAULT_ENCRYPTION_KEY {
            tracing::warn!(
                "THIS IS UNSAFE! Using default encryption key for secrets in MariaDB, \
                 please set a proper key using LAKEKEEPER__MARIADB_ENCRYPTION_KEY environment variable."
            );
        }
        SecretsState::from_pools(state.read_pool(), state.write_pool())
    }

    pub fn statistics_sink(state: &CatalogState) -> Arc<dyn EndpointStatisticsSink> {
        Arc::new(MariaDbStatisticsSink::new(
            state.read_pool(),
            state.write_pool(),
        ))
    }

    pub async fn try_acquire_maintenance_lock(
        state: &CatalogState,
        key: i64,
    ) -> anyhow::Result<Option<MariaDbMaintenanceLock>> {
        MariaDbMaintenanceLock::try_acquire(state, key).await
    }

    pub async fn migrate() -> anyhow::Result<Migrated<CatalogState>> {
        let state = Self::connect_writer().await?;
        let server_id = migrations::migrate(&state.write_pool()).await?;
        Ok(Migrated {
            server_id,
            state,
            // The casing repair fixes data written by old Postgres versions; a MariaDB
            // catalog never has it.
            namespace_path_casing_repair_pending: false,
        })
    }

    pub async fn migration_status() -> anyhow::Result<anyhow::Result<MigrationState>> {
        let state = Self::connect_writer().await?;
        Ok(migrations::migration_status(&state.write_pool()).await)
    }

    pub async fn health_check() -> anyhow::Result<()> {
        let _ = &*lakekeeper::CONFIG; // ensure lakekeeper config is eager-init for parity
        let (reader, writer) = tokio::try_join!(
            async { get_reader_pool(1).await.context("Read pool failed.") },
            async { get_writer_pool(1).await.context("Write pool failed.") },
        )?;

        let db = ReadWrite::from_pools(reader, writer);
        db.update_health().await;
        let health = db.health().await;
        for h in &health {
            tracing::info!("{h:?}");
        }
        anyhow::ensure!(
            health
                .iter()
                .all(|h| matches!(h.status(), HealthStatus::Healthy)),
            "Database is not healthy."
        );
        Ok(())
    }
}
