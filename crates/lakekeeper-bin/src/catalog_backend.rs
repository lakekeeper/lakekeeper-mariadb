use std::sync::Arc;

use anyhow::Context;
use lakekeeper::{
    service::{
        CatalogStore, SecretStore, ServerId,
        endpoint_statistics::EndpointStatisticsSink,
        health::{HealthExt, HealthStatus},
        maintenance::MaintenanceLockGuard,
    },
    tracing,
};
use lakekeeper_storage_postgres::{
    CatalogState, PostgresAdvisoryLock, PostgresBackend, PostgresStatisticsSink, ReadWrite,
    SecretsState,
    config::{CONFIG as PG_CONFIG, DEFAULT_ENCRYPTION_KEY},
    get_reader_pool, get_writer_pool, migrations,
};
pub(crate) use migrations::MigrationState;

#[async_trait::async_trait]
pub(crate) trait CatalogBackend: CatalogStore {
    type SecretStore: SecretStore;
    type MaintenanceLock: MaintenanceLockGuard;

    async fn connect() -> anyhow::Result<Self::State>;
    async fn connect_writer() -> anyhow::Result<Self::State>;
    fn spawn_pool_metrics(state: &Self::State);
    fn secret_store(state: &Self::State) -> Self::SecretStore;
    fn statistics_sink(state: &Self::State) -> Arc<dyn EndpointStatisticsSink>;
    async fn try_acquire_maintenance_lock(
        state: &Self::State,
        key: i64,
    ) -> anyhow::Result<Option<Self::MaintenanceLock>>;
    async fn migrate() -> anyhow::Result<Migrated<Self::State>>;
    async fn migration_status() -> anyhow::Result<anyhow::Result<MigrationState>>;
    async fn health_check() -> anyhow::Result<()>;
}

#[derive(Debug)]
pub(crate) struct Migrated<S> {
    pub(crate) server_id: ServerId,
    pub(crate) state: S,
    pub(crate) namespace_path_casing_repair_pending: bool,
}

#[async_trait::async_trait]
impl CatalogBackend for PostgresBackend {
    type SecretStore = SecretsState;
    type MaintenanceLock = PostgresAdvisoryLock;

    async fn connect() -> anyhow::Result<CatalogState> {
        let read_pool = get_reader_pool(
            PG_CONFIG
                .to_pool_opts()
                .max_connections(PG_CONFIG.pg_read_pool_connections),
        )
        .await?;
        let write_pool = get_writer_pool(
            PG_CONFIG
                .to_pool_opts()
                .max_connections(PG_CONFIG.pg_write_pool_connections),
        )
        .await?;
        Ok(CatalogState::from_pools(read_pool, write_pool))
    }

    async fn connect_writer() -> anyhow::Result<CatalogState> {
        let pool = get_writer_pool(PG_CONFIG.to_pool_opts()).await?;
        Ok(CatalogState::from_pools(pool.clone(), pool))
    }

    fn spawn_pool_metrics(state: &CatalogState) {
        state.spawn_pool_metrics();
    }

    fn secret_store(state: &CatalogState) -> SecretsState {
        if PG_CONFIG.pg_encryption_key == DEFAULT_ENCRYPTION_KEY {
            tracing::warn!(
                "THIS IS UNSAFE! Using default encryption key for secrets in postgres, \
                 please set a proper key using LAKEKEEPER__PG_ENCRYPTION_KEY environment variable."
            );
        }
        SecretsState::from_pools(state.read_pool(), state.write_pool())
    }

    fn statistics_sink(state: &CatalogState) -> Arc<dyn EndpointStatisticsSink> {
        Arc::new(PostgresStatisticsSink::new(
            state.read_pool(),
            state.write_pool(),
        ))
    }

    async fn try_acquire_maintenance_lock(
        state: &CatalogState,
        key: i64,
    ) -> anyhow::Result<Option<PostgresAdvisoryLock>> {
        PostgresAdvisoryLock::try_acquire(state, key).await
    }

    async fn migrate() -> anyhow::Result<Migrated<CatalogState>> {
        let write_pool = get_writer_pool(PG_CONFIG.to_pool_opts()).await?;

        // Snapshotted before migrating so the post-migration hooks can tell what this run applied.
        // Hooks that repair data must fire once per upgrade, not on every startup.
        let applied_before = migrations::applied_versions(&write_pool).await?;

        // This embeds database migrations in the application binary so we can ensure the database
        // is migrated correctly on startup
        let server_id = migrations::migrate_core_only(&write_pool).await?;
        Ok(Migrated {
            server_id,
            state: CatalogState::from_pools(write_pool.clone(), write_pool),
            namespace_path_casing_repair_pending: !applied_before
                .contains(&migrations::NAMESPACE_PATH_CASING_REPAIR_AFTER),
        })
    }

    async fn migration_status() -> anyhow::Result<anyhow::Result<MigrationState>> {
        // Read migration status from the PRIMARY, not a read replica: a
        // lagging replica may not yet carry the `_sqlx_migrations` rows a
        // newer binary just committed to the primary, which would hide an
        // `Ahead` database (and mis-report `Complete`) and let an older
        // binary start against an incompatible schema.
        let write_pool = get_writer_pool(PG_CONFIG.to_pool_opts()).await?;
        Ok(migrations::check_migration_status(&write_pool).await)
    }

    async fn health_check() -> anyhow::Result<()> {
        let _ = &*lakekeeper::CONFIG; // ensure lakekeeper config is eager-init for parity
        let reader = get_reader_pool(PG_CONFIG.to_pool_opts().max_connections(1))
            .await
            .with_context(|| "Read pool failed.")?;
        let writer = get_writer_pool(PG_CONFIG.to_pool_opts().max_connections(1))
            .await
            .with_context(|| "Write pool failed.")?;

        let db = ReadWrite::from_pools(reader.clone(), writer.clone());
        db.update_health().await;
        db.health().await;
        let mut db_healthy = true;

        for h in db.health().await {
            tracing::info!("{:?}", h);
            db_healthy = db_healthy && matches!(h.status(), HealthStatus::Healthy);
        }
        if db_healthy {
            Ok(())
        } else {
            Err(anyhow::anyhow!("Database is not healthy."))
        }
    }
}

#[cfg(feature = "storage-mariadb")]
#[async_trait::async_trait]
impl CatalogBackend for lakekeeper_storage_mariadb::MariaDbBackend {
    type SecretStore = lakekeeper_storage_mariadb::SecretsState;
    type MaintenanceLock = lakekeeper_storage_mariadb::MariaDbMaintenanceLock;

    async fn connect() -> anyhow::Result<Self::State> {
        Self::connect().await
    }

    async fn connect_writer() -> anyhow::Result<Self::State> {
        Self::connect_writer().await
    }

    fn spawn_pool_metrics(state: &Self::State) {
        Self::spawn_pool_metrics(state);
    }

    fn secret_store(state: &Self::State) -> Self::SecretStore {
        Self::secret_store(state)
    }

    fn statistics_sink(state: &Self::State) -> Arc<dyn EndpointStatisticsSink> {
        Self::statistics_sink(state)
    }

    async fn try_acquire_maintenance_lock(
        state: &Self::State,
        key: i64,
    ) -> anyhow::Result<Option<Self::MaintenanceLock>> {
        Self::try_acquire_maintenance_lock(state, key).await
    }

    async fn migrate() -> anyhow::Result<Migrated<Self::State>> {
        Self::migrate().await.map(Into::into)
    }

    async fn migration_status() -> anyhow::Result<anyhow::Result<MigrationState>> {
        Ok(Self::migration_status()
            .await?
            .map(map_mariadb_migration_state))
    }

    async fn health_check() -> anyhow::Result<()> {
        Self::health_check().await
    }
}

#[cfg(feature = "storage-mariadb")]
impl<S> From<lakekeeper_storage_mariadb::Migrated<S>> for Migrated<S> {
    fn from(migrated: lakekeeper_storage_mariadb::Migrated<S>) -> Self {
        Self {
            server_id: migrated.server_id,
            state: migrated.state,
            namespace_path_casing_repair_pending: migrated.namespace_path_casing_repair_pending,
        }
    }
}

#[cfg(feature = "storage-mariadb")]
fn map_mariadb_migration_state(
    state: lakekeeper_storage_mariadb::MigrationState,
) -> MigrationState {
    use lakekeeper_storage_mariadb::MigrationState as MariaDbState;

    match state {
        MariaDbState::Complete => MigrationState::Complete,
        MariaDbState::Missing => MigrationState::Missing,
        MariaDbState::NoMigrationsTable => MigrationState::NoMigrationsTable,
        MariaDbState::Ahead => MigrationState::Ahead,
        MariaDbState::SchemaMismatch => MigrationState::SchemaMismatch,
    }
}

#[cfg(all(test, feature = "storage-mariadb"))]
mod tests {
    use lakekeeper_storage_mariadb::MigrationState as MariaDbState;

    use super::{Migrated, MigrationState, map_mariadb_migration_state};

    #[test]
    fn mariadb_migration_result_preserves_state_and_hook_gating() {
        let server_id = lakekeeper::service::ServerId::new_random();
        for pending in [false, true] {
            let migrated = Migrated::from(lakekeeper_storage_mariadb::Migrated {
                server_id,
                state: String::from("catalog-state"),
                namespace_path_casing_repair_pending: pending,
            });
            assert_eq!(migrated.server_id, server_id);
            assert_eq!(migrated.state, "catalog-state");
            assert_eq!(migrated.namespace_path_casing_repair_pending, pending);
        }
    }

    #[test]
    fn mariadb_migration_states_preserve_readiness_and_permanent_failures() {
        for (state, expected) in [
            (MariaDbState::Complete, MigrationState::Complete),
            (MariaDbState::Missing, MigrationState::Missing),
            (
                MariaDbState::NoMigrationsTable,
                MigrationState::NoMigrationsTable,
            ),
            (MariaDbState::Ahead, MigrationState::Ahead),
            (MariaDbState::SchemaMismatch, MigrationState::SchemaMismatch),
        ] {
            assert_eq!(
                std::mem::discriminant(&map_mariadb_migration_state(state)),
                std::mem::discriminant(&expected),
            );
        }
    }
}
