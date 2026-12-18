//! MariaDB catalog backend for Lakekeeper (preview). Requires MariaDB 13.0 or newer
//! with InnoDB tables.
//!
//! `UUID` columns arrive as text: read them as [`uuid::fmt::Hyphenated`], not `Uuid`, which
//! sqlx decodes from 16 bytes on MySQL.

use std::{sync::Arc, time::Duration};

use anyhow::{Context, anyhow};
use async_trait::async_trait;
use lakekeeper::{
    api::{ErrorModel, Result},
    service::{
        COMMIT_STATE_UNKNOWN_ERROR_TYPE, StateOrTransaction, StateOrTransactionEnum, Transaction,
        health::{Health, HealthExt, HealthStatus},
        maintenance::MaintenanceLockGuard,
    },
};
use sqlx::{MySqlPool, mysql::MySqlPoolOptions};
use tokio::sync::RwLock;

use crate::config::CONFIG;

mod backend;
mod cache_change_log;
mod catalog;
pub mod config;
mod dbutils;
mod grant;
mod idempotency;
mod migrations;
mod namespace;
mod normalized_schema;
mod pagination;
mod project;
mod role;
mod role_assignment;
mod secrets;
mod server;
mod statistics;
mod table_metadata_parts;
mod tabular;
mod tag;
mod task_schedule;
mod tasks;
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
mod user;
mod warehouse;

pub use backend::{Migrated, MigrationState};
#[cfg(feature = "test-utils")]
pub use normalized_schema::IcebergTypeKind;
pub use secrets::SecretsState;
pub use statistics::MariaDbStatisticsSink;

#[derive(Debug, Clone)]
pub struct MariaDbBackend {}

/// Pool options shared by the read and write pools. Every connection uses READ COMMITTED,
/// which the catalog queries are written for (MariaDB defaults to REPEATABLE READ), and UTC.
fn pool_options(max_connections: u32) -> MySqlPoolOptions {
    MySqlPoolOptions::new()
        .max_connections(max_connections)
        .acquire_timeout(Duration::from_secs(CONFIG.mariadb_acquire_timeout))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
                    .execute(&mut *conn)
                    .await?;
                sqlx::query("SET SESSION time_zone = '+00:00'")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
}

async fn connect_pool(
    url: Option<&String>,
    which: &str,
    setting: &str,
    max: u32,
) -> anyhow::Result<MySqlPool> {
    let url = url.ok_or_else(|| anyhow!("{setting} is not set"))?;
    let pool = pool_options(max)
        .connect(url)
        .await
        .with_context(|| format!("Error creating {which} pool."))?;
    dbutils::ensure_supported_server(&pool)
        .await
        .with_context(|| format!("The {which} database is not supported."))?;
    Ok(pool)
}

/// The pool for reads: the read URL, or the write URL when there is no read URL.
///
/// # Errors
/// Returns an error if the pool cannot be created.
pub async fn get_reader_pool(max_connections: u32) -> anyhow::Result<MySqlPool> {
    connect_pool(
        CONFIG
            .mariadb_database_url_read
            .as_ref()
            .or(CONFIG.mariadb_database_url_write.as_ref()),
        "read",
        "LAKEKEEPER__MARIADB_DATABASE_URL_WRITE",
        max_connections,
    )
    .await
}

/// # Errors
/// Returns an error if the pool cannot be created.
pub async fn get_writer_pool(max_connections: u32) -> anyhow::Result<MySqlPool> {
    connect_pool(
        CONFIG.mariadb_database_url_write.as_ref(),
        "write",
        "LAKEKEEPER__MARIADB_DATABASE_URL_WRITE",
        max_connections,
    )
    .await
}

#[derive(Debug)]
pub struct MariaDbTransaction {
    transaction: sqlx::Transaction<'static, sqlx::MySql>,
}

type MariaDbTransactionType<'a> = &'a mut sqlx::Transaction<'static, sqlx::MySql>;

#[async_trait]
impl Transaction<CatalogState> for MariaDbTransaction {
    type Transaction<'a> = MariaDbTransactionType<'a>;

    async fn begin_write(db_state: CatalogState) -> Result<Self> {
        let transaction = db_state
            .write_pool()
            .begin()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error starting transaction"))?;
        Ok(Self { transaction })
    }

    async fn begin_read(db_state: CatalogState) -> Result<Self> {
        let transaction = db_state
            .read_pool()
            .begin_with("START TRANSACTION READ ONLY")
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error starting transaction"))?;
        Ok(Self { transaction })
    }

    async fn commit(self) -> Result<()> {
        self.transaction.commit().await.map_err(|e| {
            if matches!(e, sqlx::Error::Io(_)) {
                ErrorModel::internal(
                    "Outcome of the transaction commit is unknown",
                    COMMIT_STATE_UNKNOWN_ERROR_TYPE,
                    Some(Box::new(e)),
                )
            } else {
                crate::dbutils::error_model(e, "Error committing transaction")
            }
        })?;
        Ok(())
    }

    async fn rollback(self) -> Result<()> {
        self.transaction
            .rollback()
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error rolling back transaction"))?;
        Ok(())
    }

    fn transaction(&mut self) -> Self::Transaction<'_> {
        &mut self.transaction
    }
}

#[derive(Clone, Debug)]
pub struct ReadWrite {
    pub(crate) read_pool: MySqlPool,
    pub(crate) write_pool: MySqlPool,
    pub(crate) health: Arc<RwLock<Vec<Health>>>,
}

#[async_trait]
impl HealthExt for ReadWrite {
    async fn health(&self) -> Vec<Health> {
        self.health.read().await.clone()
    }

    async fn update_health(&self) {
        let read = pool_health(&self.read_pool).await;
        let write = pool_health(&self.write_pool).await;
        let mut lock = self.health.write().await;
        lock.clear();
        lock.extend([
            Health::now("read_pool", read),
            Health::now("write_pool", write),
        ]);
    }
}

impl ReadWrite {
    #[must_use]
    pub fn from_pools(read_pool: MySqlPool, write_pool: MySqlPool) -> Self {
        Self {
            read_pool,
            write_pool,
            health: Arc::new(RwLock::new(vec![
                Health::now("read_pool", HealthStatus::Unknown),
                Health::now("write_pool", HealthStatus::Unknown),
            ])),
        }
    }
}

async fn pool_health(pool: &MySqlPool) -> HealthStatus {
    match sqlx::query("SELECT 1").fetch_one(pool).await {
        Ok(_) => HealthStatus::Healthy,
        Err(e) => {
            tracing::warn!(?e, ?pool, "Pool is unhealthy");
            HealthStatus::Unhealthy
        }
    }
}

#[derive(Clone, Debug)]
pub struct CatalogState {
    pub read_write: ReadWrite,
}

#[async_trait]
impl HealthExt for CatalogState {
    async fn health(&self) -> Vec<Health> {
        self.read_write.health().await
    }

    async fn update_health(&self) {
        self.read_write.update_health().await;
    }
}

impl CatalogState {
    #[must_use]
    pub fn from_pools(read_pool: MySqlPool, write_pool: MySqlPool) -> Self {
        Self {
            read_write: ReadWrite::from_pools(read_pool, write_pool),
        }
    }

    #[must_use]
    pub fn read_pool(&self) -> MySqlPool {
        self.read_write.read_pool.clone()
    }

    #[must_use]
    pub fn write_pool(&self) -> MySqlPool {
        self.read_write.write_pool.clone()
    }
}

impl<'txn> StateOrTransaction<CatalogState, MariaDbTransactionType<'txn>> for CatalogState {
    fn as_enum_mut<'b>(
        &'b mut self,
    ) -> StateOrTransactionEnum<'b, CatalogState, MariaDbTransactionType<'txn>> {
        StateOrTransactionEnum::State(self.clone())
    }
}

impl<'txn> StateOrTransaction<CatalogState, MariaDbTransactionType<'txn>>
    for MariaDbTransactionType<'txn>
{
    fn as_enum_mut<'b>(
        &'b mut self,
    ) -> StateOrTransactionEnum<'b, CatalogState, MariaDbTransactionType<'txn>> {
        StateOrTransactionEnum::Transaction(self)
    }
}

/// A named lock (`GET_LOCK`) held for the lifetime of the value. `GET_LOCK` belongs to
/// the connection, so the guard keeps its connection and closes it on drop; returning it
/// to the pool would leave the lock held.
#[must_use = "lock is released when guard is dropped"]
#[derive(Debug)]
pub struct MariaDbMaintenanceLock {
    _conn: sqlx::pool::PoolConnection<sqlx::MySql>,
}

impl MaintenanceLockGuard for MariaDbMaintenanceLock {}

impl MariaDbMaintenanceLock {
    /// Returns `Ok(None)` when another connection holds the lock for `key`.
    ///
    /// # Errors
    /// Connection acquisition or query failure.
    pub async fn try_acquire(state: &CatalogState, key: i64) -> anyhow::Result<Option<Self>> {
        let mut conn = state
            .write_pool()
            .acquire()
            .await
            .context("maintenance lock: failed to acquire pool conn")?;
        let lock = crate::dbutils::database_lock_name(&mut conn, &format!("maintenance-{key}"))
            .await
            .context("maintenance lock: failed to name the lock")?;
        let acquired: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
            .bind(lock)
            .fetch_one(&mut *conn)
            .await
            .context("maintenance lock: GET_LOCK failed")?;
        if acquired == Some(1) {
            conn.close_on_drop();
            Ok(Some(Self { _conn: conn }))
        } else {
            Ok(None)
        }
    }
}
