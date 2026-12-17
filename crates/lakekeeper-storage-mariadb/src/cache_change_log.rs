//! The cache change log: which cache keys each transaction changed.
//!
//! MariaDB exposes no transaction ids or snapshots, so the reader cannot tell which rows
//! were committed since the previous poll the way the Postgres reader does. It reads above a
//! floor of settled ids, returns the rows it has not returned before, and moves the floor
//! past rows older than [`SETTLE_AFTER`]. A transaction that stays open longer than that
//! after recording its change can be missed; the cache TTL bounds the staleness.

use std::{collections::BTreeSet, time::Duration};

use lakekeeper::service::cache_invalidation::{
    self, CacheChangeLog, ChangeLogError, ChangeSet, LoggedChange, PollOutcome, ResetReason,
};
use sqlx::{MySqlConnection, MySqlPool, QueryBuilder, Row};

use crate::dbutils::json_from_db;

/// The most keys one change-log row carries. A larger key set is split into several rows.
const KEYS_PER_ROW: usize = 1000;
/// The most rows one poll returns; more is an overflow.
const POLL_MAX_ROWS: usize = 1000;
/// Age after which a row's id is treated as settled: no lower id commits later.
const SETTLE_AFTER: Duration = Duration::from_secs(30);
/// The most rows one delete statement of a pruning run removes.
const PRUNE_BATCH_ROWS: u64 = 10_000;
/// Name of the `GET_LOCK` lock held by the instance that prunes.
pub(crate) const PRUNE_LOCK: &str = "cache-change-log-prune";

/// Records `change_set` in the transaction open on `conn`, in rows of at most 1000 keys.
/// Nothing is recorded while [`cache_invalidation::recording_enabled`] is off.
pub(crate) async fn record_cache_changes(
    change_set: &ChangeSet,
    conn: &mut MySqlConnection,
) -> sqlx::Result<()> {
    if !cache_invalidation::recording_enabled() || change_set.is_empty() {
        return Ok(());
    }
    let mut rows: Vec<(String, String)> = Vec::new();
    for (domain, domain_keys) in change_set.encoded() {
        let Some(domain_keys) = domain_keys else {
            rows.push((domain.as_str().to_string(), "[]".to_string()));
            continue;
        };
        let domain_keys: Vec<&str> = domain_keys.collect();
        for chunk in domain_keys.chunks(KEYS_PER_ROW) {
            rows.push((
                domain.as_str().to_string(),
                serde_json::to_string(chunk).unwrap_or_else(|_| "[]".to_string()),
            ));
        }
    }
    QueryBuilder::new("INSERT INTO cache_change_log (domain, `keys`) ")
        .push_values(rows, |mut row, (domain, keys)| {
            row.push_bind(domain).push_bind(keys);
        })
        .build()
        .execute(conn)
        .await?;
    Ok(())
}

pub(crate) struct MariaDbCacheChangeLog {
    pool: MySqlPool,
    /// Every id at or below it was returned or will never be; `None` before the first poll.
    floor: Option<i64>,
    /// Ids above `floor` already returned.
    returned: BTreeSet<i64>,
}

impl MariaDbCacheChangeLog {
    pub(crate) fn for_state(state: &crate::CatalogState) -> Self {
        Self {
            pool: state.write_pool(),
            floor: None,
            returned: BTreeSet::new(),
        }
    }

    /// The first poll. Rows that exist now are not changes, but a transaction that has not
    /// committed yet may commit a row with an id below the newest one. The floor therefore starts
    /// below the rows that may still be waiting, and the ids visible above it count as returned.
    async fn start(
        &mut self,
        conn: &mut MySqlConnection,
        max_id: i64,
    ) -> Result<PollOutcome, ChangeLogError> {
        let settled_max: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(id), 0) FROM cache_change_log
             WHERE changed_at < UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND",
        )
        .bind(i64::try_from(SETTLE_AFTER.as_micros()).unwrap_or(i64::MAX))
        .fetch_one(&mut *conn)
        .await
        .map_err(query_error)?;
        let visible: Vec<i64> =
            sqlx::query_scalar("SELECT id FROM cache_change_log WHERE id > ? ORDER BY id LIMIT ?")
                .bind(settled_max)
                .bind(u64::try_from(POLL_MAX_ROWS + 1).unwrap_or(u64::MAX))
                .fetch_all(&mut *conn)
                .await
                .map_err(query_error)?;
        if visible.len() > POLL_MAX_ROWS {
            self.floor = Some(max_id);
        } else {
            self.floor = Some(settled_max.min(max_id));
            self.returned = visible.into_iter().collect();
        }
        Ok(PollOutcome::Changes(Vec::new()))
    }

    fn reset(&mut self, max_id: i64, reason: ResetReason) -> PollOutcome {
        self.floor = Some(max_id);
        self.returned.clear();
        PollOutcome::Reset(reason)
    }
}

fn query_error(e: sqlx::Error) -> ChangeLogError {
    ChangeLogError::Query(Box::new(e))
}

#[async_trait::async_trait]
impl CacheChangeLog for MariaDbCacheChangeLog {
    async fn poll(&mut self) -> Result<PollOutcome, ChangeLogError> {
        let mut conn = self.pool.acquire().await.map_err(query_error)?;
        let (read_only, max_id): (i64, i64) = sqlx::query_as(
            "SELECT CAST(@@read_only IN ('ON', '1') AS SIGNED), COALESCE(MAX(id), 0) FROM cache_change_log",
        )
        .fetch_one(&mut *conn)
        .await
        .map_err(query_error)?;
        if read_only != 0 {
            return Err(ChangeLogError::Standby);
        }
        let Some(floor) = self.floor else {
            return self.start(&mut conn, max_id).await;
        };
        if max_id < floor {
            return Ok(self.reset(max_id, ResetReason::TransactionIdsWentBack));
        }

        let rows = sqlx::query(
            "SET STATEMENT max_statement_time = 10 FOR
             SELECT id, domain, `keys`,
                 changed_at < UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND AS settled
             FROM cache_change_log WHERE id > ? ORDER BY id LIMIT ?",
        )
        .bind(i64::try_from(SETTLE_AFTER.as_micros()).unwrap_or(i64::MAX))
        .bind(floor)
        .bind(u64::try_from(POLL_MAX_ROWS + 1).unwrap_or(u64::MAX))
        .fetch_all(&mut *conn)
        .await
        .map_err(query_error)?;
        if rows.len() > POLL_MAX_ROWS {
            return Ok(self.reset(max_id, ResetReason::Overflow));
        }

        // Decode the whole batch before anything is marked as returned: a row that fails to
        // decode makes the poll fail, and the retry must see every row of this batch again.
        let mut decoded = Vec::with_capacity(rows.len());
        let mut new_floor = floor;
        let mut settled_prefix = true;
        for row in &rows {
            let id: i64 = row.get("id");
            let keys =
                json_from_db(row.get("keys")).map_err(|e| ChangeLogError::Query(Box::new(e)))?;
            decoded.push((
                id,
                LoggedChange {
                    domain: row.get("domain"),
                    keys,
                },
            ));
            settled_prefix = settled_prefix && row.get::<bool, _>("settled");
            if settled_prefix {
                new_floor = id;
            }
        }
        let changes = decoded
            .into_iter()
            .filter_map(|(id, change)| self.returned.insert(id).then_some(change))
            .collect();
        self.floor = Some(new_floor);
        self.returned.retain(|id| *id > new_floor);
        Ok(PollOutcome::Changes(changes))
    }
}

/// One pruning run: deletes the rows older than `retention`. Returns the number of rows
/// deleted, or `None` when another instance is pruning.
pub(crate) async fn prune(pool: &MySqlPool, retention: Duration) -> sqlx::Result<Option<u64>> {
    let mut conn = pool.acquire().await?;
    // The run is wrapped in a timeout and cancelled on shutdown. A cancelled run must not hand
    // a connection that still holds the named lock back to the pool: it is closed instead.
    conn.close_on_drop();
    let lock = crate::dbutils::database_lock_name(&mut conn, PRUNE_LOCK).await?;
    let locked: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
        .bind(&lock)
        .fetch_one(&mut *conn)
        .await?;
    if locked != Some(1) {
        return Ok(None);
    }
    let deleted = delete_old_rows(&mut conn, retention).await;
    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&lock)
        .execute(&mut *conn)
        .await?;
    deleted.map(Some)
}

async fn delete_old_rows(conn: &mut MySqlConnection, retention: Duration) -> sqlx::Result<u64> {
    let retention_micros = i64::try_from(retention.as_micros()).unwrap_or(i64::MAX);
    let mut deleted = 0;
    loop {
        let rows = sqlx::query(
            "DELETE FROM cache_change_log
             WHERE changed_at < UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND
             ORDER BY id LIMIT ?",
        )
        .bind(retention_micros)
        .bind(PRUNE_BATCH_ROWS)
        .execute(&mut *conn)
        .await?
        .rows_affected();
        deleted += rows;
        if rows < PRUNE_BATCH_ROWS {
            return Ok(deleted);
        }
    }
}
