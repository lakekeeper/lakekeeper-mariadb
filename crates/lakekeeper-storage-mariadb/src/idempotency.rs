use lakekeeper::{
    WarehouseId,
    api::{ErrorModel, Result, endpoints::EndpointFlat},
    service::idempotency::{IdempotencyCheck, IdempotencyInfo, IdempotencyKey},
};
use sqlx::{MySqlConnection, MySqlPool, Row};

use crate::dbutils::{database_lock_name, error_model};

/// Name of the `GET_LOCK` lock held by the instance cleaning up expired records.
pub(crate) const CLEANUP_LOCK: &str = "idempotency-cleanup";

/// Whether the key was used before in the warehouse, for this endpoint.
///
/// Reads the primary: a client retries after a timeout, exactly when a replica is likely to lag,
/// and a replica that misses a just-committed record would re-run the mutation.
pub(crate) async fn check_idempotency_key(
    warehouse_id: WarehouseId,
    key: &IdempotencyKey,
    endpoint: EndpointFlat,
    pool: &MySqlPool,
) -> Result<IdempotencyCheck> {
    let record = sqlx::query(
        "SELECT http_status, operation FROM idempotency_record
         WHERE warehouse_id = ? AND idempotency_key = ?",
    )
    .bind(*warehouse_id)
    .bind(key.as_uuid())
    .fetch_optional(pool)
    .await
    .map_err(|e| error_model(e, "Error checking idempotency key"))?;

    // About 1% of checks start a cleanup of expired records, one instance at a time.
    if fastrand::f32() < 0.01 {
        let pool = pool.clone();
        tokio::spawn(async move { cleanup_expired(&pool).await });
    }

    let Some(record) = record else {
        return Ok(IdempotencyCheck::NewRequest);
    };
    // Keys are globally unique and never reused across operations: a replay of another
    // operation's response would have the wrong shape.
    if record.get::<String, _>("operation") != endpoint.name() {
        return Err(ErrorModel::bad_request(
            "Idempotency-Key was already used for a different operation. \
             Keys must be globally unique and must not be reused across operations.",
            "IdempotencyKeyReused",
            None,
        )
        .into());
    }
    // Only committed successes are recorded. Any other status is refused: re-running would
    // break at-most-once, and replaying it as a success would report an outcome that never
    // happened.
    match record.get::<i32, _>("http_status") {
        200..300 => Ok(IdempotencyCheck::Replay),
        status => {
            tracing::error!(
                warehouse_id = %warehouse_id,
                idempotency_key = %key.as_uuid(),
                status,
                "Idempotency record holds a non-success status, which the write path cannot produce"
            );
            Err(ErrorModel::internal(
                "Idempotency record holds an unexpected status and cannot be replayed.",
                "CorruptIdempotencyRecord",
                None,
            )
            .into())
        }
    }
}

/// Deletes up to 1000 records past their retention, unless another instance is at it.
async fn cleanup_expired(pool: &MySqlPool) {
    // A retention past chrono's range is unreachable from the configuration; skipping keeps
    // records rather than deleting them inside their advertised lifetime.
    let max_age = lakekeeper::CONFIG.idempotency.total_retention();
    let Ok(max_age) = chrono::Duration::from_std(max_age) else {
        tracing::error!(
            max_age_secs = max_age.as_secs(),
            "Idempotency retention exceeds the representable range; skipping cleanup"
        );
        return;
    };
    let mut conn = match pool.acquire().await {
        Ok(conn) => conn,
        Err(e) => {
            tracing::warn!(error = %e, "Failed to clean up idempotency records");
            return;
        }
    };
    match delete_expired(&mut conn, chrono::Utc::now() - max_age).await {
        Ok(Some(0) | None) => {}
        Ok(Some(count)) => tracing::debug!(count, "Cleaned up expired idempotency records"),
        Err(e) => tracing::warn!(error = %e, "Failed to clean up idempotency records"),
    }
}

/// `None` when another instance holds the cleanup lock.
async fn delete_expired(
    conn: &mut MySqlConnection,
    cutoff: chrono::DateTime<chrono::Utc>,
) -> sqlx::Result<Option<u64>> {
    let lock = database_lock_name(conn, CLEANUP_LOCK).await?;
    let locked: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK(?, 0)")
        .bind(&lock)
        .fetch_one(&mut *conn)
        .await?;
    if locked != Some(1) {
        return Ok(None);
    }
    let deleted = sqlx::query("DELETE FROM idempotency_record WHERE created_at < ? LIMIT 1000")
        .bind(cutoff.naive_utc())
        .execute(&mut *conn)
        .await
        .map(|r| r.rows_affected());
    sqlx::query("SELECT RELEASE_LOCK(?)")
        .bind(&lock)
        .execute(&mut *conn)
        .await?;
    deleted.map(Some)
}

/// Records the key for the committed request. Returns whether it was new.
pub(crate) async fn try_insert_idempotency_key(
    warehouse_id: WarehouseId,
    info: &IdempotencyInfo,
    conn: &mut MySqlConnection,
) -> Result<bool> {
    let error = |e| error_model(e, "Error inserting idempotency key");
    // Read first: the affected-row count cannot tell a duplicate from an insert.
    let existing = sqlx::query(
        "SELECT 1 FROM idempotency_record
         WHERE warehouse_id = ? AND idempotency_key = ? FOR UPDATE",
    )
    .bind(*warehouse_id)
    .bind(info.key.as_uuid())
    .fetch_optional(&mut *conn)
    .await
    .map_err(error)?;
    if existing.is_some() {
        return Ok(false);
    }
    let inserted = sqlx::query(
        "INSERT INTO idempotency_record (idempotency_key, warehouse_id, operation, http_status)
         VALUES (?, ?, ?, ?)",
    )
    .bind(info.key.as_uuid())
    .bind(*warehouse_id)
    .bind(info.endpoint.name())
    .bind(i32::from(info.http_status.as_u16()))
    .execute(&mut *conn)
    .await;
    match inserted {
        Ok(_) => Ok(true),
        // Recorded concurrently since the read.
        Err(e)
            if e.as_database_error()
                .is_some_and(|db| db.is_unique_violation()) =>
        {
            Ok(false)
        }
        Err(e) => Err(error(e).into()),
    }
}
