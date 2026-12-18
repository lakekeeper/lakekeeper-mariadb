use std::sync::Arc;

use chrono::{DateTime, NaiveDateTime, SubsecRound, Utc};
use lakekeeper::{
    ProjectId, WarehouseId,
    service::{
        CatalogBackendError, CatalogBackendErrorType,
        tasks::{
            EnqueueOutcome, MaterializedTick, ProjectTaskScheduleState, TaskQueueName,
            TaskSchedule, TaskScheduleCondition, TaskScheduleConditionFailedError,
            TaskScheduleFilter, TaskScheduleId, TaskScheduleNotFoundError,
            TaskScheduleScopeNotFoundError, TaskScheduleSpecVersionUnsupportedError,
            TaskScheduleStoreError, TaskScheduleUpsert, TriggerTaskScheduleError,
            UpsertTaskScheduleError, due_tick, first_tick_at_or_after,
        },
    },
};
use sqlx::{MySqlConnection, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

use crate::dbutils::{backend_error, json_from_db};

/// The `spec_version` this server writes, lists and materializes: interval and anchor.
const SPEC_VERSION: i16 = 1;

/// Attempts of a write that loses to concurrent changes before it gives up.
const MAX_WRITE_ATTEMPTS: usize = 3;

const SCHEDULE_COLUMNS: &str = "schedule_id, project_id, warehouse_id, queue_name, schedule_key, \
    interval_seconds, anchor, payload, enabled, next_run_at, missed_runs, created_at, updated_at";

#[derive(thiserror::Error, Debug)]
#[error("Gave up after {MAX_WRITE_ATTEMPTS} attempts, each lost to a concurrent change")]
struct RetriesExhaustedError;

fn utc(value: NaiveDateTime) -> DateTime<Utc> {
    value.and_utc()
}

fn schedule_from_row(row: &MySqlRow) -> Result<TaskSchedule, CatalogBackendError> {
    Ok(TaskSchedule {
        schedule_id: row.get::<Hyphenated, _>("schedule_id").into_uuid().into(),
        project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
        warehouse_id: row
            .get::<Option<Hyphenated>, _>("warehouse_id")
            .map(|id| WarehouseId::from(id.into_uuid())),
        queue_name: row.get::<String, _>("queue_name").into(),
        schedule_key: row.get("schedule_key"),
        interval: chrono::Duration::seconds(row.get("interval_seconds")),
        anchor: utc(row.get("anchor")),
        payload: json_from_db(row.get("payload")).map_err(CatalogBackendError::new_unexpected)?,
        enabled: row.get("enabled"),
        next_run_at: utc(row.get("next_run_at")),
        missed_runs: row.get("missed_runs"),
        created_at: utc(row.get("created_at")),
        updated_at: row.get::<Option<NaiveDateTime>, _>("updated_at").map(utc),
    })
}

struct StoredSchedule {
    schedule_id: Uuid,
    anchor: DateTime<Utc>,
    interval_seconds: i64,
    enabled: bool,
    next_run_at: DateTime<Utc>,
    spec_version: i16,
    now: DateTime<Utc>,
}

pub(crate) async fn upsert_task_schedule(
    conn: &mut MySqlConnection,
    schedule: TaskScheduleUpsert,
) -> Result<TaskSchedule, UpsertTaskScheduleError> {
    let TaskScheduleUpsert {
        project_id,
        warehouse_id,
        queue_name,
        schedule_key,
        interval,
        anchor,
        payload,
        enabled,
        condition,
    } = schedule;
    // Stored and compared at microsecond precision.
    let anchor = anchor.map(|anchor| anchor.trunc_subsecs(6));
    let interval_seconds = interval.num_seconds();
    let warehouse_id = warehouse_id.map(Uuid::from);
    let payload = payload.map(|p| p.to_string());

    for _ in 0..MAX_WRITE_ATTEMPTS {
        let stored = sqlx::query(
            "SELECT schedule_id, anchor, interval_seconds, enabled, next_run_at, spec_version,
                UTC_TIMESTAMP(6) AS now
             FROM task_schedule
             WHERE schedule_id = task_schedule_id(?, ?, ?, ?)
             FOR UPDATE",
        )
        .bind(project_id.as_str())
        .bind(warehouse_id)
        .bind(queue_name.as_str())
        .bind(&schedule_key)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend_error)?
        .map(|row| StoredSchedule {
            schedule_id: row.get::<Hyphenated, _>("schedule_id").into_uuid(),
            anchor: utc(row.get("anchor")),
            interval_seconds: row.get("interval_seconds"),
            enabled: row.get("enabled"),
            next_run_at: utc(row.get("next_run_at")),
            spec_version: row.get("spec_version"),
            now: utc(row.get("now")),
        });

        let now = match &stored {
            Some(stored) => stored.now,
            None => {
                // Takes the locks of the insert's foreign key checks, in their order, so a scope
                // deleted meanwhile returns an error and leaves the transaction usable.
                let scope = sqlx::query(
                    "SELECT UTC_TIMESTAMP(6) AS now,
                        (SELECT TRUE FROM project WHERE project_id = ? LOCK IN SHARE MODE)
                            AS project_exists,
                        (SELECT TRUE FROM warehouse WHERE warehouse_id = ? AND project_id = ?
                            LOCK IN SHARE MODE) AS warehouse_exists",
                )
                .bind(project_id.as_str())
                .bind(warehouse_id)
                .bind(project_id.as_str())
                .fetch_one(&mut *conn)
                .await
                .map_err(backend_error)?;
                let scope_exists = scope.get::<Option<bool>, _>("project_exists").is_some()
                    && (warehouse_id.is_none()
                        || scope.get::<Option<bool>, _>("warehouse_exists").is_some());
                if !scope_exists {
                    return Err(TaskScheduleScopeNotFoundError {
                        project_id,
                        warehouse_id: warehouse_id.map(WarehouseId::from),
                        stack: Vec::new(),
                    }
                    .into());
                }
                utc(scope.get("now"))
            }
        };
        if let Some(stored) = &stored
            && stored.spec_version > SPEC_VERSION
        {
            return Err(TaskScheduleSpecVersionUnsupportedError {
                queue_name,
                schedule_key,
                stack: Vec::new(),
            }
            .into());
        }
        let condition_holds = match (condition, &stored) {
            (None, _) => true,
            (Some(TaskScheduleCondition::Absent), stored) => stored.is_none(),
            (Some(TaskScheduleCondition::Interval(expected)), Some(stored)) => {
                stored.interval_seconds == expected.num_seconds()
            }
            (Some(TaskScheduleCondition::Interval(_)), None) => false,
        };
        if !condition_holds {
            return Err(TaskScheduleConditionFailedError {
                queue_name,
                schedule_key,
                stack: Vec::new(),
            }
            .into());
        }

        // A new schedule, a changed anchor or interval, or enabling a disabled schedule times
        // the next run to the first tick at or after now. Anything else keeps it.
        let new_anchor = anchor
            .or(stored.as_ref().map(|stored| stored.anchor))
            .unwrap_or(now);
        let next_run_at = match &stored {
            Some(stored)
                if stored.interval_seconds == interval_seconds
                    && stored.anchor == new_anchor
                    && (stored.enabled || enabled != Some(true)) =>
            {
                stored.next_run_at
            }
            _ => first_tick_at_or_after(new_anchor, interval_seconds, now)
                .map_err(CatalogBackendError::new_unexpected)?,
        };

        if let Some(stored) = stored {
            // Read back after the update: MariaDB returns no row from `UPDATE ... RETURNING`
            // when nothing changed.
            sqlx::query(
                "UPDATE task_schedule
                 SET interval_seconds = ?, anchor = ?, payload = COALESCE(?, payload),
                     enabled = COALESCE(?, enabled), next_run_at = ?, spec_version = ?
                 WHERE schedule_id = ?",
            )
            .bind(interval_seconds)
            .bind(new_anchor.naive_utc())
            .bind(&payload)
            .bind(enabled)
            .bind(next_run_at.naive_utc())
            .bind(SPEC_VERSION)
            .bind(stored.schedule_id)
            .execute(&mut *conn)
            .await
            .map_err(backend_error)?;
            // `AssertSqlSafe`: the only interpolation is the `SCHEDULE_COLUMNS` constant.
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {SCHEDULE_COLUMNS} FROM task_schedule WHERE schedule_id = ?"
            )))
            .bind(stored.schedule_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(backend_error)?;
            return Ok(schedule_from_row(&row)?);
        }

        let sql = format!(
            "INSERT INTO task_schedule (schedule_id, project_id, warehouse_id, queue_name,
                 schedule_key, interval_seconds, anchor, payload, enabled, next_run_at, spec_version)
             VALUES (task_schedule_id(?, ?, ?, ?), ?, ?, ?, ?, ?, ?, COALESCE(?, '{{}}'),
                 COALESCE(?, TRUE), ?, ?)
             RETURNING {SCHEDULE_COLUMNS}"
        );
        // `AssertSqlSafe`: the only interpolation is the `SCHEDULE_COLUMNS` constant.
        let inserted = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(project_id.as_str())
            .bind(warehouse_id)
            .bind(queue_name.as_str())
            .bind(&schedule_key)
            .bind(project_id.as_str())
            .bind(warehouse_id)
            .bind(queue_name.as_str())
            .bind(&schedule_key)
            .bind(interval_seconds)
            .bind(new_anchor.naive_utc())
            .bind(&payload)
            .bind(enabled)
            .bind(next_run_at.naive_utc())
            .bind(SPEC_VERSION)
            .fetch_all(&mut *conn)
            .await
            .map(crate::dbutils::first_row)
            .and_then(|row| row.ok_or(sqlx::Error::RowNotFound));
        match inserted {
            Ok(row) => return Ok(schedule_from_row(&row)?),
            // Created concurrently. Read it again, locked.
            Err(e)
                if e.as_database_error()
                    .is_some_and(|db| db.is_unique_violation()) => {}
            Err(e) => return Err(backend_error(e).into()),
        }
    }
    Err(CatalogBackendError::new(
        RetriesExhaustedError,
        CatalogBackendErrorType::ConcurrentModification,
    )
    .into())
}

pub(crate) async fn delete_warehouse_task_schedules(
    conn: &mut MySqlConnection,
    warehouse_id: WarehouseId,
) -> Result<(), TaskScheduleStoreError> {
    sqlx::query("DELETE FROM task_schedule WHERE warehouse_id = ?")
        .bind(*warehouse_id)
        .execute(conn)
        .await
        .map_err(backend_error)?;
    Ok(())
}

pub(crate) async fn list_task_schedules(
    conn: &mut MySqlConnection,
    filter: &TaskScheduleFilter,
) -> Result<Vec<TaskSchedule>, TaskScheduleStoreError> {
    // `AssertSqlSafe`: the only interpolation is the `SCHEDULE_COLUMNS` constant.
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {SCHEDULE_COLUMNS} FROM task_schedule
         WHERE project_id = ? AND (? IS NULL OR warehouse_id = ?)
         AND (? IS NULL OR queue_name = ?) AND (? IS NULL OR schedule_key = ?)
         AND spec_version <= ?
         ORDER BY schedule_id"
    )))
    .bind(filter.project_id.as_str())
    .bind(filter.warehouse_id.map(Uuid::from))
    .bind(filter.warehouse_id.map(Uuid::from))
    .bind(filter.queue_name.as_ref().map(|q| q.as_str()))
    .bind(filter.queue_name.as_ref().map(|q| q.as_str()))
    .bind(filter.schedule_key.as_deref())
    .bind(filter.schedule_key.as_deref())
    .bind(SPEC_VERSION)
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    Ok(rows
        .iter()
        .map(schedule_from_row)
        .collect::<Result<_, _>>()?)
}

pub(crate) async fn delete_task_schedule(
    conn: &mut MySqlConnection,
    schedule_id: TaskScheduleId,
) -> Result<bool, TaskScheduleStoreError> {
    let deleted = sqlx::query("DELETE FROM task_schedule WHERE schedule_id = ?")
        .bind(*schedule_id)
        .execute(conn)
        .await
        .map_err(backend_error)?;
    Ok(deleted.rows_affected() == 1)
}

pub(crate) async fn list_project_task_schedule_states(
    conn: &mut MySqlConnection,
    queue_name: &TaskQueueName,
    schedule_key: &str,
) -> Result<Vec<ProjectTaskScheduleState>, TaskScheduleStoreError> {
    // Locked before the configs are read: a config change locks the schedule to apply itself, so
    // it either commits before the read below or waits for this transaction.
    sqlx::query(
        "SELECT schedule_id FROM task_schedule
         WHERE queue_name = ? AND schedule_key = ? AND warehouse_id IS NULL
         ORDER BY schedule_id
         FOR UPDATE",
    )
    .bind(queue_name.as_str())
    .bind(schedule_key)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    let rows = sqlx::query(
        "SELECT p.project_id, s.interval_seconds, c.config AS queue_config
         FROM project p
         LEFT JOIN task_schedule s ON s.schedule_id = task_schedule_id(p.project_id, NULL, ?, ?)
         LEFT JOIN task_config c
             ON c.project_id = p.project_id AND c.warehouse_id IS NULL AND c.queue_name = ?
         ORDER BY p.project_id",
    )
    .bind(queue_name.as_str())
    .bind(schedule_key)
    .bind(queue_name.as_str())
    .fetch_all(conn)
    .await
    .map_err(backend_error)?;
    rows.iter()
        .map(|row| {
            Ok(ProjectTaskScheduleState {
                project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
                interval: row
                    .get::<Option<i64>, _>("interval_seconds")
                    .map(chrono::Duration::seconds),
                queue_config: row
                    .get::<Option<String>, _>("queue_config")
                    .map(|config| json_from_db(&config))
                    .transpose()
                    .map_err(CatalogBackendError::new_unexpected)?,
            })
        })
        .collect()
}

/// Inserts the instance of a schedule as a task scheduled for `scheduled_for`, unless one is
/// active. Returns the id inserted.
async fn insert_schedule_task(
    conn: &mut MySqlConnection,
    schedule_id: Uuid,
    task_id: Uuid,
    scheduled_for: Option<NaiveDateTime>,
) -> Result<Option<Uuid>, CatalogBackendError> {
    sqlx::query(
        "INSERT INTO task (task_id, queue_name, status, warehouse_id, scheduled_for, task_data,
             entity_id, entity_type, project_id)
         SELECT ?, queue_name, 'scheduled', warehouse_id, COALESCE(?, UTC_TIMESTAMP(6)), payload,
             schedule_id, IF(warehouse_id IS NULL, 'project', 'warehouse'), project_id
         FROM task_schedule WHERE schedule_id = ?
         ON DUPLICATE KEY UPDATE task_id = task_id",
    )
    .bind(task_id)
    .bind(scheduled_for)
    .bind(schedule_id)
    .execute(&mut *conn)
    .await
    .map_err(backend_error)?;
    // The task id is new: a row with it exists only if this insert wrote it.
    let inserted = crate::tasks::task_exists(conn, task_id)
        .await
        .map_err(backend_error)?;
    Ok(inserted.then_some(task_id))
}

pub(crate) async fn trigger_task_schedule(
    conn: &mut MySqlConnection,
    schedule_id: TaskScheduleId,
) -> Result<EnqueueOutcome, TriggerTaskScheduleError> {
    for _ in 0..MAX_WRITE_ATTEMPTS {
        // A concurrent delete of the schedule, or of its project or warehouse, waits.
        let schedule = sqlx::query(
            "SELECT project_id, warehouse_id, queue_name FROM task_schedule
             WHERE schedule_id = ? LOCK IN SHARE MODE",
        )
        .bind(*schedule_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(backend_error)?;
        let Some(schedule) = schedule else {
            return Err(TaskScheduleNotFoundError {
                schedule_id,
                stack: Vec::new(),
            }
            .into());
        };
        if let Some(task_id) =
            insert_schedule_task(&mut *conn, *schedule_id, Uuid::now_v7(), None).await?
        {
            return Ok(EnqueueOutcome::Inserted(task_id.into()));
        }
        let project_id: String = schedule.get("project_id");
        let queue_name: String = schedule.get("queue_name");
        if let Some((task_id, status)) = crate::tasks::lookup_schedule_task(
            &mut *conn,
            &project_id,
            schedule
                .get::<Option<Hyphenated>, _>("warehouse_id")
                .map(Hyphenated::into_uuid),
            *schedule_id,
            &queue_name,
        )
        .await?
        {
            return Ok(EnqueueOutcome::Existing { task_id, status });
        }
        // The active instance finished between the insert and the lookup. Try again.
    }
    Err(CatalogBackendError::new(
        RetriesExhaustedError,
        CatalogBackendErrorType::ConcurrentModification,
    )
    .append_detail(format!("Task schedule `{schedule_id}`"))
    .into())
}

/// Claims the due schedules, in the order of `task_schedule_due_idx`.
///
/// `enabled = TRUE` keeps the scan in index order, so the statement locks the rows it returns
/// and stops at the limit. The bare column is a range condition that sorts after the scan:
/// every due row is locked first, and concurrent materializers deadlock on them.
pub(crate) const DUE_SCHEDULES: &str =
    "SELECT s.schedule_id, s.anchor, s.interval_seconds, s.next_run_at,
             UTC_TIMESTAMP(6) AS now
         FROM task_schedule s
         WHERE s.enabled = TRUE AND s.next_run_at <= UTC_TIMESTAMP(6) AND s.spec_version <= ?
         AND NOT EXISTS (
             SELECT 1 FROM task t
             WHERE t.entity_id = s.schedule_id AND t.entity_type IN ('project', 'warehouse')
             AND t.queue_name = s.queue_name
         )
         ORDER BY s.next_run_at, s.schedule_id
         LIMIT ?
         FOR UPDATE SKIP LOCKED";

/// Enqueues the instances of up to `limit` due schedules, one run for every tick since each
/// schedule's `next_run_at`, and moves the schedules to their next tick. A schedule whose
/// previous instance is active is not claimed, so it stays due. Claimed rows stay locked until
/// the transaction ends.
pub(crate) async fn materialize_due_task_schedules(
    conn: &mut MySqlConnection,
    limit: i64,
) -> Result<Vec<MaterializedTick>, TaskScheduleStoreError> {
    // The schedule id is derived from the scope, so it identifies the instance.
    let due = sqlx::query(DUE_SCHEDULES)
        .bind(SPEC_VERSION)
        .bind(limit.max(0))
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?;

    let mut ticks = Vec::with_capacity(due.len());
    for row in &due {
        let schedule_id = row.get::<Hyphenated, _>("schedule_id").into_uuid();
        let due_tick = due_tick(
            utc(row.get("anchor")),
            row.get("interval_seconds"),
            utc(row.get("next_run_at")),
            utc(row.get("now")),
        )
        .map_err(|e| {
            CatalogBackendError::new_unexpected(e)
                .append_detail(format!("Task schedule `{schedule_id}`"))
        })?;
        let Some(task_id) = insert_schedule_task(
            &mut *conn,
            schedule_id,
            Uuid::now_v7(),
            Some(due_tick.tick.naive_utc()),
        )
        .await?
        else {
            continue;
        };
        sqlx::query(
            "UPDATE task_schedule SET next_run_at = ?, missed_runs = missed_runs + ?
             WHERE schedule_id = ?",
        )
        .bind(due_tick.following.naive_utc())
        .bind(due_tick.missed_runs)
        .bind(schedule_id)
        .execute(&mut *conn)
        .await
        .map_err(backend_error)?;
        ticks.push(MaterializedTick {
            schedule_id: schedule_id.into(),
            task_id: task_id.into(),
            tick: due_tick.tick.trunc_subsecs(6),
            missed_runs: due_tick.missed_runs,
            next_run_at: due_tick.following.trunc_subsecs(6),
        });
    }
    Ok(ticks)
}
