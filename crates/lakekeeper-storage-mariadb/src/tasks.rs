//! The task queue. Rows of `task` are active tasks; finished attempts move to `task_log`.

use std::sync::Arc;

use iceberg_ext::catalog::rest::{ErrorModel, IcebergErrorResponse};
use lakekeeper::{
    ProjectId, WarehouseId,
    api::management::v1::task_queue::{
        GetTaskQueueConfigResponse, QueueConfigResponse, SetTaskQueueConfigRequest,
    },
    service::{
        ArcProjectId, CatalogBackendError, CatalogBackendErrorType, DatabaseIntegrityError,
        GenericTableId, TableId, ViewId,
        task_configs::TaskQueueConfigFilter,
        tasks::{
            CancelTasksFilter, EnqueueOutcome, FailedAttempt, FailureKind, RetryDecision,
            RetryPolicy, ScheduleTaskMetadata, TASK_ATTEMPT_ALREADY_COMPLETED_ERROR_TYPE,
            TASK_ATTEMPT_ALREADY_FAILED_ERROR_TYPE, Task, TaskAttemptId, TaskCheckState,
            TaskEntity, TaskId, TaskInput, TaskIntermediateStatus, TaskMetadata, TaskOutcome,
            TaskQueueDemand, TaskQueueDemandRequest, TaskQueueName, TaskResourceDemandRange,
            TaskScheduleId, WarehouseTaskEntityId, given_up_message, record_timed_out_attempt,
        },
    },
};
use sqlx::{AssertSqlSafe, MySql, MySqlConnection, MySqlPool, QueryBuilder, Row, mysql::MySqlRow};
use uuid::{Uuid, fmt::Hyphenated};

use crate::{
    dbutils::{backend_error, error_model, json_from_db},
    pagination::{PaginateToken, V1PaginateToken},
};

/// Attempts of a write whose conflicting row is gone before it can be read back.
const MAX_WRITE_ATTEMPTS: usize = 3;

/// A write lost to a concurrent change in each of its attempts.
#[derive(thiserror::Error, Debug)]
#[error("Gave up after {MAX_WRITE_ATTEMPTS} attempts, each lost to a concurrent change")]
struct RetriesExhaustedError;

/// The longest retry backoff. A longer one is shortened to it; a negative one counts as zero.
const MAX_RETRY_BACKOFF: chrono::Duration = chrono::Duration::days(36_500);

/// `IN` over the JSON array of queue names bound at its place.
const IN_QUEUE_NAMES: &str = "IN (SELECT q COLLATE utf8mb4_nopad_bin
    FROM JSON_TABLE(?, '$[*]' COLUMNS (q VARCHAR(255) PATH '$')) jq)";

/// `IN` over the JSON array of ids bound at its place.
const IN_IDS: &str = "IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id CHAR(36) PATH '$')) ji)";

/// The configured heartbeat timeout of task `t`, in microseconds: the queue's own configuration,
/// else one under a legacy name. Takes the JSON array of queue names, then the queue name.
const CONFIGURED_TIMEOUT: &str = "(SELECT cfg.max_time_since_last_heartbeat_micros
    FROM task_config cfg
    WHERE cfg.queue_name IN (SELECT q COLLATE utf8mb4_nopad_bin
            FROM JSON_TABLE(?, '$[*]' COLUMNS (q VARCHAR(255) PATH '$')) jq)
        AND cfg.warehouse_key = t.warehouse_key AND cfg.project_id = t.project_id
    ORDER BY cfg.queue_name = ? DESC
    LIMIT 1)";

/// The `task_log` columns an attempt is logged with, and the `task` expressions they take.
/// `status`, `message` and `attempt` are added by the caller.
const LOG_COLUMNS: &str = "task_id, warehouse_id, queue_name, task_data, entity_id, entity_type,
    entity_name, started_at, duration_micros, progress, execution_details, attempt_scheduled_for,
    last_heartbeat_at, parent_task_id, task_created_at, project_id, resource_demand";
const LOG_VALUES: &str = "task_id, warehouse_id, queue_name, task_data, entity_id, entity_type,
    entity_name, picked_up_at, TIMESTAMPDIFF(MICROSECOND, picked_up_at, UTC_TIMESTAMP(6)),
    progress, execution_details, scheduled_for, last_heartbeat_at, parent_task_id, created_at,
    project_id, resource_demand";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum EntityType {
    Table,
    View,
    GenericTable,
    Project,
    Warehouse,
}

impl EntityType {
    fn as_str(self) -> &'static str {
        match self {
            EntityType::Table => "table",
            EntityType::View => "view",
            EntityType::GenericTable => "generic-table",
            EntityType::Project => "project",
            EntityType::Warehouse => "warehouse",
        }
    }

    fn from_db(value: &str) -> Result<Self, DatabaseIntegrityError> {
        match value {
            "table" => Ok(EntityType::Table),
            "view" => Ok(EntityType::View),
            "generic-table" => Ok(EntityType::GenericTable),
            "project" => Ok(EntityType::Project),
            "warehouse" => Ok(EntityType::Warehouse),
            _ => Err(DatabaseIntegrityError::new(format!(
                "Unknown task entity type `{value}`"
            ))),
        }
    }
}

impl From<WarehouseTaskEntityId> for EntityType {
    fn from(entity_id: WarehouseTaskEntityId) -> Self {
        match entity_id {
            WarehouseTaskEntityId::Table { .. } => Self::Table,
            WarehouseTaskEntityId::View { .. } => Self::View,
            WarehouseTaskEntityId::GenericTable { .. } => Self::GenericTable,
        }
    }
}

pub(crate) fn intermediate_status_from_db(
    value: &str,
) -> Result<TaskIntermediateStatus, DatabaseIntegrityError> {
    match value {
        "scheduled" => Ok(TaskIntermediateStatus::Scheduled),
        "running" => Ok(TaskIntermediateStatus::Running),
        "should-stop" => Ok(TaskIntermediateStatus::ShouldStop),
        _ => Err(DatabaseIntegrityError::new(format!(
            "Unknown task status `{value}`"
        ))),
    }
}

pub(crate) fn outcome_from_db(value: &str) -> Result<TaskOutcome, DatabaseIntegrityError> {
    match value {
        "failed" => Ok(TaskOutcome::Failed),
        "cancelled" => Ok(TaskOutcome::Cancelled),
        "success" => Ok(TaskOutcome::Success),
        _ => Err(DatabaseIntegrityError::new(format!(
            "Unknown task outcome `{value}`"
        ))),
    }
}

fn uuid_column(row: &MySqlRow, column: &str) -> Option<Uuid> {
    row.get::<Option<Hyphenated>, _>(column)
        .map(Hyphenated::into_uuid)
}

fn json_list(values: &[String]) -> String {
    serde_json::to_string(values).unwrap_or_else(|_| "[]".to_string())
}

/// A project- or warehouse-scoped task carries the id of the schedule that produced it.
fn task_schedule_id_from_db(
    entity_type: EntityType,
    entity_id: Option<Uuid>,
) -> Option<TaskScheduleId> {
    match entity_type {
        EntityType::Project | EntityType::Warehouse => entity_id.map(TaskScheduleId::from),
        EntityType::Table | EntityType::View | EntityType::GenericTable => None,
    }
}

/// The warehouse, entity type and entity id a task's entity is stored as.
fn task_entity_columns(entity: &TaskEntity) -> (Option<Uuid>, EntityType, Option<Uuid>) {
    match entity {
        TaskEntity::Project => (None, EntityType::Project, None),
        TaskEntity::Warehouse { warehouse_id } => {
            (Some(**warehouse_id), EntityType::Warehouse, None)
        }
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            ..
        } => (
            Some(**warehouse_id),
            (*entity_id).into(),
            Some(entity_id.as_uuid()),
        ),
    }
}

pub(crate) fn task_entity_from_db(
    entity_type: &str,
    warehouse_id: Option<Uuid>,
    entity_id: Option<Uuid>,
    entity_name: Option<&str>,
) -> Result<TaskEntity, DatabaseIntegrityError> {
    let entity_type = EntityType::from_db(entity_type)?;
    match entity_type {
        EntityType::View | EntityType::Table | EntityType::GenericTable => {
            let warehouse_id = warehouse_id
                .ok_or_else(|| {
                    DatabaseIntegrityError::new("WarehouseId is missing for tabular scoped task.")
                })
                .map(WarehouseId::from)?;
            let entity_id = entity_id.ok_or_else(|| {
                DatabaseIntegrityError::new("EntityId is missing for tabular scoped task.")
            })?;
            let entity_id = match entity_type {
                EntityType::View => WarehouseTaskEntityId::View {
                    view_id: ViewId::from(entity_id),
                },
                EntityType::Table => WarehouseTaskEntityId::Table {
                    table_id: TableId::from(entity_id),
                },
                _ => WarehouseTaskEntityId::GenericTable {
                    generic_table_id: GenericTableId::from(entity_id),
                },
            };
            let entity_name = entity_name.ok_or_else(|| {
                DatabaseIntegrityError::new("Entity name is missing for tabular scoped task.")
            })?;
            Ok(TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id,
                entity_name: json_from_db(entity_name)?,
            })
        }
        EntityType::Project => Ok(TaskEntity::Project),
        EntityType::Warehouse => {
            let warehouse_id = warehouse_id
                .ok_or_else(|| {
                    DatabaseIntegrityError::new("WarehouseId is missing for warehouse scoped task.")
                })
                .map(WarehouseId::from)?;
            Ok(TaskEntity::Warehouse { warehouse_id })
        }
    }
}

/// The schedule id of a stored task row, from its entity columns.
pub(crate) fn task_schedule_id_of(
    entity_type: &str,
    entity_id: Option<Uuid>,
) -> Result<Option<TaskScheduleId>, DatabaseIntegrityError> {
    Ok(task_schedule_id_from_db(
        EntityType::from_db(entity_type)?,
        entity_id,
    ))
}

/// The active task holding the unique key (project, warehouse, entity type, entity id, queue).
async fn lookup_active_task(
    conn: &mut MySqlConnection,
    project_id: &str,
    warehouse_id: Option<Uuid>,
    entity_type: EntityType,
    entity_id: Option<Uuid>,
    queue_name: &str,
) -> Result<Option<(TaskId, TaskIntermediateStatus)>, CatalogBackendError> {
    let row = sqlx::query(
        "SELECT task_id, status FROM task
         WHERE project_id = ? AND warehouse_id <=> ? AND entity_type = ? AND entity_id <=> ?
         AND queue_name = ?",
    )
    .bind(project_id)
    .bind(warehouse_id)
    .bind(entity_type.as_str())
    .bind(entity_id)
    .bind(queue_name)
    .fetch_optional(conn)
    .await
    .map_err(backend_error)?;
    row.map(|row| {
        Ok((
            TaskId::from(row.get::<Hyphenated, _>("task_id").into_uuid()),
            intermediate_status_from_db(row.get("status"))
                .map_err(CatalogBackendError::new_unexpected)?,
        ))
    })
    .transpose()
}

/// Enqueue one task and report whether it was inserted or which active task holds its key.
pub(crate) async fn enqueue_task(
    conn: &mut MySqlConnection,
    queue_name: &TaskQueueName,
    task: TaskInput,
) -> Result<EnqueueOutcome, IcebergErrorResponse> {
    let project_id = task.task_metadata.project_id.to_string();
    let (warehouse_id, entity_type, entity_id) = task_entity_columns(&task.task_metadata.entity);
    for _ in 0..MAX_WRITE_ATTEMPTS {
        if let Some(task_id) = queue_task_batch(&mut *conn, queue_name, vec![task.clone()])
            .await?
            .pop()
        {
            return Ok(EnqueueOutcome::Inserted(task_id));
        }
        if let Some((task_id, status)) = lookup_active_task(
            &mut *conn,
            &project_id,
            warehouse_id,
            entity_type,
            entity_id,
            queue_name.as_str(),
        )
        .await
        .map_err(ErrorModel::from)?
        {
            return Ok(EnqueueOutcome::Existing { task_id, status });
        }
        // The active task finished between the insert and the lookup. Try again.
    }
    Err(ErrorModel::from(
        CatalogBackendError::new(
            RetriesExhaustedError,
            CatalogBackendErrorType::ConcurrentModification,
        )
        .append_detail(format!("Queue `{queue_name}`")),
    )
    .into())
}

/// Move a pending task of the queue to a new parent and replace its payload.
pub(crate) async fn reparent_pending_task(
    conn: &mut MySqlConnection,
    queue_name: &TaskQueueName,
    legacy_queue_names: &[&TaskQueueName],
    task_id: TaskId,
    new_parent: TaskId,
    task_data: serde_json::Value,
) -> Result<bool, IcebergErrorResponse> {
    let queue_names = all_queue_names(queue_name.as_str(), legacy_queue_names);
    // `AssertSqlSafe`: only constants are interpolated.
    let locked = sqlx::query(AssertSqlSafe(format!(
        "SELECT task_id FROM task
         WHERE task_id = ? AND status = 'scheduled' AND queue_name {IN_QUEUE_NAMES}
         FOR UPDATE"
    )))
    .bind(*task_id)
    .bind(json_list(&queue_names))
    .fetch_optional(&mut *conn)
    .await
    .map_err(|e| error_model(e, "Failed to re-parent task"))?;
    if locked.is_none() {
        return Ok(false);
    }
    sqlx::query("UPDATE task SET parent_task_id = ?, task_data = ? WHERE task_id = ?")
        .bind(*new_parent)
        .bind(task_data.to_string())
        .bind(*task_id)
        .execute(conn)
        .await
        .map_err(|e| error_model(e, "Failed to re-parent task"))?;
    Ok(true)
}

struct TaskRow {
    task_id: Uuid,
    parent_task_id: Option<Uuid>,
    project_id: String,
    warehouse_id: Option<Uuid>,
    scheduled_for: Option<chrono::NaiveDateTime>,
    entity_id: Option<Uuid>,
    entity_type: EntityType,
    payload: String,
    entity_name: Option<String>,
    resource_demand: Option<i64>,
}

/// Inserts `tasks`, skipping each whose key an active task holds, and returns the ids inserted.
pub(crate) async fn queue_task_batch(
    conn: &mut MySqlConnection,
    queue_name: &TaskQueueName,
    tasks: Vec<TaskInput>,
) -> Result<Vec<TaskId>, IcebergErrorResponse> {
    let mut rows = Vec::with_capacity(tasks.len());
    for TaskInput {
        task_metadata:
            ScheduleTaskMetadata {
                resource_demand,
                project_id,
                parent_task_id,
                scheduled_for,
                entity,
            },
        payload,
    } in tasks
    {
        let (warehouse_id, entity_type, entity_id) = task_entity_columns(&entity);
        let entity_name = match entity {
            TaskEntity::EntityInWarehouse { entity_name, .. } => {
                Some(serde_json::to_string(&entity_name).map_err(|e| {
                    ErrorModel::internal(
                        format!("Failed to serialize entity name when queuing task: {entity_name:?}, error: {e}"),
                        "InternalError",
                        None,
                    )
                })?)
            }
            TaskEntity::Project | TaskEntity::Warehouse { .. } => None,
        };
        rows.push(TaskRow {
            task_id: Uuid::now_v7(),
            parent_task_id: parent_task_id.as_deref().copied(),
            project_id: project_id.to_string(),
            warehouse_id,
            scheduled_for: scheduled_for.map(|t| t.naive_utc()),
            entity_id,
            entity_type,
            payload: payload.to_string(),
            entity_name,
            resource_demand: resource_demand.map(|demand| demand.max(0)),
        });
    }

    // One statement per task. A duplicate key leaves the active task untouched; the task id is
    // new, so a row with it exists only if this insert wrote it. (The affected-row count says 1
    // for a duplicate too: the driver connects with CLIENT_FOUND_ROWS.)
    let mut inserted = Vec::with_capacity(rows.len());
    for row in rows {
        sqlx::query(
            "INSERT INTO task (task_id, queue_name, status, parent_task_id, warehouse_id,
                 scheduled_for, task_data, entity_id, entity_type, entity_name, project_id,
                 resource_demand)
             VALUES (?, ?, 'scheduled', ?, ?, COALESCE(?, UTC_TIMESTAMP(6)), ?, ?, ?, ?, ?, ?)
             ON DUPLICATE KEY UPDATE task_id = task_id",
        )
        .bind(row.task_id)
        .bind(queue_name.as_str())
        .bind(row.parent_task_id)
        .bind(row.warehouse_id)
        .bind(row.scheduled_for)
        .bind(&row.payload)
        .bind(row.entity_id)
        .bind(row.entity_type.as_str())
        .bind(&row.entity_name)
        .bind(&row.project_id)
        .bind(row.resource_demand)
        .execute(&mut *conn)
        .await
        .map_err(|e| error_model(e, "failed queueing tasks"))?;
        if task_exists(&mut *conn, row.task_id)
            .await
            .map_err(|e| error_model(e, "failed queueing tasks"))?
        {
            inserted.push(TaskId::from(row.task_id));
        }
    }
    Ok(inserted)
}

/// Whether a task with the id exists.
pub(crate) async fn task_exists(
    conn: &mut MySqlConnection,
    task_id: Uuid,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM task WHERE task_id = ?)")
        .bind(task_id)
        .fetch_one(conn)
        .await
}

/// All names a queue answers to: the current name plus any pre-rename aliases.
fn all_queue_names(queue_name: &str, legacy_queue_names: &[&TaskQueueName]) -> Vec<String> {
    std::iter::once(queue_name.to_string())
        .chain(legacy_queue_names.iter().map(|n| n.as_str().to_string()))
        .collect()
}

/// `(above, at_most)` of `range` without open bounds: resource demands are never negative.
fn demand_bounds(range: TaskResourceDemandRange) -> (i64, i64) {
    (range.above.unwrap_or(-1), range.at_most.unwrap_or(i64::MAX))
}

fn micros(duration: chrono::Duration) -> Result<i64, ErrorModel> {
    duration.num_microseconds().ok_or_else(|| {
        ErrorModel::internal(
            "Could not convert duration into microseconds. Integer overflow, this is a bug.",
            "InternalError",
            None,
        )
    })
}

/// Pick the oldest due task of the queue whose resource demand lies in `resource_demand`.
///
/// First records at most one attempt of the queue whose heartbeat timed out as failed, whatever
/// its resource demand, so it is retried or finished by the same rules as any failed attempt.
///
/// `default_max_time_since_last_heartbeat` applies where no task configuration of the queue sets
/// it.
pub(crate) async fn pick_task_with_retry_policy(
    pool: &MySqlPool,
    queue_name: &TaskQueueName,
    legacy_queue_names: &[&TaskQueueName],
    default_max_time_since_last_heartbeat: chrono::Duration,
    retry_policy: RetryPolicy,
    resource_demand: TaskResourceDemandRange,
) -> Result<Option<Task>, IcebergErrorResponse> {
    let (above, at_most) = demand_bounds(resource_demand);
    let queue_names = all_queue_names(queue_name.as_str(), legacy_queue_names);
    if let Err(e) = fail_timed_out_attempt(
        pool,
        &queue_names,
        queue_name,
        default_max_time_since_last_heartbeat,
        retry_policy,
    )
    .await
    {
        tracing::error!(?e, "Failed to record a timed-out attempt of '{queue_name}'");
    }
    if resource_demand.is_empty() {
        return Ok(None);
    }
    let pick_error = |e: sqlx::Error| {
        tracing::error!(?e, "Failed to pick a task for '{queue_name}'");
        error_model(e, format!("Failed to pick a '{queue_name}' task"))
    };
    let mut transaction = pool.begin().await.map_err(pick_error)?;

    // The oldest due task of each queue name, then the oldest of those. `SKIP LOCKED` skips rows
    // other pickers hold, so a held row never hides the due rows behind it.
    let mut candidates = Vec::with_capacity(queue_names.len());
    for name in &queue_names {
        let candidate = sqlx::query(
            "SELECT task_id, attempt, scheduled_for FROM task
             WHERE queue_name = ? AND status = 'scheduled' AND scheduled_for <= UTC_TIMESTAMP(6)
             AND COALESCE(resource_demand, 0) > ? AND COALESCE(resource_demand, 0) <= ?
             ORDER BY scheduled_for, task_id
             LIMIT 1
             FOR UPDATE SKIP LOCKED",
        )
        .bind(name)
        .bind(above)
        .bind(at_most)
        .fetch_optional(&mut *transaction)
        .await
        .map_err(pick_error)?;
        if let Some(candidate) = candidate {
            candidates.push((
                candidate.get::<chrono::NaiveDateTime, _>("scheduled_for"),
                candidate.get::<Hyphenated, _>("task_id").into_uuid(),
                candidate.get::<i32, _>("attempt"),
            ));
        }
    }
    let Some((_, task_id, attempt)) = candidates.into_iter().min() else {
        return Ok(None);
    };

    sqlx::query(
        "UPDATE task SET status = 'running', progress = 0.0, execution_details = NULL,
             picked_up_at = UTC_TIMESTAMP(6), last_heartbeat_at = UTC_TIMESTAMP(6),
             attempt = attempt + 1
         WHERE task_id = ? AND attempt = ?",
    )
    .bind(task_id)
    .bind(attempt)
    .execute(&mut *transaction)
    .await
    .map_err(pick_error)?;
    // The configuration belongs to the queue, not to a row's (possibly legacy) name: the
    // canonical queue's configuration, else one under a legacy name.
    // `AssertSqlSafe`: only constants are interpolated.
    let task = sqlx::query(AssertSqlSafe(format!(
        "SELECT t.task_id, t.entity_id, t.entity_type, t.entity_name, t.warehouse_id,
             t.task_data, t.scheduled_for, t.status, t.picked_up_at, t.attempt,
             t.parent_task_id, t.queue_name, t.project_id, t.resource_demand,
             (SELECT cfg.config FROM task_config cfg
                 WHERE cfg.queue_name {IN_QUEUE_NAMES}
                 AND cfg.warehouse_key = t.warehouse_key AND cfg.project_id = t.project_id
                 ORDER BY cfg.queue_name = ? DESC
                 LIMIT 1) AS config
         FROM task t WHERE t.task_id = ?"
    )))
    .bind(json_list(&queue_names))
    .bind(queue_name.as_str())
    .bind(task_id)
    .fetch_one(&mut *transaction)
    .await
    .map_err(pick_error)?;
    transaction.commit().await.map_err(pick_error)?;

    tracing::trace!("Picked up task: {task_id}");
    let integrity =
        |e: DatabaseIntegrityError| ErrorModel::from(CatalogBackendError::new_unexpected(e));
    let entity_type: String = task.get("entity_type");
    let entity_id = uuid_column(&task, "entity_id");
    let entity = task_entity_from_db(
        &entity_type,
        uuid_column(&task, "warehouse_id"),
        entity_id,
        task.get::<Option<String>, _>("entity_name").as_deref(),
    )
    .map_err(integrity)?;
    let config = task
        .get::<Option<String>, _>("config")
        .map(|config| json_from_db(&config))
        .transpose()
        .map_err(integrity)?;
    Ok(Some(Task {
        task_metadata: TaskMetadata {
            resource_demand: task.get("resource_demand"),
            project_id: Arc::new(ProjectId::from_db_unchecked(task.get("project_id"))),
            parent_task_id: uuid_column(&task, "parent_task_id").map(TaskId::from),
            scheduled_for: task
                .get::<chrono::NaiveDateTime, _>("scheduled_for")
                .and_utc(),
            entity,
            schedule_id: task_schedule_id_of(&entity_type, entity_id).map_err(integrity)?,
        },
        config,
        id: TaskAttemptId {
            task_id: task_id.into(),
            attempt: task.get("attempt"),
        },
        status: intermediate_status_from_db(task.get("status")).map_err(integrity)?,
        queue_name: task.get::<String, _>("queue_name").into(),
        picked_up_at: task
            .get::<Option<chrono::NaiveDateTime>, _>("picked_up_at")
            .map(|t| t.and_utc()),
        data: json_from_db(task.get("task_data")).map_err(integrity)?,
    }))
}

/// Count the due, heartbeat-expired and running tasks of a queue in a resource demand range, and
/// find since when the longest waiting due or heartbeat-expired task can be taken.
pub(crate) async fn task_queue_demand(
    pool: &MySqlPool,
    request: TaskQueueDemandRequest<'_>,
) -> Result<TaskQueueDemand, CatalogBackendError> {
    let TaskQueueDemandRequest {
        queue_name,
        legacy_queue_names,
        default_max_time_since_last_heartbeat,
        resource_demand,
    } = request;
    if resource_demand.is_empty() {
        return Ok(TaskQueueDemand::default());
    }
    let (above, at_most) = demand_bounds(resource_demand);
    let queue_names = json_list(&all_queue_names(queue_name.as_str(), legacy_queue_names));
    let default_timeout = default_max_time_since_last_heartbeat
        .num_microseconds()
        .unwrap_or(i64::MAX);
    // `AssertSqlSafe`: only constants are interpolated.
    let counts = sqlx::query(AssertSqlSafe(format!(
        "SELECT
             CAST(COALESCE(SUM(s.state = 'due'), 0) AS SIGNED) AS due,
             CAST(COALESCE(SUM(s.state = 'expired'), 0) AS SIGNED) AS heartbeat_expired,
             CAST(COALESCE(SUM(s.state = 'running'), 0) AS SIGNED) AS running,
             MIN(s.due_since) AS oldest_due_since
         FROM (
             -- What a pick can take now.
             SELECT 'due' AS state, t.scheduled_for AS due_since
             FROM task t
             WHERE t.queue_name {IN_QUEUE_NAMES} AND t.status = 'scheduled'
             AND t.scheduled_for <= UTC_TIMESTAMP(6)
             AND COALESCE(t.resource_demand, 0) > ? AND COALESCE(t.resource_demand, 0) <= ?
             UNION ALL
             -- The next pick fails an expired attempt, so it waits from when it expired.
             SELECT
                 IF(TIMESTAMPDIFF(MICROSECOND, r.last_heartbeat_at, UTC_TIMESTAMP(6)) > r.timeout,
                     'expired', 'running'),
                 IF(TIMESTAMPDIFF(MICROSECOND, r.last_heartbeat_at, UTC_TIMESTAMP(6)) > r.timeout,
                     r.last_heartbeat_at + INTERVAL r.timeout MICROSECOND, NULL)
             FROM (
                 SELECT t.last_heartbeat_at, COALESCE({CONFIGURED_TIMEOUT}, ?) AS timeout
                 FROM task t
                 WHERE t.queue_name {IN_QUEUE_NAMES} AND t.status IN ('running', 'should-stop')
                 AND COALESCE(t.resource_demand, 0) > ? AND COALESCE(t.resource_demand, 0) <= ?
             ) r
         ) s"
    )))
    .bind(&queue_names)
    .bind(above)
    .bind(at_most)
    .bind(&queue_names)
    .bind(queue_name.as_str())
    .bind(default_timeout)
    .bind(&queue_names)
    .bind(above)
    .bind(at_most)
    .fetch_one(pool)
    .await
    .map_err(|e| {
        backend_error(e).append_detail(format!("Failed to count the '{queue_name}' tasks"))
    })?;
    Ok(TaskQueueDemand {
        due: counts.get("due"),
        heartbeat_expired: counts.get("heartbeat_expired"),
        running: counts.get("running"),
        oldest_due_since: counts
            .get::<Option<chrono::NaiveDateTime>, _>("oldest_due_since")
            .map(|t| t.and_utc()),
    })
}

/// Since when the longest waiting due or heartbeat-expired task of a queue in a resource demand
/// range can be taken, without counting.
pub(crate) async fn task_queue_oldest_due(
    pool: &MySqlPool,
    request: TaskQueueDemandRequest<'_>,
) -> Result<Option<chrono::DateTime<chrono::Utc>>, CatalogBackendError> {
    let TaskQueueDemandRequest {
        queue_name,
        legacy_queue_names,
        default_max_time_since_last_heartbeat,
        resource_demand,
    } = request;
    if resource_demand.is_empty() {
        return Ok(None);
    }
    let (above, at_most) = demand_bounds(resource_demand);
    let queue_names = json_list(&all_queue_names(queue_name.as_str(), legacy_queue_names));
    let default_timeout = default_max_time_since_last_heartbeat
        .num_microseconds()
        .unwrap_or(i64::MAX);
    // Two values: `LEAST` is NULL when either is.
    // `AssertSqlSafe`: only constants are interpolated.
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT
             (SELECT MIN(t.scheduled_for) FROM task t
                 WHERE t.queue_name {IN_QUEUE_NAMES} AND t.status = 'scheduled'
                 AND t.scheduled_for <= UTC_TIMESTAMP(6)
                 AND COALESCE(t.resource_demand, 0) > ? AND COALESCE(t.resource_demand, 0) <= ?)
                 AS oldest_due,
             (SELECT MIN(r.last_heartbeat_at + INTERVAL r.timeout MICROSECOND) FROM (
                 SELECT t.last_heartbeat_at, COALESCE({CONFIGURED_TIMEOUT}, ?) AS timeout
                 FROM task t
                 WHERE t.queue_name {IN_QUEUE_NAMES} AND t.status IN ('running', 'should-stop')
                 AND COALESCE(t.resource_demand, 0) > ? AND COALESCE(t.resource_demand, 0) <= ?
             ) r
             WHERE TIMESTAMPDIFF(MICROSECOND, r.last_heartbeat_at, UTC_TIMESTAMP(6)) > r.timeout)
                 AS oldest_expired"
    )))
    .bind(&queue_names)
    .bind(above)
    .bind(at_most)
    .bind(&queue_names)
    .bind(queue_name.as_str())
    .bind(default_timeout)
    .bind(&queue_names)
    .bind(above)
    .bind(at_most)
    .fetch_one(pool)
    .await
    .map_err(|e| {
        backend_error(e).append_detail(format!("Failed to find the oldest due '{queue_name}' task"))
    })?;
    let oldest_due = row.get::<Option<chrono::NaiveDateTime>, _>("oldest_due");
    let oldest_expired = row.get::<Option<chrono::NaiveDateTime>, _>("oldest_expired");
    Ok(oldest_due
        .into_iter()
        .chain(oldest_expired)
        .min()
        .map(|t| t.and_utc()))
}

/// Record one attempt of the queue whose heartbeat timed out as failed, including one that was
/// asked to stop.
async fn fail_timed_out_attempt(
    pool: &MySqlPool,
    queue_names: &[String],
    queue_name: &TaskQueueName,
    default_max_time_since_last_heartbeat: chrono::Duration,
    retry_policy: RetryPolicy,
) -> Result<(), IcebergErrorResponse> {
    let default_timeout = micros(default_max_time_since_last_heartbeat)?;
    let mut transaction = pool
        .begin()
        .await
        .map_err(|e| error_model(e, "Failed to start transaction for timed-out attempts"))?;
    let queue_names_json = json_list(queue_names);
    // `AssertSqlSafe`: only constants are interpolated.
    let timed_out = sqlx::query(AssertSqlSafe(format!(
        "SELECT t.task_id, t.attempt, t.warehouse_id, t.entity_type, t.entity_id, t.entity_name,
             t.resource_demand, t.execution_details
         FROM task t
         WHERE t.queue_name {IN_QUEUE_NAMES} AND t.status IN ('running', 'should-stop')
         AND TIMESTAMPDIFF(MICROSECOND, t.last_heartbeat_at, UTC_TIMESTAMP(6))
             > COALESCE({CONFIGURED_TIMEOUT}, ?)
         ORDER BY t.scheduled_for, t.task_id
         LIMIT 1
         FOR UPDATE SKIP LOCKED"
    )))
    .bind(&queue_names_json)
    .bind(&queue_names_json)
    .bind(queue_name.as_str())
    .bind(default_timeout)
    .fetch_optional(&mut *transaction)
    .await
    .map_err(|e| error_model(e, "Failed to find timed-out task attempts"))?;
    let Some(timed_out) = timed_out else {
        return Ok(());
    };

    let integrity =
        |e: DatabaseIntegrityError| ErrorModel::from(CatalogBackendError::new_unexpected(e));
    let id = TaskAttemptId {
        task_id: timed_out.get::<Hyphenated, _>("task_id").into_uuid().into(),
        attempt: timed_out.get("attempt"),
    };
    let entity_type: String = timed_out.get("entity_type");
    let entity_id = uuid_column(&timed_out, "entity_id");
    let execution_details = timed_out
        .get::<Option<String>, _>("execution_details")
        .map(|details| json_from_db::<serde_json::Value>(&details))
        .transpose()
        .map_err(integrity)?;
    let details = "Attempt timed out.";
    let failed = FailedAttempt {
        task_id: id.task_id,
        attempt: id.attempt,
        schedule_id: task_schedule_id_of(&entity_type, entity_id).map_err(integrity)?,
        kind: FailureKind::TimedOut,
        error: details,
        resource_demand: timed_out.get("resource_demand"),
        execution_details: execution_details.as_ref(),
    };
    let decision = retry_policy.decide(&failed);
    record_failure(
        id,
        retry_policy.max_retries,
        &decision,
        details,
        &mut transaction,
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|e| error_model(e, "Failed to commit timed-out task attempt"))?;
    // The row lock and the conflict check of `record_failure` let only one pick fail an attempt,
    // so each is counted once.
    record_timed_out_attempt(queue_name);
    // As in `record_failure`, a retry after `max_retries` attempts is ignored.
    let retried =
        matches!(decision, RetryDecision::Retry { .. }) && id.attempt < retry_policy.max_retries;
    let entity_name = timed_out
        .get::<Option<String>, _>("entity_name")
        .and_then(|name| json_from_db::<Vec<String>>(&name).ok())
        .map(|name| name.join("."));
    tracing::warn!(
        queue_name = %queue_name,
        task_id = %id.task_id,
        attempt = id.attempt,
        warehouse_id = uuid_column(&timed_out, "warehouse_id").map(tracing::field::display),
        entity_type = %entity_type,
        entity_id = entity_id.map(tracing::field::display),
        entity_name,
        retried,
        "Task attempt timed out: its worker stopped sending heartbeats"
    );
    Ok(())
}

/// What recording an attempt found: whether the attempt is logged, whether this call logged it,
/// and the message and time of an attempt logged before.
struct AttemptRecord {
    task_log_exists: bool,
    log_inserted: bool,
    conflicting_message: Option<String>,
    conflicting_created_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Logs attempt `attempt` of the task with `status` and `message`, from its locked `task` row,
/// unless it is logged already: `logged` is whether [`lock_attempt`] found a log row. Returns
/// whether a log row was inserted.
async fn log_attempt(
    conn: &mut MySqlConnection,
    task_id: TaskId,
    attempt: i32,
    logged: bool,
    status: &str,
    message: Option<&str>,
    progress: Option<f32>,
) -> Result<bool, sqlx::Error> {
    if logged {
        return Ok(false);
    }
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO task_log ({LOG_COLUMNS}, status, message, attempt)
         SELECT {LOG_VALUES}, ?, ?, attempt FROM task WHERE task_id = ? AND attempt = ?
         ON DUPLICATE KEY UPDATE task_log.task_id = task_log.task_id"
    )))
    .bind(status)
    .bind(message)
    .bind(*task_id)
    .bind(attempt)
    .execute(&mut *conn)
    .await?;
    if let Some(progress) = progress {
        sqlx::query("UPDATE task_log SET progress = ? WHERE task_id = ? AND attempt = ?")
            .bind(progress)
            .bind(*task_id)
            .bind(attempt)
            .execute(&mut *conn)
            .await?;
    }
    Ok(true)
}

/// Locks the attempt's `task` row if it is not `scheduled`, and reads an earlier log of it.
async fn lock_attempt(
    conn: &mut MySqlConnection,
    task_id: TaskId,
    attempt: i32,
) -> Result<(bool, Option<(String, chrono::DateTime<chrono::Utc>)>), sqlx::Error> {
    let locked = sqlx::query(
        "SELECT task_id FROM task WHERE task_id = ? AND attempt = ? AND status <> 'scheduled'
         FOR UPDATE",
    )
    .bind(*task_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await?
    .is_some();
    let logged = sqlx::query(
        "SELECT message, task_created_at FROM task_log WHERE task_id = ? AND attempt = ?",
    )
    .bind(*task_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await?
    .map(|row| {
        (
            row.get::<Option<String>, _>("message").unwrap_or_default(),
            row.get::<chrono::NaiveDateTime, _>("task_created_at")
                .and_utc(),
        )
    });
    Ok((locked, logged))
}

/// Moves the attempt to the log with `status` and ends the task.
async fn finish_attempt(
    conn: &mut MySqlConnection,
    task_id: TaskId,
    attempt: i32,
    status: &str,
    message: Option<&str>,
    progress: Option<f32>,
) -> Result<AttemptRecord, sqlx::Error> {
    let (locked, logged) = lock_attempt(conn, task_id, attempt).await?;
    let mut log_inserted = false;
    if locked {
        log_inserted = log_attempt(
            conn,
            task_id,
            attempt,
            logged.is_some(),
            status,
            message,
            progress,
        )
        .await?;
        sqlx::query("DELETE FROM task WHERE task_id = ? AND attempt = ?")
            .bind(*task_id)
            .bind(attempt)
            .execute(&mut *conn)
            .await?;
    }
    let (conflicting_message, conflicting_created_at) = logged
        .clone()
        .map(|(message, created_at)| (Some(message), Some(created_at)))
        .unwrap_or_default();
    Ok(AttemptRecord {
        task_log_exists: logged.is_some() || locked,
        log_inserted,
        conflicting_message,
        conflicting_created_at,
    })
}

/// Leaves a `scheduled` row alone: it waits for its next pick, so this attempt is closed.
pub(crate) async fn record_success(
    id: impl AsRef<TaskAttemptId>,
    conn: &mut MySqlConnection,
    message: Option<&str>,
) -> Result<(), IcebergErrorResponse> {
    let TaskAttemptId { task_id, attempt } = *id.as_ref();
    let record = finish_attempt(conn, task_id, attempt, "success", message, Some(1.0))
        .await
        .map_err(|e| error_model(e, "Error recording task success."))?;
    if record.task_log_exists && !record.log_inserted {
        let err = ErrorModel::conflict(
            format!(
                "Task {task_id} with attempt {attempt} has already been recorded as completed."
            ),
            TASK_ATTEMPT_ALREADY_COMPLETED_ERROR_TYPE,
            None,
        )
        .append_detail("Error recording task success.");
        return Err(with_conflicting(err, record).into());
    } else if !record.task_log_exists {
        return Err(ErrorModel::not_found(
            format!("Task {task_id} with attempt {attempt} not found in active tasks."),
            "TaskNotFound",
            None,
        )
        .append_detail("Error recording task success.")
        .into());
    }
    Ok(())
}

fn with_conflicting(err: ErrorModel, record: AttemptRecord) -> ErrorModel {
    if let (Some(msg), Some(created_at)) =
        (record.conflicting_message, record.conflicting_created_at)
    {
        err.append_detail(format!(
            "Original attempt recorded at {created_at} with message: '{msg}'"
        ))
    } else {
        err
    }
}

/// Leaves a `scheduled` row alone: it waits for its next pick, so this attempt is closed.
pub(crate) async fn record_failure(
    id: impl AsRef<TaskAttemptId>,
    max_retries: i32,
    retry_decision: &RetryDecision,
    details: &str,
    conn: &mut MySqlConnection,
) -> Result<(), IcebergErrorResponse> {
    let TaskAttemptId { task_id, attempt } = *id.as_ref();
    let record = match retry_decision {
        RetryDecision::GiveUp { reason, .. } => {
            let message = given_up_message(details, reason);
            finish_attempt(conn, task_id, attempt, "failed", Some(&message), None).await
        }
        RetryDecision::Retry { .. } if attempt >= max_retries => {
            finish_attempt(conn, task_id, attempt, "failed", Some(details), None).await
        }
        RetryDecision::Retry {
            backoff,
            resource_demand,
            ..
        } => {
            let backoff = micros((*backoff).clamp(chrono::Duration::zero(), MAX_RETRY_BACKOFF))?;
            let resource_demand = resource_demand.map(|demand| demand.max(0));
            reschedule_failed_task(conn, task_id, attempt, details, backoff, resource_demand).await
        }
    }
    .map_err(|e| {
        error_model(e, "Error recording task attempt failure.")
            .append_detail(format!("Task ID: {task_id}, Attempt: {attempt}"))
    })?;

    if record.task_log_exists && !record.log_inserted {
        let err = ErrorModel::conflict(
            format!("Task {task_id} with attempt {attempt} has already been recorded as failed."),
            TASK_ATTEMPT_ALREADY_FAILED_ERROR_TYPE,
            None,
        )
        .append_detail("Error recording task attempt failure.");
        return Err(with_conflicting(err, record).into());
    } else if !record.task_log_exists {
        return Err(ErrorModel::not_found(
            format!("Task {task_id} with attempt {attempt} not found in active tasks."),
            "TaskNotFound",
            None,
        )
        .append_detail("Error recording task attempt failure.")
        .into());
    }
    Ok(())
}

/// Log the attempt as failed and schedule the task again after `backoff_micros`.
async fn reschedule_failed_task(
    conn: &mut MySqlConnection,
    task_id: TaskId,
    attempt: i32,
    details: &str,
    backoff_micros: i64,
    retry_resource_demand: Option<i64>,
) -> Result<AttemptRecord, sqlx::Error> {
    let (locked, logged) = lock_attempt(conn, task_id, attempt).await?;
    let mut log_inserted = false;
    if locked {
        log_inserted = log_attempt(
            conn,
            task_id,
            attempt,
            logged.is_some(),
            "failed",
            Some(details),
            None,
        )
        .await?;
        // A zero backoff keeps the task's place in the queue. The backoff counts from the moment
        // the attempt was logged.
        sqlx::query(
            "UPDATE task SET status = 'scheduled',
                 scheduled_for = IF(? > 0,
                     COALESCE(
                         (SELECT l.created_at FROM task_log l WHERE l.task_id = ? AND l.attempt = ?),
                         UTC_TIMESTAMP(6)
                     ) + INTERVAL ? MICROSECOND,
                     scheduled_for),
                 resource_demand = COALESCE(?, resource_demand), progress = 0.0,
                 picked_up_at = NULL, execution_details = NULL, last_heartbeat_at = NULL
             WHERE task_id = ? AND attempt = ?",
        )
        .bind(backoff_micros)
        .bind(*task_id)
        .bind(attempt)
        .bind(backoff_micros)
        .bind(retry_resource_demand)
        .bind(*task_id)
        .bind(attempt)
        .execute(&mut *conn)
        .await?;
    }
    let (conflicting_message, conflicting_created_at) = logged
        .clone()
        .map(|(message, created_at)| (Some(message), Some(created_at)))
        .unwrap_or_default();
    Ok(AttemptRecord {
        task_log_exists: logged.is_some() || log_inserted,
        log_inserted,
        conflicting_message,
        conflicting_created_at,
    })
}

pub(crate) async fn get_task_queue_config(
    conn: &mut MySqlConnection,
    filter: &TaskQueueConfigFilter,
    queue_name: &TaskQueueName,
) -> lakekeeper::api::Result<Option<GetTaskQueueConfigResponse>> {
    let row = match filter {
        TaskQueueConfigFilter::WarehouseId { warehouse_id } => {
            sqlx::query(
                "SELECT config, max_time_since_last_heartbeat_micros FROM task_config
                 WHERE warehouse_id = ? AND queue_name = ?",
            )
            .bind(**warehouse_id)
            .bind(queue_name.as_str())
            .fetch_optional(conn)
            .await
        }
        TaskQueueConfigFilter::ProjectId { project_id } => {
            sqlx::query(
                "SELECT config, max_time_since_last_heartbeat_micros FROM task_config
                 WHERE project_id = ? AND queue_name = ? AND warehouse_id IS NULL",
            )
            .bind(project_id.as_str())
            .bind(queue_name.as_str())
            .fetch_optional(conn)
            .await
        }
    }
    .map_err(|e| {
        tracing::error!(?e, "Failed to get task queue config");
        error_model(
            e,
            format!("Failed to get task queue config for {queue_name}"),
        )
    })?;
    let Some(row) = row else {
        return Ok(None);
    };
    Ok(Some(GetTaskQueueConfigResponse {
        queue_config: QueueConfigResponse {
            config: json_from_db(row.get("config"))
                .map_err(|e| ErrorModel::from(CatalogBackendError::new_unexpected(e)))?,
            queue_name: queue_name.clone(),
        },
        max_seconds_since_last_heartbeat: row
            .get::<Option<i64>, _>("max_time_since_last_heartbeat_micros")
            .map(|x| x / 1_000_000),
    }))
}

pub(crate) async fn set_task_queue_config(
    conn: &mut MySqlConnection,
    queue_name: &TaskQueueName,
    project_id: ArcProjectId,
    warehouse_id: Option<WarehouseId>,
    config: &SetTaskQueueConfigRequest,
) -> lakekeeper::api::Result<()> {
    let max_time_since_last_heartbeat = config
        .max_seconds_since_last_heartbeat
        .map(|seconds| micros(chrono::Duration::seconds(seconds)))
        .transpose()?;
    sqlx::query(
        "INSERT INTO task_config (queue_name, project_id, warehouse_id, config,
             max_time_since_last_heartbeat_micros)
         VALUES (?, ?, ?, ?, ?)
         ON DUPLICATE KEY UPDATE config = VALUES(config),
             max_time_since_last_heartbeat_micros = COALESCE(
                 VALUES(max_time_since_last_heartbeat_micros), max_time_since_last_heartbeat_micros)",
    )
    .bind(queue_name.as_str())
    .bind(project_id.as_str())
    .bind(warehouse_id.map(Uuid::from))
    .bind(config.queue_config.as_json().to_string())
    .bind(max_time_since_last_heartbeat)
    .execute(conn)
    .await
    .map_err(|e| {
        tracing::error!(?e, "Failed to set task queue config");
        error_model(e, format!("Failed to set task queue config for {queue_name}"))
    })?;
    Ok(())
}

fn task_ids_json(task_ids: &[TaskId]) -> String {
    crate::namespace::ids_json(task_ids.iter().map(|id| **id))
}

pub(crate) async fn request_tasks_stop(
    conn: &mut MySqlConnection,
    task_ids: &[TaskId],
) -> lakekeeper::api::Result<()> {
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE task SET status = 'should-stop' WHERE task_id {IN_IDS} AND status = 'running'"
    )))
    .bind(task_ids_json(task_ids))
    .execute(conn)
    .await
    .map_err(|e| {
        tracing::error!(?e, "Failed to request task to stop");
        let task_ids_str = task_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        error_model(e, format!("Failed to request task to stop: {task_ids_str}"))
    })?;
    Ok(())
}

/// Runs the tasks at `scheduled_for`, or now. A running attempt is logged as failed.
pub(crate) async fn reschedule_tasks_for(
    conn: &mut MySqlConnection,
    task_ids: &[TaskId],
    scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
) -> lakekeeper::api::Result<()> {
    let error = |e: sqlx::Error| {
        tracing::error!(?e, "Failed to reschedule tasks");
        let time_str = if let Some(scheduled_for) = scheduled_for {
            format!("to run at {scheduled_for}")
        } else {
            "to run now".to_string()
        };
        error_model(e, format!("Failed to reschedule tasks {time_str}."))
    };
    // `AssertSqlSafe`: only constants are interpolated.
    let locked: Vec<Hyphenated> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT task_id FROM task
         WHERE task_id {IN_IDS} AND status IN ('should-stop', 'scheduled')
         FOR UPDATE"
    )))
    .bind(task_ids_json(task_ids))
    .fetch_all(&mut *conn)
    .await
    .map_err(error)?;
    if locked.is_empty() {
        return Ok(());
    }
    let locked = crate::namespace::ids_json(locked.into_iter().map(Hyphenated::into_uuid));
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO task_log ({LOG_COLUMNS}, status, message, attempt)
         SELECT {LOG_VALUES}, 'failed', 'Task did not stop in time before being rescheduled.',
             attempt
         FROM task WHERE task_id {IN_IDS} AND status <> 'scheduled'
         ON DUPLICATE KEY UPDATE task_log.task_id = task_log.task_id"
    )))
    .bind(&locked)
    .execute(&mut *conn)
    .await
    .map_err(error)?;
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE task SET scheduled_for = COALESCE(?, UTC_TIMESTAMP(6)), status = 'scheduled',
             progress = 0.0, execution_details = NULL, last_heartbeat_at = NULL,
             picked_up_at = NULL
         WHERE task_id {IN_IDS}"
    )))
    .bind(scheduled_for.map(|t| t.naive_utc()))
    .bind(&locked)
    .execute(&mut *conn)
    .await
    .map_err(error)?;
    Ok(())
}

pub(crate) async fn check_and_heartbeat_task(
    conn: &mut MySqlConnection,
    id: impl AsRef<TaskAttemptId>,
    progress: f32,
    execution_details: Option<serde_json::Value>,
) -> lakekeeper::api::Result<TaskCheckState> {
    let TaskAttemptId { task_id, attempt } = *id.as_ref();
    let error = |e: sqlx::Error| {
        tracing::error!(?e, "Failed to check task");
        error_model(e, format!("Failed to check task {task_id}"))
    };
    sqlx::query(
        "UPDATE task SET last_heartbeat_at = UTC_TIMESTAMP(6), progress = ?, execution_details = ?
         WHERE task_id = ? AND attempt = ?",
    )
    .bind(progress)
    .bind(execution_details.map(|details| details.to_string()))
    .bind(*task_id)
    .bind(attempt)
    .execute(&mut *conn)
    .await
    .map_err(error)?;
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM task WHERE task_id = ? AND attempt = ?")
            .bind(*task_id)
            .bind(attempt)
            .fetch_optional(&mut *conn)
            .await
            .map_err(error)?;
    let Some(status) = status else {
        return Ok(TaskCheckState::NotActive);
    };
    Ok(
        match intermediate_status_from_db(&status)
            .map_err(|e| ErrorModel::from(CatalogBackendError::new_unexpected(e)))?
        {
            // Back to scheduled means the task was rescheduled, so the attempt should stop.
            TaskIntermediateStatus::ShouldStop | TaskIntermediateStatus::Scheduled => {
                TaskCheckState::Stop
            }
            TaskIntermediateStatus::Running => TaskCheckState::Continue,
        },
    )
}

/// Cancel scheduled tasks. With `force_delete_running_tasks`, running and should-stop tasks too.
/// Without `queue_name`, tasks in all queues.
pub(crate) async fn cancel_scheduled_tasks(
    conn: &mut MySqlConnection,
    filter: CancelTasksFilter,
    queue_name: Option<&TaskQueueName>,
    legacy_queue_names: &[&TaskQueueName],
    force_delete_running_tasks: bool,
) -> lakekeeper::api::Result<()> {
    let all_queues = queue_name.is_none();
    let names: Vec<String> = queue_name
        .into_iter()
        .chain(legacy_queue_names.iter().copied())
        .map(|n| n.as_str().to_string())
        .collect();
    let label = if names.is_empty() {
        "<all>".to_string()
    } else {
        names.join(", ")
    };

    let mut select =
        QueryBuilder::<MySql>::new("SELECT task_id FROM task WHERE (status = 'scheduled' OR ");
    select.push_bind(force_delete_running_tasks);
    select.push(") AND (");
    select.push_bind(all_queues);
    select.push(" OR queue_name IN (SELECT q COLLATE utf8mb4_nopad_bin FROM JSON_TABLE(");
    select.push_bind(json_list(&names));
    select.push(", '$[*]' COLUMNS (q VARCHAR(255) PATH '$')) jq)) AND ");
    let message = match filter {
        CancelTasksFilter::WarehouseId { warehouse_id } => {
            select.push("warehouse_id = ").push_bind(*warehouse_id);
            format!("Failed to cancel {label} Tasks for warehouse {warehouse_id}")
        }
        CancelTasksFilter::TaskIds(task_ids) => {
            select
                .push("task_id IN (SELECT id FROM JSON_TABLE(")
                .push_bind(task_ids_json(&task_ids))
                .push(", '$[*]' COLUMNS (id CHAR(36) PATH '$')) ji)");
            "Failed to cancel Tasks for specified ids".to_string()
        }
        CancelTasksFilter::ProjectId {
            project_id,
            include_sub_tasks,
        } => {
            select
                .push("project_id = ")
                .push_bind(project_id.to_string())
                .push(" AND (")
                .push_bind(include_sub_tasks)
                .push(" OR warehouse_id IS NULL)");
            format!("Failed to cancel {label} Tasks for project {project_id}")
        }
    };
    select.push(" FOR UPDATE");
    let error = |e: sqlx::Error| {
        tracing::error!(?e, "{message}");
        error_model(e, message.clone())
    };
    let cancelled: Vec<Hyphenated> = select
        .build_query_scalar()
        .fetch_all(&mut *conn)
        .await
        .map_err(error)?;
    if cancelled.is_empty() {
        return Ok(());
    }
    let cancelled = crate::namespace::ids_json(cancelled.into_iter().map(Hyphenated::into_uuid));
    // A scheduled task that has run waits for its next attempt, which logs the cancellation.
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "INSERT INTO task_log ({LOG_COLUMNS}, status, message, attempt)
         SELECT {LOG_VALUES}, 'cancelled', NULL,
             attempt + (status = 'scheduled' AND attempt > 0)
         FROM task WHERE task_id {IN_IDS}
         ON DUPLICATE KEY UPDATE task_log.task_id = task_log.task_id"
    )))
    .bind(&cancelled)
    .execute(&mut *conn)
    .await
    .map_err(error)?;
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM task WHERE task_id {IN_IDS}"
    )))
    .bind(&cancelled)
    .execute(&mut *conn)
    .await
    .map_err(error)?;
    Ok(())
}

/// Resolves the tasks among active and logged tasks. Ids not found are left out.
pub(crate) async fn resolve_tasks(
    scope: lakekeeper::service::tasks::TaskResolveScope,
    task_ids: &[TaskId],
    conn: &mut MySqlConnection,
) -> Result<Vec<lakekeeper::service::ResolvedTask>, lakekeeper::service::ResolveTasksError> {
    use lakekeeper::service::{
        GenericTableNamed, InvalidTabularIdentifier, ResolvedTask, TableNamed, ViewNamed,
        tasks::{ResolvedTaskEntity, TaskResolveScope},
    };

    if task_ids.is_empty() {
        return Ok(Vec::new());
    }
    let project_id = scope.project_id().to_string();
    let project_scoped = matches!(scope, TaskResolveScope::Project { .. });
    let warehouse_id = match scope {
        TaskResolveScope::Warehouse { warehouse_id, .. } => warehouse_id.map(|id| *id),
        TaskResolveScope::Project { .. } => None,
    };
    // Project scope: project-level tasks only. Warehouse scope: the warehouse's, or all.
    let scope_filter =
        "project_id = ? AND IF(?, warehouse_id IS NULL, ? IS NULL OR warehouse_id = ?)";
    let columns =
        "task_id, project_id, warehouse_id, entity_name, entity_id, entity_type, queue_name";

    // `AssertSqlSafe`: only constants are interpolated.
    let mut rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT {columns} FROM task WHERE task_id {IN_IDS} AND {scope_filter}"
    )))
    .bind(task_ids_json(task_ids))
    .bind(&project_id)
    .bind(project_scoped)
    .bind(warehouse_id)
    .bind(warehouse_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    let found: std::collections::HashSet<Uuid> = rows
        .iter()
        .map(|row| row.get::<Hyphenated, _>("task_id").into_uuid())
        .collect();
    let missing: Vec<Uuid> = task_ids
        .iter()
        .map(|id| **id)
        .filter(|id| !found.contains(id))
        .collect();
    if !missing.is_empty() {
        // The latest attempt of each.
        // `AssertSqlSafe`: only constants are interpolated.
        let logged = sqlx::query(AssertSqlSafe(format!(
            "SELECT {columns} FROM task_log WHERE task_id {IN_IDS} AND {scope_filter}
             ORDER BY task_id, attempt DESC"
        )))
        .bind(crate::namespace::ids_json(missing))
        .bind(&project_id)
        .bind(project_scoped)
        .bind(warehouse_id)
        .bind(warehouse_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(backend_error)?;
        let mut seen = std::collections::HashSet::new();
        rows.extend(
            logged
                .into_iter()
                .filter(|row| seen.insert(row.get::<Hyphenated, _>("task_id").into_uuid())),
        );
    }

    rows.iter()
        .map(|row| {
            let entity = task_entity_from_db(
                row.get("entity_type"),
                uuid_column(row, "warehouse_id"),
                uuid_column(row, "entity_id"),
                row.get::<Option<String>, _>("entity_name").as_deref(),
            )?;
            let entity = match entity {
                TaskEntity::Project => ResolvedTaskEntity::Project,
                TaskEntity::Warehouse { warehouse_id } => warehouse_id.into(),
                TaskEntity::EntityInWarehouse {
                    warehouse_id,
                    entity_id,
                    entity_name,
                } => {
                    let ident = iceberg::TableIdent::from_strs(entity_name).map_err(|_| {
                        DatabaseIntegrityError::new(
                            "Found invalid tabular identifier for some of the requested tasks in DB",
                        )
                        .append_detail(InvalidTabularIdentifier::new().to_string())
                    })?;
                    match entity_id {
                        WarehouseTaskEntityId::Table { table_id } => TableNamed {
                            warehouse_id,
                            table_ident: ident,
                            table_id,
                        }
                        .into(),
                        WarehouseTaskEntityId::View { view_id } => ViewNamed {
                            warehouse_id,
                            view_ident: ident,
                            view_id,
                        }
                        .into(),
                        WarehouseTaskEntityId::GenericTable { generic_table_id } => {
                            GenericTableNamed {
                                warehouse_id,
                                generic_table_ident: ident,
                                generic_table_id,
                            }
                            .into()
                        }
                    }
                }
            };
            Ok(ResolvedTask {
                task_id: TaskId::from(row.get::<Hyphenated, _>("task_id").into_uuid()),
                project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
                entity,
                queue_name: TaskQueueName::from(row.get::<String, _>("queue_name")),
            })
        })
        .collect()
}

/// Deletes the logs of the project's finished tasks whose last attempt is older than
/// `retention_period`.
pub(crate) async fn cleanup_task_logs_older_than(
    conn: &mut MySqlConnection,
    retention_period: chrono::Duration,
    project_id: &ProjectId,
) -> lakekeeper::api::Result<()> {
    let retention_date = (chrono::Utc::now() - retention_period).naive_utc();
    let error = |e| error_model(e, "Failed to delete old task logs.");
    let expired: Vec<Hyphenated> = sqlx::query_scalar(
        "SELECT l.task_id FROM task_log l
         WHERE l.project_id = ?
         AND NOT EXISTS (SELECT 1 FROM task t WHERE t.task_id = l.task_id)
         GROUP BY l.task_id
         HAVING MAX(l.created_at) < ?",
    )
    .bind(project_id.as_str())
    .bind(retention_date)
    .fetch_all(&mut *conn)
    .await
    .map_err(error)?;
    if expired.is_empty() {
        return Ok(());
    }
    // `AssertSqlSafe`: only constants are interpolated.
    sqlx::query(AssertSqlSafe(format!(
        "DELETE FROM task_log WHERE task_id {IN_IDS} AND project_id = ?"
    )))
    .bind(crate::namespace::ids_json(
        expired.into_iter().map(Hyphenated::into_uuid),
    ))
    .bind(project_id.as_str())
    .execute(conn)
    .await
    .map_err(error)?;
    Ok(())
}

/// The columns [`list_tasks`] reads, with `status` as `task_status` or `task_log_status`.
fn task_info_from_row(
    row: &MySqlRow,
) -> Result<lakekeeper::service::tasks::TaskInfo, IcebergErrorResponse> {
    use lakekeeper::api::management::v1::tasks::TaskStatus;

    let integrity =
        |e: DatabaseIntegrityError| ErrorModel::from(CatalogBackendError::new_unexpected(e));
    let entity_type: String = row.get("entity_type");
    let entity_id = uuid_column(row, "entity_id");
    let entity = task_entity_from_db(
        &entity_type,
        uuid_column(row, "warehouse_id"),
        entity_id,
        row.get::<Option<String>, _>("entity_name").as_deref(),
    )
    .map_err(integrity)?;
    let status: TaskStatus = match row.get::<Option<String>, _>("task_status") {
        Some(status) => intermediate_status_from_db(&status)
            .map_err(integrity)?
            .into(),
        None => {
            let status: String = row.get("task_log_status");
            outcome_from_db(&status).map_err(integrity)?.into()
        }
    };
    let utc = |column: &str| {
        row.get::<Option<chrono::NaiveDateTime>, _>(column)
            .map(|t| t.and_utc())
    };
    Ok(lakekeeper::service::tasks::TaskInfo {
        id: TaskAttemptId {
            task_id: row.get::<Hyphenated, _>("task_id").into_uuid().into(),
            attempt: row.get("attempt"),
        },
        queue_name: row.get::<String, _>("queue_name").into(),
        task_metadata: TaskMetadata {
            resource_demand: row.get("resource_demand"),
            project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
            entity,
            parent_task_id: uuid_column(row, "parent_task_id").map(TaskId::from),
            scheduled_for: row
                .get::<chrono::NaiveDateTime, _>("attempt_scheduled_for")
                .and_utc(),
            schedule_id: task_schedule_id_of(&entity_type, entity_id).map_err(integrity)?,
        },
        status,
        picked_up_at: utc("started_at"),
        created_at: row
            .get::<chrono::NaiveDateTime, _>("task_created_at")
            .and_utc(),
        last_heartbeat_at: utc("last_heartbeat_at"),
        updated_at: utc("updated_at"),
        progress: row.get("progress"),
    })
}

/// Lists the active and logged tasks of the filter, newest first. A logged task is listed with
/// its newest attempt that matches.
#[allow(clippy::too_many_lines)] // builds one statement from the filter, the status and the page
pub(crate) async fn list_tasks(
    filter: &lakekeeper::service::tasks::TaskFilter,
    query: &lakekeeper::api::management::v1::tasks::ListTasksRequest,
    conn: &mut MySqlConnection,
) -> Result<lakekeeper::service::TaskList, IcebergErrorResponse> {
    use lakekeeper::{
        CONFIG,
        api::management::v1::tasks::{ListTasksRequest, TaskStatus, WarehouseTaskEntityFilter},
        service::{TaskList, tasks::TaskFilter},
    };

    let ListTasksRequest {
        status,
        queue_name: queue_names,
        entities,
        created_after,
        created_before,
        parent_task_id,
        page_token,
        page_size,
    } = query.clone();
    let (warehouse_id, project_id, include_sub_tasks) = match filter {
        TaskFilter::WarehouseId {
            warehouse_id,
            project_id,
        } => (Some(**warehouse_id), project_id.to_string(), false),
        TaskFilter::ProjectId {
            project_id,
            include_sub_tasks,
        } => (None, project_id.to_string(), *include_sub_tasks),
        TaskFilter::TaskIds(_) => Err(ErrorModel::internal(
            "TaskFilter for TaskIds not implemented for list_tasks.",
            "InternalError",
            None,
        ))?,
    };
    let page_size = CONFIG.page_size_or_pagination_default(page_size);
    let previous_page_token = page_token.clone();
    let token: Option<PaginateToken<Uuid>> = page_token.map(PaginateToken::try_from).transpose()?;
    let (token_ts, token_id) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();
    let token_ts = token_ts.map(|ts| ts.naive_utc());
    let token_id = token_id.copied();

    // `None` lists every status; a filter that names none of a table's statuses lists none.
    let (active_statuses, log_statuses): (Option<Vec<&str>>, Option<Vec<&str>>) = match &status {
        None => (None, None),
        Some(statuses) => {
            let mut active = Vec::new();
            let mut logged = Vec::new();
            for status in statuses {
                let (intermediate, outcome) = TaskStatus::split(status);
                if let Some(intermediate) = intermediate {
                    active.push(match intermediate {
                        TaskIntermediateStatus::Scheduled => "scheduled",
                        TaskIntermediateStatus::Running => "running",
                        TaskIntermediateStatus::ShouldStop => "should-stop",
                    });
                }
                if let Some(outcome) = outcome {
                    logged.push(match outcome {
                        TaskOutcome::Failed => "failed",
                        TaskOutcome::Cancelled => "cancelled",
                        TaskOutcome::Success => "success",
                    });
                }
            }
            (Some(active), Some(logged))
        }
    };
    // Each entity once: a task matching two entries would be listed twice.
    let entities: Option<Vec<(Option<Uuid>, EntityType)>> = entities.map(|entities| {
        let mut seen = std::collections::HashSet::new();
        entities
            .into_iter()
            .map(|e| match e {
                WarehouseTaskEntityFilter::Table { table_id } => {
                    (Some(*table_id), EntityType::Table)
                }
                WarehouseTaskEntityFilter::View { view_id } => (Some(*view_id), EntityType::View),
                WarehouseTaskEntityFilter::GenericTable { generic_table_id } => {
                    (Some(*generic_table_id), EntityType::GenericTable)
                }
                WarehouseTaskEntityFilter::Warehouse => (None, EntityType::Warehouse),
            })
            .filter(|e| seen.insert(*e))
            .collect()
    });

    // One statement reads both tables: a worker that completes a task between two reads would
    // otherwise list its attempt as running and as finished.
    let mut q = QueryBuilder::<MySql>::new("");
    let mut branches = 0;
    for logged in [false, true] {
        let statuses = if logged {
            &log_statuses
        } else {
            &active_statuses
        };
        if statuses.as_ref().is_some_and(Vec::is_empty) {
            continue;
        }
        let created = if logged {
            "task_created_at"
        } else {
            "created_at"
        };
        if branches > 0 {
            q.push(" UNION ALL ");
        }
        branches += 1;
        q.push("(");
        if logged {
            q.push(
                "SELECT task_id, warehouse_id, project_id, queue_name, entity_id, entity_type,
                     entity_name, task_status, task_log_status, attempt_scheduled_for, started_at,
                     attempt, last_heartbeat_at, progress, parent_task_id, task_created_at,
                     updated_at, resource_demand
                 FROM (SELECT task_id, warehouse_id, project_id, queue_name, entity_id,
                     entity_type, entity_name, NULL AS task_status, status AS task_log_status,
                     attempt_scheduled_for, started_at, attempt, last_heartbeat_at, progress,
                     parent_task_id, task_created_at, NULL AS updated_at, resource_demand,
                     ROW_NUMBER() OVER (PARTITION BY task_id ORDER BY attempt DESC) AS newest
                 FROM task_log WHERE ",
            );
        } else {
            q.push(
                "SELECT task_id, warehouse_id, project_id, queue_name, entity_id, entity_type,
                     entity_name, status AS task_status, NULL AS task_log_status,
                     scheduled_for AS attempt_scheduled_for, picked_up_at AS started_at, attempt,
                     last_heartbeat_at, progress, parent_task_id, created_at AS task_created_at,
                     updated_at, resource_demand
                 FROM task WHERE ",
            );
        }
        q.push("project_id = ").push_bind(project_id.clone());
        match warehouse_id {
            Some(warehouse_id) => {
                q.push(" AND warehouse_id = ").push_bind(warehouse_id);
            }
            None if !include_sub_tasks => {
                q.push(" AND warehouse_id IS NULL");
            }
            None => {}
        }
        if let (Some(ts), Some(id)) = (token_ts, token_id) {
            q.push(format!(" AND ({created} < ")).push_bind(ts);
            q.push(format!(" OR ({created} = ")).push_bind(ts);
            q.push(" AND task_id < ").push_bind(id).push("))");
        }
        if let Some(queue_names) = &queue_names {
            let names: Vec<String> = queue_names.iter().map(|n| n.as_str().to_string()).collect();
            q.push(" AND queue_name IN (SELECT q COLLATE utf8mb4_nopad_bin FROM JSON_TABLE(")
                .push_bind(json_list(&names))
                .push(", '$[*]' COLUMNS (q VARCHAR(255) PATH '$')) jq)");
        }
        if let Some(statuses) = statuses {
            q.push(" AND status IN (");
            let mut separated = q.separated(", ");
            for status in statuses {
                separated.push_bind(*status);
            }
            q.push(")");
        }
        if let Some(after) = created_after {
            q.push(format!(" AND {created} >= "))
                .push_bind(after.naive_utc());
        }
        if let Some(before) = created_before {
            q.push(format!(" AND {created} <= "))
                .push_bind(before.naive_utc());
        }
        if let Some(parent) = parent_task_id {
            q.push(" AND parent_task_id = ").push_bind(*parent);
        }
        if let Some(entities) = &entities {
            // A warehouse-scoped task may carry the id of its schedule: match it by type.
            q.push(" AND (FALSE");
            for (entity_id, entity_type) in entities {
                match entity_id {
                    Some(entity_id) => {
                        q.push(" OR (entity_type = ")
                            .push_bind(entity_type.as_str())
                            .push(" AND entity_id = ")
                            .push_bind(*entity_id)
                            .push(")");
                    }
                    None => {
                        q.push(" OR entity_type = ").push_bind(entity_type.as_str());
                    }
                }
            }
            q.push(")");
        }
        if logged {
            q.push(") newest_attempts WHERE newest = 1");
        }
        q.push(" ORDER BY task_created_at DESC, task_id DESC LIMIT ")
            .push_bind(page_size);
        q.push(")");
    }
    let mut tasks = Vec::new();
    if branches > 0 {
        let rows = q
            .build()
            .fetch_all(&mut *conn)
            .await
            .map_err(|e| error_model(e, "Failed to list tasks"))?;
        for row in &rows {
            tasks.push(task_info_from_row(row)?);
        }
    }
    tasks.sort_by_key(|task| std::cmp::Reverse((task.created_at, *task.task_id())));
    // A task that runs again after a failed attempt is listed twice, with the same creation
    // time and id, and the page token holds nothing more to tell the rows apart. A page
    // therefore never ends between the rows of one task: it keeps both, and the next page
    // starts after them.
    let mut keep = usize::try_from(page_size)
        .unwrap_or(usize::MAX)
        .min(tasks.len());
    while keep > 0 && keep < tasks.len() && tasks[keep].task_id() == tasks[keep - 1].task_id() {
        keep += 1;
    }
    tasks.truncate(keep);

    let next_page_token = tasks
        .last()
        .map(|last_task| {
            PaginateToken::V1(V1PaginateToken {
                created_at: last_task.created_at,
                id: *last_task.task_id(),
            })
            .to_string()
        })
        .or(previous_page_token);
    Ok(TaskList {
        tasks,
        next_page_token,
    })
}

/// The task with its newest `num_attempts` earlier attempts, or `None` if it is not in scope.
pub(crate) async fn get_task_details(
    task_id: TaskId,
    scope: lakekeeper::service::tasks::TaskDetailsScope,
    num_attempts: u16,
    conn: &mut MySqlConnection,
) -> Result<Option<lakekeeper::service::TaskDetails>, lakekeeper::service::GetTaskDetailsError> {
    use lakekeeper::{api::management::v1::tasks::TaskAttempt, service::TaskDetails};

    let project_id = scope.project_id().to_string();
    let warehouse_id = scope.warehouse_id().map(|id| *id);
    // Project scope: project-level tasks only.
    let scope_filter = "project_id = ? AND IF(? IS NULL, warehouse_id IS NULL, warehouse_id = ?)";
    // The active row and the attempts of the log are read by one statement: a worker that
    // picks and completes the task between two reads would otherwise show an attempt twice.
    // One more attempt than asked for: the newest may be the task itself, when it is not active.
    // `AssertSqlSafe`: only constants are interpolated.
    let rows = sqlx::query(AssertSqlSafe(format!(
        "SELECT combined.* FROM ((SELECT task_id, project_id, warehouse_id, queue_name, entity_id, entity_type, entity_name,
             status AS task_status, NULL AS task_log_status,
             scheduled_for AS attempt_scheduled_for, picked_up_at AS started_at, attempt,
             last_heartbeat_at, progress, parent_task_id, created_at AS task_created_at,
             NULL AS attempt_created_at, updated_at, task_data, execution_details,
             TIMESTAMPDIFF(MICROSECOND, picked_up_at, UTC_TIMESTAMP(6)) AS duration_micros,
             NULL AS message, resource_demand
         FROM task WHERE task_id = ? AND {scope_filter})
         UNION ALL
         (SELECT task_id, project_id, warehouse_id, queue_name, entity_id, entity_type,
             entity_name, NULL AS task_status, status AS task_log_status,
             attempt_scheduled_for, started_at, attempt, last_heartbeat_at, progress,
             parent_task_id, task_created_at, created_at AS attempt_created_at,
             NULL AS updated_at, task_data, execution_details, duration_micros, message,
             resource_demand
          FROM task_log WHERE task_id = ? AND {scope_filter}
          ORDER BY attempt DESC
          LIMIT ?)) AS combined
         WHERE NOT ? OR NOT EXISTS (
             SELECT 1 FROM tabular ta
             WHERE combined.entity_type IN ('table', 'view', 'generic-table')
                 AND ta.warehouse_id = combined.warehouse_id
                 AND ta.tabular_id = combined.entity_id
                 AND ta.created_at > combined.task_created_at
         )
         ORDER BY attempt DESC"
    )))
    .bind(*task_id)
    .bind(&project_id)
    .bind(warehouse_id)
    .bind(warehouse_id)
    .bind(*task_id)
    .bind(&project_id)
    .bind(warehouse_id)
    .bind(warehouse_id)
    .bind(u32::from(num_attempts) + 1)
    .bind(scope.excludes_earlier_tabulars())
    .fetch_all(&mut *conn)
    .await
    .map_err(backend_error)?;
    if rows.is_empty() {
        return Ok(None);
    }

    let integrity = CatalogBackendError::new_unexpected;
    let optional_json = |row: &MySqlRow, column: &str| {
        row.get::<Option<String>, _>(column)
            .map(|value| json_from_db::<serde_json::Value>(&value))
            .transpose()
            .map_err(integrity)
    };
    let (most_recent, older) = rows
        .split_first()
        .ok_or_else(|| integrity(DatabaseIntegrityError::new("Task details are empty.")))?;
    let mut attempts = Vec::with_capacity(older.len());
    for row in older {
        let info = task_info_from_row(row)
            .map_err(|e| DatabaseIntegrityError::new(e.error.message.clone()))?;
        attempts.push(TaskAttempt {
            attempt: row.get("attempt"),
            status: info.status,
            started_at: info.picked_up_at,
            scheduled_for: info.task_metadata.scheduled_for,
            duration: row
                .get::<Option<i64>, _>("duration_micros")
                .map(chrono::Duration::microseconds),
            message: row.get("message"),
            created_at: row
                .get::<Option<chrono::NaiveDateTime>, _>("attempt_created_at")
                .map(|t| t.and_utc())
                .ok_or_else(|| {
                    DatabaseIntegrityError::new("Task attempt is missing created_at timestamp.")
                })?,
            progress: row.get("progress"),
            resource_demand: row.get("resource_demand"),
            execution_details: optional_json(row, "execution_details")?,
        });
    }
    attempts.truncate(usize::from(num_attempts));

    let mut task = task_info_from_row(most_recent)
        .map_err(|e| DatabaseIntegrityError::new(e.error.message.clone()))?;
    task.id.task_id = task_id;
    Ok(Some(TaskDetails {
        task,
        data: json_from_db(most_recent.get("task_data")).map_err(integrity)?,
        attempts,
        execution_details: optional_json(most_recent, "execution_details")?,
        message: most_recent.get("message"),
    }))
}

/// The active instance of a schedule: a project- or warehouse-scoped task whose entity id is the
/// schedule id.
pub(crate) async fn lookup_schedule_task(
    conn: &mut MySqlConnection,
    project_id: &str,
    warehouse_id: Option<Uuid>,
    schedule_id: Uuid,
    queue_name: &str,
) -> Result<Option<(TaskId, TaskIntermediateStatus)>, CatalogBackendError> {
    let entity_type = if warehouse_id.is_some() {
        EntityType::Warehouse
    } else {
        EntityType::Project
    };
    lookup_active_task(
        conn,
        project_id,
        warehouse_id,
        entity_type,
        Some(schedule_id),
        queue_name,
    )
    .await
}
