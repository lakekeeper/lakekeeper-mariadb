//! Task queue operations of the catalog store in the shapes the task queue tests use: each call
//! opens its own transaction and commits it, as an autocommit connection would.

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use iceberg_ext::catalog::rest::IcebergErrorResponse;
use lakekeeper::{
    WarehouseId,
    api::management::v1::{
        task_queue::{GetTaskQueueConfigResponse, SetTaskQueueConfigRequest},
        tasks::ListTasksRequest,
        warehouse::TabularDeleteProfile,
    },
    service::{
        ArcProjectId, CatalogStore as _, CatalogTaskOps as _, GetTaskDetailsError,
        ResolveTasksError, ResolvedTask, TaskDetails, TaskList, WriteTransaction,
        authz::AllowAllAuthorizer,
        task_configs::TaskQueueConfigFilter,
        tasks::{
            CancelTasksFilter, EnqueueOutcome, MaterializedTick, PickTaskRequest,
            ProjectTaskScheduleState, RetryDecision, RetryPolicy, Task, TaskAttemptId,
            TaskCheckState, TaskDetailsScope, TaskFilter, TaskId, TaskInput,
            TaskIntermediateStatus, TaskOutcome, TaskQueueDemand, TaskQueueDemandRequest,
            TaskQueueName, TaskResolveScope, TaskResourceDemandRange, TaskSchedule,
            TaskScheduleFilter, TaskScheduleId, TaskScheduleStoreError, TaskScheduleUpsert,
            TriggerTaskScheduleError, UpsertTaskScheduleError,
        },
    },
};

use crate::{Backend, CatalogState, TestPool, memory_io_profile, test_state};

/// Five attempts, each retried at once.
pub const TEST_RETRY_POLICY: RetryPolicy = RetryPolicy {
    max_retries: 5,
    retry_decision: |_| RetryDecision::retry(chrono::Duration::zero()),
};

/// The database of a test. Calls commit on their own, unless the connection was started as a
/// transaction with [`Conn::begin`].
pub struct Conn {
    state: CatalogState,
    transaction: Option<WriteTransaction<Backend>>,
}

impl Conn {
    #[must_use]
    pub fn new(pool: &TestPool) -> Self {
        Self {
            state: test_state(pool),
            transaction: None,
        }
    }

    /// A transaction that commits with [`Conn::commit`].
    pub async fn begin(pool: &TestPool) -> Self {
        let state = test_state(pool);
        let transaction = Some(
            WriteTransaction::<Backend>::begin(state.clone())
                .await
                .unwrap(),
        );
        Self { state, transaction }
    }

    /// Ends the transaction of [`Conn::begin`] without committing.
    pub async fn rollback(self) {
        if let Some(transaction) = self.transaction {
            drop(transaction);
        }
    }

    /// The open transaction, or a new one that the caller commits when it is done.
    pub(crate) async fn transaction_or_new(&mut self) -> (&mut WriteTransaction<Backend>, bool) {
        if self.transaction.is_none() {
            return (self.transaction.insert(self.write().await), true);
        }
        (self.transaction.as_mut().unwrap(), false)
    }

    /// Ends the transaction that [`Conn::transaction_or_new`] opened: it commits if `succeeded` and
    /// rolls back if not. The transaction of [`Conn::begin`], which the caller commits, stays.
    pub(crate) async fn finish_new(&mut self, opened: bool, succeeded: bool) {
        if !opened {
            return;
        }
        if let Some(transaction) = self.transaction.take()
            && succeeded
        {
            transaction.commit().await.unwrap();
        }
    }

    /// Commits the transaction of [`Conn::begin`].
    ///
    /// # Errors
    /// Never; the result lets a caller unwrap it like a commit.
    pub async fn commit(self) -> Result<(), std::convert::Infallible> {
        if let Some(transaction) = self.transaction {
            transaction.commit().await.unwrap();
        }
        Ok(())
    }

    async fn write(&self) -> WriteTransaction<Backend> {
        WriteTransaction::<Backend>::begin(self.state.clone())
            .await
            .unwrap()
    }

    /// Runs `f` in the open transaction, or in one of its own that commits when `f` succeeds.
    pub(crate) async fn run<T: Send, E: Send>(
        &mut self,
        f: impl for<'a> FnOnce(&'a mut WriteTransaction<Backend>) -> BoxFuture<'a, Result<T, E>> + Send,
    ) -> Result<T, E> {
        if let Some(transaction) = self.transaction.as_mut() {
            return f(transaction).await;
        }
        let mut transaction = self.write().await;
        let result = f(&mut transaction).await;
        if result.is_ok() {
            transaction.commit().await.unwrap();
        }
        result
    }
}

/// A task as the queue stored it.
#[derive(Debug)]
pub struct InsertResult {
    pub task_id: TaskId,
}

/// A queue name lives as long as the process: the store takes it by `'static` reference.
fn queue_name(name: &TaskQueueName) -> &'static TaskQueueName {
    Box::leak(Box::new(name.clone()))
}

/// A project and a warehouse in it.
pub async fn setup_warehouse(pool: TestPool) -> (WarehouseId, ArcProjectId) {
    let (_, warehouse) = crate::setup(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        1,
        None,
    )
    .await;
    (warehouse.warehouse_id, warehouse.project_id)
}

/// A project and two warehouses in it.
pub async fn setup_two_warehouses(pool: TestPool) -> (ArcProjectId, WarehouseId, WarehouseId) {
    let (_, warehouse) = crate::setup(
        pool,
        memory_io_profile(),
        None,
        AllowAllAuthorizer::default(),
        TabularDeleteProfile::Hard {},
        None,
        2,
        None,
    )
    .await;
    (
        warehouse.project_id,
        warehouse.warehouse_id,
        warehouse.additional_warehouses[0].1,
    )
}

/// The tasks newly queued; a task whose entity already has an active one is left out.
///
/// # Errors
/// If the store fails.
pub async fn queue_task_batch(
    conn: &mut Conn,
    queue: &TaskQueueName,
    tasks: Vec<TaskInput>,
) -> Result<Vec<InsertResult>, IcebergErrorResponse> {
    let queue = queue_name(queue);
    let ids = conn
        .run(|t| {
            Box::pin(async move { Backend::enqueue_tasks(queue, tasks, t.transaction()).await })
        })
        .await?;
    Ok(ids
        .into_iter()
        .map(|task_id| InsertResult { task_id })
        .collect())
}

/// The oldest due task of the queue, with [`TEST_RETRY_POLICY`].
///
/// # Errors
/// If the store fails.
pub async fn pick_task(
    pool: &TestPool,
    queue: &TaskQueueName,
    legacy_queue_names: &[&TaskQueueName],
    default_max_time_since_last_heartbeat: chrono::Duration,
) -> Result<Option<Task>, IcebergErrorResponse> {
    pick_task_with_retry_policy(
        pool,
        queue,
        legacy_queue_names,
        default_max_time_since_last_heartbeat,
        TEST_RETRY_POLICY,
        TaskResourceDemandRange::default(),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn pick_task_with_retry_policy(
    pool: &TestPool,
    queue: &TaskQueueName,
    legacy_queue_names: &[&TaskQueueName],
    default_max_time_since_last_heartbeat: chrono::Duration,
    retry_policy: RetryPolicy,
    resource_demand: TaskResourceDemandRange,
) -> Result<Option<Task>, IcebergErrorResponse> {
    Backend::pick_new_task(
        PickTaskRequest::builder()
            .queue_name(queue)
            .legacy_queue_names(legacy_queue_names)
            .default_max_time_since_last_heartbeat(default_max_time_since_last_heartbeat)
            .retry_policy(retry_policy)
            .resource_demand(resource_demand)
            .build(),
        test_state(pool),
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn record_success(
    id: impl AsRef<TaskAttemptId>,
    conn: &mut Conn,
    message: Option<&str>,
) -> Result<(), IcebergErrorResponse> {
    let id = *id.as_ref();
    let message = message.map(str::to_owned);
    conn.run(|t| {
        Box::pin(async move {
            Backend::record_task_success(id, message.as_deref(), &mut t.transaction()).await
        })
    })
    .await?;
    Ok(())
}

/// # Errors
/// If the store fails.
pub async fn record_failure(
    id: impl AsRef<TaskAttemptId>,
    max_retries: i32,
    retry_decision: &RetryDecision,
    details: &str,
    conn: &mut Conn,
) -> Result<(), IcebergErrorResponse> {
    let id = *id.as_ref();
    let details = details.to_owned();
    let retry_decision = retry_decision.clone();
    conn.run(|t| {
        Box::pin(async move {
            Backend::record_task_failure(
                id,
                &details,
                max_retries,
                &retry_decision,
                &mut t.transaction(),
            )
            .await
        })
    })
    .await?;
    Ok(())
}

/// [`record_failure`] that schedules a retry at once.
///
/// # Errors
/// If the store fails.
pub async fn record_failure_without_backoff(
    id: impl AsRef<TaskAttemptId>,
    max_retries: i32,
    details: &str,
    conn: &mut Conn,
) -> Result<(), IcebergErrorResponse> {
    record_failure(
        id,
        max_retries,
        &RetryDecision::retry(chrono::Duration::zero()),
        details,
        conn,
    )
    .await
}

/// # Errors
/// If the store fails.
pub async fn check_and_heartbeat_task(
    conn: &mut Conn,
    id: impl AsRef<TaskAttemptId>,
    progress: f32,
    execution_details: Option<serde_json::Value>,
) -> Result<TaskCheckState, IcebergErrorResponse> {
    let id = *id.as_ref();
    let state = conn
        .run(|t| {
            Box::pin(async move {
                Backend::check_and_heartbeat_task(id, t.transaction(), progress, execution_details)
                    .await
            })
        })
        .await?;
    Ok(state)
}

/// # Errors
/// If the store fails.
pub async fn cancel_scheduled_tasks(
    conn: &mut Conn,
    filter: CancelTasksFilter,
    queue: Option<&TaskQueueName>,
    legacy_queue_names: &[&TaskQueueName],
    cancel_running_and_should_stop: bool,
) -> Result<(), IcebergErrorResponse> {
    let queue = queue.cloned();
    let legacy_queue_names: Vec<TaskQueueName> = legacy_queue_names
        .iter()
        .map(|name| (*name).clone())
        .collect();
    conn.run(|t| {
        Box::pin(async move {
            let legacy: Vec<&TaskQueueName> = legacy_queue_names.iter().collect();
            Backend::cancel_scheduled_tasks(
                queue.as_ref(),
                &legacy,
                filter,
                cancel_running_and_should_stop,
                t.transaction(),
            )
            .await
        })
    })
    .await?;
    Ok(())
}

/// # Errors
/// If the store fails.
pub async fn get_task_details(
    task_id: TaskId,
    scope: TaskDetailsScope,
    num_attempts: u16,
    pool: &TestPool,
) -> Result<Option<TaskDetails>, GetTaskDetailsError> {
    Backend::get_task_details(task_id, scope, num_attempts, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn resolve_tasks(
    scope: TaskResolveScope,
    task_ids: &[TaskId],
    pool: &TestPool,
) -> Result<Vec<ResolvedTask>, ResolveTasksError> {
    Backend::resolve_tasks_impl(scope, task_ids, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn list_tasks(
    filter: &TaskFilter,
    request: impl std::borrow::Borrow<ListTasksRequest>,
    conn: &mut Conn,
) -> Result<TaskList, IcebergErrorResponse> {
    let filter = filter.clone();
    let request = request.borrow().clone();
    let list = conn
        .run(|t| {
            Box::pin(async move { Backend::list_tasks(&filter, &request, t.transaction()).await })
        })
        .await?;
    Ok(list)
}

/// # Errors
/// If the schedule is invalid or the store fails.
pub async fn upsert_task_schedule(
    conn: &mut Conn,
    schedule: TaskScheduleUpsert,
) -> Result<TaskSchedule, UpsertTaskScheduleError> {
    conn.run(|t| {
        Box::pin(async move { Backend::upsert_task_schedule(schedule, t.transaction()).await })
    })
    .await
}

/// # Errors
/// If the schedule does not exist or the store fails.
pub async fn trigger_task_schedule(
    conn: &mut Conn,
    schedule_id: TaskScheduleId,
) -> Result<EnqueueOutcome, TriggerTaskScheduleError> {
    conn.run(|t| {
        Box::pin(async move { Backend::trigger_task_schedule(schedule_id, t.transaction()).await })
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn delete_task_schedule(
    conn: &mut Conn,
    schedule_id: TaskScheduleId,
) -> Result<bool, TaskScheduleStoreError> {
    conn.run(|t| {
        Box::pin(async move { Backend::delete_task_schedule(schedule_id, t.transaction()).await })
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn materialize_due_task_schedules(
    conn: &mut Conn,
    limit: i64,
) -> Result<Vec<MaterializedTick>, TaskScheduleStoreError> {
    conn.run(|t| {
        Box::pin(
            async move { Backend::materialize_due_task_schedules(limit, t.transaction()).await },
        )
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn list_task_schedules(
    conn: &mut Conn,
    filter: &TaskScheduleFilter,
) -> Result<Vec<TaskSchedule>, TaskScheduleStoreError> {
    let filter = filter.clone();
    conn.run(|t| {
        Box::pin(async move { Backend::list_task_schedules(&filter, t.transaction()).await })
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn list_project_task_schedule_states(
    conn: &mut Conn,
    queue: &TaskQueueName,
    schedule_key: &str,
) -> Result<Vec<ProjectTaskScheduleState>, TaskScheduleStoreError> {
    let (queue, schedule_key) = (queue.clone(), schedule_key.to_string());
    conn.run(|t| {
        Box::pin(async move {
            Backend::list_project_task_schedule_states(&queue, &schedule_key, t.transaction()).await
        })
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn delete_warehouse_task_schedules(
    conn: &mut Conn,
    warehouse_id: WarehouseId,
) -> Result<(), TaskScheduleStoreError> {
    conn.run(|t| {
        Box::pin(async move {
            Backend::delete_warehouse_task_schedules(warehouse_id, t.transaction()).await
        })
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn task_queue_demand(
    pool: &TestPool,
    request: TaskQueueDemandRequest<'_>,
) -> Result<TaskQueueDemand, lakekeeper::service::CatalogBackendError> {
    Backend::task_queue_demand(request, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn task_queue_oldest_due(
    pool: &TestPool,
    request: TaskQueueDemandRequest<'_>,
) -> Result<Option<DateTime<Utc>>, lakekeeper::service::CatalogBackendError> {
    Backend::task_queue_oldest_due(request, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn set_task_queue_config(
    conn: &mut Conn,
    queue: &TaskQueueName,
    project_id: ArcProjectId,
    warehouse_id: Option<WarehouseId>,
    config: &SetTaskQueueConfigRequest,
) -> Result<(), IcebergErrorResponse> {
    // `config` is borrowed and cannot be copied, so the transaction is handled here.
    let (t, opened) = conn.transaction_or_new().await;
    let set =
        Backend::set_task_queue_config(project_id, warehouse_id, queue, config, t.transaction())
            .await;
    conn.finish_new(opened, set.is_ok()).await;
    set?;
    Ok(())
}

/// # Errors
/// If the store fails.
pub async fn get_task_queue_config(
    conn: &mut Conn,
    filter: &TaskQueueConfigFilter,
    queue: &TaskQueueName,
) -> Result<Option<GetTaskQueueConfigResponse>, IcebergErrorResponse> {
    Backend::get_task_queue_config(filter, queue, conn.state.clone()).await
}

/// The statements below read and change task rows directly, in the SQL of the backend under test.
mod sql {
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const TASK_STATUS: &str = "SELECT status::text, attempt FROM task WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const TASK_STATUS: &str =
        "SELECT CAST(status AS CHAR), attempt FROM task WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const SET_SHOULD_STOP: &str = "UPDATE task SET status = 'should-stop' WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const SET_SHOULD_STOP: &str = "UPDATE task SET status = 'should-stop' WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const MAKE_DUE_NOW: &str = "UPDATE task SET scheduled_for = now() WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const MAKE_DUE_NOW: &str =
        "UPDATE task SET scheduled_for = UTC_TIMESTAMP(6) WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const SCHEDULED_FOR: &str = "SELECT scheduled_for FROM task WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const SCHEDULED_FOR: &str = "SELECT scheduled_for FROM task WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const INSERT_PROJECT: &str =
        "INSERT INTO project (project_id, project_name) VALUES ($1, $2)";
    #[cfg(lakekeeper_test_mariadb)]
    pub const INSERT_PROJECT: &str = "INSERT INTO project (project_id, project_name) VALUES (?, ?)";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const NEGATIVE_DEMAND: &str = "UPDATE task SET resource_demand = -1 WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const NEGATIVE_DEMAND: &str = "UPDATE task SET resource_demand = -1 WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const ATTEMPT_LOG: &str =
        "SELECT attempt, status::text, message FROM task_log WHERE task_id = $1 ORDER BY attempt";
    #[cfg(lakekeeper_test_mariadb)]
    pub const ATTEMPT_LOG: &str = "SELECT attempt, CAST(status AS CHAR), message FROM task_log \
         WHERE task_id = ? ORDER BY attempt";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const EXPIRE_HEARTBEAT: &str =
        "UPDATE task SET last_heartbeat_at = now() - interval '1 hour' WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const EXPIRE_HEARTBEAT: &str = "UPDATE task SET last_heartbeat_at = \
         UTC_TIMESTAMP(6) - INTERVAL 1 HOUR WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const TASK_DEMANDS: &str = "SELECT resource_demand FROM task WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const TASK_DEMANDS: &str = "SELECT resource_demand FROM task WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const LOG_DEMANDS: &str =
        "SELECT attempt, resource_demand FROM task_log WHERE task_id = $1 ORDER BY attempt";
    #[cfg(lakekeeper_test_mariadb)]
    pub const LOG_DEMANDS: &str =
        "SELECT attempt, resource_demand FROM task_log WHERE task_id = ? ORDER BY attempt";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const TASK_ROWS: &str = "SELECT status::text, attempt FROM task WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const TASK_ROWS: &str = "SELECT CAST(status AS CHAR), attempt FROM task WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const TASK_COUNT: &str = "SELECT count(*) FROM task WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const TASK_COUNT: &str = "SELECT COUNT(*) FROM task WHERE task_id = ?";
    #[cfg(not(lakekeeper_test_mariadb))]
    pub const RETRY_TIMES: &str = "SELECT t.scheduled_for, l.created_at FROM task t \
         JOIN task_log l ON l.task_id = t.task_id AND l.attempt = $2 WHERE t.task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    pub const RETRY_TIMES: &str = "SELECT t.scheduled_for, l.created_at FROM task t \
         JOIN task_log l ON l.task_id = t.task_id AND l.attempt = ? WHERE t.task_id = ?";
}

fn outcome(status: &str) -> TaskOutcome {
    match status {
        "failed" => TaskOutcome::Failed,
        "cancelled" => TaskOutcome::Cancelled,
        "success" => TaskOutcome::Success,
        other => panic!("unknown task outcome {other}"),
    }
}

/// `(attempt, outcome, message)` of every logged attempt of the task.
pub async fn attempt_log(
    pool: &TestPool,
    task_id: TaskId,
) -> Vec<(i32, TaskOutcome, Option<String>)> {
    let rows: Vec<(i32, String, Option<String>)> = sqlx::query_as(sql::ATTEMPT_LOG)
        .bind(*task_id)
        .fetch_all(pool)
        .await
        .unwrap();
    rows.into_iter()
        .map(|(attempt, status, message)| (attempt, outcome(&status), message))
        .collect()
}

/// Moves the task's last heartbeat an hour back, past any heartbeat timeout.
pub async fn expire_heartbeat(pool: &TestPool, task_id: TaskId) {
    sqlx::query(sql::EXPIRE_HEARTBEAT)
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap();
}

/// How long after failed `attempt` was logged the task is due again.
pub async fn retry_delay(pool: &TestPool, task_id: TaskId, attempt: i32) -> chrono::Duration {
    #[cfg(not(lakekeeper_test_mariadb))]
    let (scheduled_for, logged_at): (DateTime<Utc>, DateTime<Utc>) =
        sqlx::query_as(sql::RETRY_TIMES)
            .bind(*task_id)
            .bind(attempt)
            .fetch_one(pool)
            .await
            .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let (scheduled_for, logged_at): (chrono::NaiveDateTime, chrono::NaiveDateTime) =
        sqlx::query_as(sql::RETRY_TIMES)
            .bind(attempt)
            .bind(*task_id)
            .fetch_one(pool)
            .await
            .unwrap();
    scheduled_for - logged_at
}

/// The resource demand of the task, and of each of its logged attempts.
pub async fn demands(
    pool: &TestPool,
    task_id: TaskId,
) -> (Vec<Option<i64>>, Vec<(i32, Option<i64>)>) {
    let task = sqlx::query_scalar(sql::TASK_DEMANDS)
        .bind(*task_id)
        .fetch_all(pool)
        .await
        .unwrap();
    let log = sqlx::query_as(sql::LOG_DEMANDS)
        .bind(*task_id)
        .fetch_all(pool)
        .await
        .unwrap();
    (task, log)
}

/// `(status, attempt)` of the task row, and `(attempt, status, message)` of its log.
pub async fn task_and_log_rows(
    pool: &TestPool,
    task_id: TaskId,
) -> (Vec<(String, i32)>, Vec<(i32, String, Option<String>)>) {
    let task = sqlx::query_as(sql::TASK_ROWS)
        .bind(*task_id)
        .fetch_all(pool)
        .await
        .unwrap();
    let log: Vec<(i32, String, Option<String>)> = sqlx::query_as(sql::ATTEMPT_LOG)
        .bind(*task_id)
        .fetch_all(pool)
        .await
        .unwrap();
    (task, log)
}

/// How many rows the task table holds for the task.
pub async fn task_count(pool: &TestPool, task_id: TaskId) -> i64 {
    sqlx::query_scalar(sql::TASK_COUNT)
        .bind(*task_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Puts the task in `status` as an attempt picked up, with the given last heartbeat.
pub async fn set_picked(
    pool: &TestPool,
    task_id: TaskId,
    status: &str,
    last_heartbeat_at: DateTime<Utc>,
) {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "UPDATE task SET status = $2::task_intermediate_status, attempt = 1, \
         picked_up_at = $3, last_heartbeat_at = $3 WHERE task_id = $1",
    )
    .bind(*task_id)
    .bind(status)
    .bind(last_heartbeat_at)
    .execute(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        "UPDATE task SET status = ?, attempt = 1, picked_up_at = ?, last_heartbeat_at = ? \
         WHERE task_id = ?",
    )
    .bind(status)
    .bind(last_heartbeat_at.naive_utc())
    .bind(last_heartbeat_at.naive_utc())
    .bind(*task_id)
    .execute(pool)
    .await
    .unwrap();
}

/// Moves the tasks' due time to `scheduled_for`, now by default.
///
/// # Errors
/// If the store fails.
pub async fn reschedule_tasks_for(
    conn: &mut Conn,
    task_ids: &[TaskId],
    scheduled_for: Option<DateTime<Utc>>,
) -> Result<(), IcebergErrorResponse> {
    let task_ids = task_ids.to_vec();
    conn.run(|t| {
        Box::pin(
            async move { Backend::run_tasks_at(&task_ids, scheduled_for, t.transaction()).await },
        )
    })
    .await?;
    Ok(())
}

/// Asks the running attempts of the tasks to stop.
///
/// # Errors
/// If the store fails.
pub async fn request_tasks_stop(
    conn: &mut Conn,
    task_ids: &[TaskId],
) -> Result<(), IcebergErrorResponse> {
    let task_ids = task_ids.to_vec();
    conn.run(|t| Box::pin(async move { Backend::stop_tasks(&task_ids, t.transaction()).await }))
        .await?;
    Ok(())
}

/// Row locks on tasks, held by a transaction of their own until it is released.
pub struct HeldTasks {
    #[cfg(not(lakekeeper_test_mariadb))]
    transaction: sqlx::Transaction<'static, sqlx::Postgres>,
    #[cfg(lakekeeper_test_mariadb)]
    transaction: sqlx::Transaction<'static, sqlx::MySql>,
}

impl HeldTasks {
    /// Locks the tasks, as a picker does while it works on them.
    pub async fn lock(pool: &TestPool, task_ids: &[TaskId]) -> Self {
        let mut transaction = pool.begin().await.unwrap();
        #[cfg(not(lakekeeper_test_mariadb))]
        sqlx::query("SELECT task_id FROM task WHERE task_id = ANY($1) FOR UPDATE")
            .bind(task_ids.iter().map(|id| **id).collect::<Vec<_>>())
            .fetch_all(&mut *transaction)
            .await
            .unwrap();
        #[cfg(lakekeeper_test_mariadb)]
        {
            let marks = vec!["?"; task_ids.len()].join(", ");
            let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT task_id FROM task WHERE task_id IN ({marks}) FOR UPDATE"
            )));
            for id in task_ids {
                query = query.bind(**id);
            }
            query.fetch_all(&mut *transaction).await.unwrap();
        }
        Self { transaction }
    }

    /// Ends the transaction and with it the locks.
    pub async fn release(self) {
        self.transaction.rollback().await.unwrap();
    }
}

/// How many of the tasks run their first attempt.
pub async fn running_first_attempts(pool: &TestPool, task_ids: &[TaskId]) -> i64 {
    #[cfg(not(lakekeeper_test_mariadb))]
    let count = sqlx::query_scalar(
        "SELECT count(*) FROM task WHERE task_id = ANY($1) AND status = 'running' AND attempt = 1",
    )
    .bind(task_ids.iter().map(|id| **id).collect::<Vec<_>>())
    .fetch_one(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let count = {
        let marks = vec!["?"; task_ids.len()].join(", ");
        let mut query = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM task WHERE task_id IN ({marks}) \
             AND status = 'running' AND attempt = 1"
        )));
        for id in task_ids {
            query = query.bind(**id);
        }
        query.fetch_one(pool).await.unwrap()
    };
    count
}

/// The status and attempt of the task row.
pub async fn task_status_and_attempt(
    pool: &TestPool,
    task_id: TaskId,
) -> (TaskIntermediateStatus, i32) {
    let (status, attempt): (String, i32) = sqlx::query_as(sql::TASK_STATUS)
        .bind(*task_id)
        .fetch_one(pool)
        .await
        .unwrap();
    let status = match status.as_str() {
        "running" => TaskIntermediateStatus::Running,
        "scheduled" => TaskIntermediateStatus::Scheduled,
        "should-stop" => TaskIntermediateStatus::ShouldStop,
        other => panic!("unknown task status {other}"),
    };
    (status, attempt)
}

/// Marks the task row as asked to stop.
pub async fn set_should_stop(pool: &TestPool, task_id: TaskId) {
    sqlx::query(sql::SET_SHOULD_STOP)
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap();
}

/// Makes the task due now.
pub async fn make_due_now(pool: &TestPool, task_id: TaskId) {
    sqlx::query(sql::MAKE_DUE_NOW)
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap();
}

/// When the task is due.
pub async fn scheduled_for(pool: &TestPool, task_id: TaskId) -> DateTime<Utc> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let at: DateTime<Utc> = sqlx::query_scalar(sql::SCHEDULED_FOR)
        .bind(*task_id)
        .fetch_one(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let at = sqlx::query_scalar::<_, chrono::NaiveDateTime>(sql::SCHEDULED_FOR)
        .bind(*task_id)
        .fetch_one(pool)
        .await
        .unwrap()
        .and_utc();
    at
}

/// A project row with the id, which the tests of a second project need.
pub async fn insert_project(pool: &TestPool, project_id: &str, name: &str) {
    sqlx::query(sql::INSERT_PROJECT)
        .bind(project_id)
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
}

/// Checks that the database refuses a negative resource demand with its check constraint.
pub async fn assert_negative_demand_refused(pool: &TestPool, task_id: TaskId) {
    let err = sqlx::query(sql::NEGATIVE_DEMAND)
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap_err();
    let db_err = err.as_database_error().unwrap();
    assert!(db_err.is_check_violation(), "{db_err}");
    assert!(
        db_err.message().contains("task_resource_demand_check"),
        "{db_err}"
    );
}

/// `(task id, parent task id, payload)` of the tasks, sorted by id.
pub async fn tasks_parents_and_data(
    pool: &TestPool,
    task_ids: &[TaskId],
) -> Vec<(uuid::Uuid, Option<uuid::Uuid>, serde_json::Value)> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let mut rows: Vec<(uuid::Uuid, Option<uuid::Uuid>, serde_json::Value)> = sqlx::query_as(
        "SELECT task_id, parent_task_id, task_data FROM task WHERE task_id = ANY($1)",
    )
    .bind(task_ids.iter().map(|id| **id).collect::<Vec<_>>())
    .fetch_all(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let mut rows = {
        let marks = vec!["?"; task_ids.len()].join(", ");
        let mut query = sqlx::query_as::<_, (String, Option<String>, String)>(sqlx::AssertSqlSafe(
            format!(
                "SELECT CAST(task_id AS CHAR), CAST(parent_task_id AS CHAR), CAST(task_data AS CHAR) \
             FROM task WHERE task_id IN ({marks})"
            ),
        ));
        for id in task_ids {
            query = query.bind(**id);
        }
        query
            .fetch_all(pool)
            .await
            .unwrap()
            .into_iter()
            .map(|(id, parent, data)| {
                (
                    uuid::Uuid::parse_str(&id).unwrap(),
                    parent.map(|p| uuid::Uuid::parse_str(&p).unwrap()),
                    serde_json::from_str(&data).unwrap(),
                )
            })
            .collect::<Vec<_>>()
    };
    rows.sort_by_key(|row| row.0);
    rows
}

// Statements on task schedule rows and the tasks they produce.

/// Moves every schedule `seconds` closer to its ticks, as if that time had passed.
pub async fn advance_schedules(pool: &TestPool, seconds: i64) {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "UPDATE task_schedule SET anchor = anchor - make_interval(secs => $1), \
         next_run_at = next_run_at - make_interval(secs => $1)",
    )
    .bind(seconds as f64)
    .execute(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        "UPDATE task_schedule SET anchor = anchor - INTERVAL ? SECOND, \
         next_run_at = next_run_at - INTERVAL ? SECOND",
    )
    .bind(seconds)
    .bind(seconds)
    .execute(pool)
    .await
    .unwrap();
}

/// The ids of the tasks whose entity is `entity_id`.
pub async fn task_ids_of_entity(pool: &TestPool, entity_id: uuid::Uuid) -> Vec<uuid::Uuid> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let ids = sqlx::query_scalar("SELECT task_id FROM task WHERE entity_id = $1")
        .bind(entity_id)
        .fetch_all(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let ids = sqlx::query_scalar::<_, String>(
        "SELECT CAST(task_id AS CHAR) FROM task WHERE entity_id = ?",
    )
    .bind(entity_id)
    .fetch_all(pool)
    .await
    .unwrap()
    .iter()
    .map(|id| uuid::Uuid::parse_str(id).unwrap())
    .collect();
    ids
}

/// The ids of every task schedule row.
pub async fn all_schedule_ids(pool: &TestPool) -> Vec<uuid::Uuid> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let ids = sqlx::query_scalar("SELECT schedule_id FROM task_schedule")
        .fetch_all(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let ids =
        sqlx::query_scalar::<_, String>("SELECT CAST(schedule_id AS CHAR) FROM task_schedule")
            .fetch_all(pool)
            .await
            .unwrap()
            .iter()
            .map(|id| uuid::Uuid::parse_str(id).unwrap())
            .collect();
    ids
}

/// The ids the database derives for a project schedule and for a warehouse schedule of
/// project `p`, queue `q`, key `k`, in the warehouse `00000000-0000-0000-0000-000000000001`.
pub async fn derived_schedule_ids(pool: &TestPool) -> (uuid::Uuid, uuid::Uuid) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let ids = sqlx::query_as(
        "SELECT task_schedule_id('p', NULL, 'q', 'k'), \
         task_schedule_id('p', '00000000-0000-0000-0000-000000000001', 'q', 'k')",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let ids = {
        let (a, b): (String, String) = sqlx::query_as(
            "SELECT CAST(task_schedule_id('p', NULL, 'q', 'k') AS CHAR), \
             CAST(task_schedule_id('p', '00000000-0000-0000-0000-000000000001', 'q', 'k') AS CHAR)",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        (
            uuid::Uuid::parse_str(&a).unwrap(),
            uuid::Uuid::parse_str(&b).unwrap(),
        )
    };
    ids
}

/// Sets the spec version of the schedule, as a newer server would have written it.
pub async fn set_schedule_spec_version(pool: &TestPool, schedule_id: uuid::Uuid, version: i32) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "UPDATE task_schedule SET spec_version = $1 WHERE schedule_id = $2";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "UPDATE task_schedule SET spec_version = ? WHERE schedule_id = ?";
    sqlx::query(statement)
        .bind(version)
        .bind(schedule_id)
        .execute(pool)
        .await
        .unwrap();
}

/// The interval of the schedule row, in seconds.
pub async fn schedule_interval_seconds(pool: &TestPool, schedule_id: uuid::Uuid) -> i64 {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "SELECT interval_seconds FROM task_schedule WHERE schedule_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "SELECT interval_seconds FROM task_schedule WHERE schedule_id = ?";
    sqlx::query_scalar(statement)
        .bind(schedule_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Puts the task row in the running state.
pub async fn set_running(pool: &TestPool, task_id: TaskId) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "UPDATE task SET status = 'running' WHERE task_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "UPDATE task SET status = 'running' WHERE task_id = ?";
    sqlx::query(statement)
        .bind(*task_id)
        .execute(pool)
        .await
        .unwrap();
}

/// How many failed attempts of the task the log holds.
pub async fn failed_attempts(pool: &TestPool, task_id: TaskId) -> i64 {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "SELECT count(*) FROM task_log WHERE task_id = $1 AND status = 'failed'";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "SELECT COUNT(*) FROM task_log WHERE task_id = ? AND status = 'failed'";
    sqlx::query_scalar(statement)
        .bind(*task_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Makes every task but `keep` due in an hour.
pub async fn delay_all_tasks_but(pool: &TestPool, keep: TaskId) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "UPDATE task SET scheduled_for = now() + interval '1 hour' WHERE task_id <> $1";
    #[cfg(lakekeeper_test_mariadb)]
    let statement =
        "UPDATE task SET scheduled_for = UTC_TIMESTAMP(6) + INTERVAL 1 HOUR WHERE task_id <> ?";
    sqlx::query(statement)
        .bind(*keep)
        .execute(pool)
        .await
        .unwrap();
}

/// A task queue config row of the project or of one of its warehouses.
pub async fn insert_task_config(
    pool: &TestPool,
    project_id: &str,
    warehouse_id: Option<uuid::Uuid>,
    queue_name: &str,
    config: &str,
) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "INSERT INTO task_config (task_config_id, project_id, warehouse_id, queue_name, \
         config) VALUES ($1, $2, $3, $4, $5::jsonb)";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "INSERT INTO task_config (task_config_id, project_id, warehouse_id, queue_name, \
         config) VALUES (?, ?, ?, ?, ?)";
    sqlx::query(statement)
        .bind(uuid::Uuid::now_v7())
        .bind(project_id)
        .bind(warehouse_id)
        .bind(queue_name)
        .bind(config)
        .execute(pool)
        .await
        .unwrap();
}

/// Tries to insert a schedule row for queue `q` and key `k`, with the id the database derives
/// from the scope unless `schedule_id` is given. Returns the error the database raises.
pub async fn insert_schedule_row_error(
    pool: &TestPool,
    schedule_id: Option<uuid::Uuid>,
    project_id: &str,
    warehouse_id: uuid::Uuid,
    interval_seconds: i64,
) -> sqlx::Error {
    #[cfg(not(lakekeeper_test_mariadb))]
    let result = match schedule_id {
        Some(id) => {
            sqlx::query(
                "INSERT INTO task_schedule (schedule_id, project_id, warehouse_id, queue_name, \
                 schedule_key, interval_seconds, anchor, payload, next_run_at) \
                 VALUES ($1, $2, $3, 'q', 'k', $4, now(), '{}', now())",
            )
            .bind(id)
            .bind(project_id)
            .bind(warehouse_id)
            .bind(interval_seconds)
            .execute(pool)
            .await
        }
        None => {
            sqlx::query(
                "INSERT INTO task_schedule (schedule_id, project_id, warehouse_id, queue_name, \
                 schedule_key, interval_seconds, anchor, payload, next_run_at) \
                 VALUES (task_schedule_id($1, $2, 'q', 'k'), $1, $2, 'q', 'k', $3, now(), '{}', \
                 now())",
            )
            .bind(project_id)
            .bind(warehouse_id)
            .bind(interval_seconds)
            .execute(pool)
            .await
        }
    };
    #[cfg(lakekeeper_test_mariadb)]
    let result = match schedule_id {
        Some(id) => {
            sqlx::query(
                "INSERT INTO task_schedule (schedule_id, project_id, warehouse_id, queue_name, \
                 schedule_key, interval_seconds, anchor, payload, next_run_at) \
                 VALUES (?, ?, ?, 'q', 'k', ?, UTC_TIMESTAMP(6), '{}', UTC_TIMESTAMP(6))",
            )
            .bind(id)
            .bind(project_id)
            .bind(warehouse_id)
            .bind(interval_seconds)
            .execute(pool)
            .await
        }
        None => {
            sqlx::query(
                "INSERT INTO task_schedule (schedule_id, project_id, warehouse_id, queue_name, \
                 schedule_key, interval_seconds, anchor, payload, next_run_at) \
                 VALUES (task_schedule_id(?, ?, 'q', 'k'), ?, ?, 'q', 'k', ?, UTC_TIMESTAMP(6), \
                 '{}', UTC_TIMESTAMP(6))",
            )
            .bind(project_id)
            .bind(warehouse_id)
            .bind(project_id)
            .bind(warehouse_id)
            .bind(interval_seconds)
            .execute(pool)
            .await
        }
    };
    result.unwrap_err()
}

/// Checks that the error is the database refusing a row with the check constraint.
pub fn assert_check_violation(err: &sqlx::Error, constraint: &str) {
    let db_err = err.as_database_error().unwrap();
    assert!(db_err.is_check_violation(), "{db_err}");
    assert!(db_err.message().contains(constraint), "{db_err}");
}

/// Checks that the error is the database refusing a row with the foreign key.
pub fn assert_foreign_key_violation(err: &sqlx::Error, constraint: &str) {
    let db_err = err.as_database_error().unwrap();
    assert!(db_err.is_foreign_key_violation(), "{db_err}");
    assert!(db_err.message().contains(constraint), "{db_err}");
}
