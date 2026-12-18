//! Cleaning up old task logs, on every backend.

use std::sync::LazyLock;

use chrono::{DateTime, Duration, Utc};
#[cfg(feature = "open-api")]
use lakekeeper::utoipa;
use lakekeeper::{
    ProjectId,
    api::management::v1::tasks::ListTasksRequest,
    service::{
        ArcProjectId, CatalogStore as _, WriteTransaction,
        tasks::{
            ScheduleTaskMetadata, SpecializedTask, TaskConfig, TaskData, TaskEntity,
            TaskExecutionDetails, TaskFilter, TaskQueueName,
        },
    },
};
use lakekeeper_integration_tests::{
    BIND, Backend, Conn, TestPool, initialize_warehouse, list_tasks, migrate, test_state,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

const QN_STR: &str = "dummy";
static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| QN_STR.into());

type DummyTask = SpecializedTask<DummyConfig, DummyPayload, DummyExecutionDetails>;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct DummyPayload {}

impl TaskData for DummyPayload {}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
struct DummyConfig {}

impl TaskConfig for DummyConfig {
    fn queue_name() -> &'static TaskQueueName {
        &QUEUE_NAME
    }

    fn max_time_since_last_heartbeat() -> chrono::Duration {
        chrono::Duration::seconds(3600)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
struct DummyExecutionDetails {}

impl TaskExecutionDetails for DummyExecutionDetails {}

async fn get_remaining_task_log_ids(
    pool: &TestPool,
    project_ids: impl IntoIterator<Item = &ArcProjectId>,
) -> Vec<Uuid> {
    let mut conn = Conn::new(pool);
    let filters: Vec<TaskFilter> = project_ids
        .into_iter()
        .map(|project_id| TaskFilter::ProjectId {
            project_id: project_id.clone(),
            include_sub_tasks: true,
        })
        .collect();
    let mut task_ids: Vec<Uuid> = Vec::new();
    for filter in filters {
        let tasks: Vec<Uuid> = list_tasks(
            &filter,
            ListTasksRequest {
                queue_name: Some(vec![QUEUE_NAME.clone()]),
                ..Default::default()
            },
            &mut conn,
        )
        .await
        .unwrap()
        .tasks
        .into_iter()
        .map(|task| task.task_id().into())
        .collect();
        task_ids.extend(tasks);
    }
    task_ids
}

/// A new project, with a warehouse if asked for.
async fn setup_project(pool: &TestPool) -> ArcProjectId {
    let project_id = ProjectId::new_random();
    let (project_id, _) =
        initialize_warehouse(test_state(pool), None, Some(&project_id), None, true).await;
    project_id
}

async fn schedule_task_at(
    pool: &TestPool,
    project_id: &ArcProjectId,
    entity: TaskEntity,
    scheduled_for: DateTime<Utc>,
) -> Uuid {
    let mut tx = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();

    let task_metadata = ScheduleTaskMetadata {
        resource_demand: None,
        project_id: project_id.clone(),
        parent_task_id: None,
        scheduled_for: Some(scheduled_for),
        entity,
    };
    let task_id =
        *DummyTask::schedule_task::<Backend>(task_metadata, DummyPayload {}, tx.transaction())
            .await
            .unwrap()
            .inserted()
            .unwrap();
    tx.commit().await.unwrap();
    task_id
}

/// Makes the logs of the task look as if they were written at `created_at`.
async fn age_task_log(pool: &TestPool, task_id: Uuid, created_at: DateTime<Utc>) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let created_at_value = created_at;
    #[cfg(lakekeeper_test_mariadb)]
    let created_at_value = created_at.naive_utc();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE task_log SET created_at = {} WHERE task_id = {}",
        BIND[0], BIND[1]
    )))
    .bind(created_at_value)
    .bind(task_id)
    .execute(pool)
    .await
    .unwrap();
}

async fn schedule_and_finish_task_at(
    pool: &TestPool,
    project_id: &ArcProjectId,
    entity: TaskEntity,
    created_at: DateTime<Utc>,
) -> Uuid {
    let task_id = schedule_task_at(pool, project_id, entity, created_at).await;

    let catalog_state = test_state(pool);
    let task = DummyTask::pick_new_task::<Backend>(catalog_state.clone())
        .await
        .unwrap()
        .unwrap();

    task.record_success::<Backend>(catalog_state, None).await;

    age_task_log(pool, task_id, created_at).await;

    task_id
}

/// How many log rows the task has.
async fn log_rows(pool: &TestPool, task_id: Uuid) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM task_log WHERE task_id = {}",
        BIND[0]
    )))
    .bind(task_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn cleanup(pool: &TestPool, retention_period: Duration, project_id: &ArcProjectId) {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    Backend::cleanup_task_logs_older_than(transaction.transaction(), retention_period, project_id)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
}

#[sqlx::test]
async fn test_cleanup_task_logs_older_than_removes_project_task_logs_older_than_retention_time(
    pool: TestPool,
) {
    migrate(&pool).await;
    let project_id = setup_project(&pool).await;

    let retention_period = Duration::days(90);
    let old_created_at = Utc::now() - retention_period - Duration::days(10);
    let new_created_at = Utc::now() - retention_period + Duration::days(10);

    let new_task_id =
        schedule_and_finish_task_at(&pool, &project_id, TaskEntity::Project, new_created_at).await;
    schedule_and_finish_task_at(&pool, &project_id, TaskEntity::Project, old_created_at).await;

    cleanup(&pool, retention_period, &project_id).await;

    let remaining_task_logs = get_remaining_task_log_ids(&pool, [&project_id]).await;
    assert_eq!(remaining_task_logs.len(), 1);
    assert_eq!(new_task_id, remaining_task_logs[0]);
}

#[sqlx::test]
async fn test_cleanup_task_logs_older_than_removes_warehouse_task_logs_older_than_retention_time(
    pool: TestPool,
) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project = ProjectId::new_random();
    let (project_id, warehouse_id) =
        initialize_warehouse(state, None, Some(&project), None, true).await;

    let retention_period = Duration::days(90);
    let old_created_at = Utc::now() - retention_period - Duration::days(10);
    let new_created_at = Utc::now() - retention_period + Duration::days(10);

    let new_task_id = schedule_and_finish_task_at(
        &pool,
        &project_id,
        TaskEntity::Warehouse { warehouse_id },
        new_created_at,
    )
    .await;
    schedule_and_finish_task_at(
        &pool,
        &project_id,
        TaskEntity::Warehouse { warehouse_id },
        old_created_at,
    )
    .await;

    cleanup(&pool, retention_period, &project_id).await;

    let remaining_task_logs = get_remaining_task_log_ids(&pool, [&project_id]).await;
    assert_eq!(remaining_task_logs.len(), 1);
    assert_eq!(new_task_id, remaining_task_logs[0]);
}

#[sqlx::test]
async fn test_cleanup_task_logs_older_than_removes_ignores_task_logs_of_other_projects(
    pool: TestPool,
) {
    migrate(&pool).await;
    let project_id_a = setup_project(&pool).await;
    let project_id_b = setup_project(&pool).await;

    let retention_period = Duration::days(90);
    let created_at = Utc::now() - retention_period - Duration::days(10);

    schedule_and_finish_task_at(&pool, &project_id_a, TaskEntity::Project, created_at).await;
    let task_id_project_b =
        schedule_and_finish_task_at(&pool, &project_id_b, TaskEntity::Project, created_at).await;

    cleanup(&pool, retention_period, &project_id_a).await;

    let remaining_task_logs =
        get_remaining_task_log_ids(&pool, [&project_id_a, &project_id_b]).await;
    assert_eq!(remaining_task_logs.len(), 1);
    assert_eq!(task_id_project_b, remaining_task_logs[0]);
}

/// The log of a task that failed and waits for its retry stays, however old it is: the task is
/// not finished. The log of a finished one goes.
#[sqlx::test]
async fn test_cleanup_task_logs_older_than_keeps_the_logs_of_a_task_waiting_for_a_retry(
    pool: TestPool,
) {
    migrate(&pool).await;
    let project_id = setup_project(&pool).await;
    let retention_period = Duration::days(90);
    let old = Utc::now() - retention_period - Duration::days(10);

    let finished = schedule_and_finish_task_at(&pool, &project_id, TaskEntity::Project, old).await;
    let retrying = schedule_task_at(&pool, &project_id, TaskEntity::Project, old).await;
    let catalog_state = test_state(&pool);
    let task = DummyTask::pick_new_task::<Backend>(catalog_state.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Uuid::from(task.task_id()), retrying);
    task.record_failure::<Backend>(catalog_state, "failed once")
        .await;
    age_task_log(&pool, retrying, old).await;
    assert_eq!(log_rows(&pool, retrying).await, 1);
    assert_eq!(log_rows(&pool, finished).await, 1);

    cleanup(&pool, retention_period, &project_id).await;

    assert_eq!(log_rows(&pool, retrying).await, 1);
    assert_eq!(log_rows(&pool, finished).await, 0);
}
