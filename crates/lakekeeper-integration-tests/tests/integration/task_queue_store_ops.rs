//! Task queue operations through the catalog store, on every backend.

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
    vec,
};

use chrono::{DateTime, SubsecRound, Utc};
use iceberg_ext::catalog::rest::IcebergErrorResponse;
use itertools::Itertools;
#[cfg(feature = "open-api")]
use lakekeeper::utoipa;
use lakekeeper::{
    ProjectId, WarehouseId,
    api::management::v1::{
        task_queue::{QueueConfig, SetTaskQueueConfigRequest},
        tasks::{TaskStatus, TaskStatus as ApiTaskStatus},
    },
    service::{
        ArcProjectId, CatalogStore, CatalogTaskOps as _, TableId, Transaction, WriteTransaction,
        authz::AllowAllAuthorizer,
        task_configs::TaskQueueConfigFilter,
        tasks::{
            CancelTasksFilter, DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT, FailedAttempt, FailureKind,
            RetryDecision, RetryPolicy, ScheduleTaskMetadata, SpecializedTask, Task, TaskAttemptId,
            TaskCheckState, TaskConfig, TaskData, TaskDetailsScope, TaskEntity,
            TaskExecutionDetails, TaskId, TaskInput, TaskIntermediateStatus, TaskOutcome,
            TaskQueueDemandRequest, TaskQueueName, TaskResourceDemandRange, WarehouseTaskEntityId,
        },
    },
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, Conn, HeldTasks, SetupTestCatalog, TEST_RETRY_POLICY, TestPool,
    assert_negative_demand_refused, attempt_log, cancel_scheduled_tasks, check_and_heartbeat_task,
    demands, expire_heartbeat, get_task_details, get_task_queue_config, insert_project, list_tasks,
    make_due_now, migrate, pick_task, pick_task_with_retry_policy, queue_task_batch,
    record_failure, record_failure_without_backoff, record_success, request_tasks_stop,
    reschedule_tasks_for, retry_delay, running_first_attempts, scheduled_for, set_picked,
    set_should_stop, set_task_queue_config, setup_warehouse, task_and_log_rows, task_count,
    task_queue_demand, task_queue_oldest_due, task_status_and_attempt, test_state,
    wait_for_a_lock_wait,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

#[allow(clippy::too_many_arguments)]
async fn queue_task(
    conn: &mut Conn,
    queue_name: &TaskQueueName,
    parent_task_id: Option<TaskId>,
    project_id: ArcProjectId,
    scheduled_for: Option<DateTime<Utc>>,
    payload: Option<serde_json::Value>,
    entity: TaskEntity,
) -> Result<Option<TaskId>, IcebergErrorResponse> {
    Ok(queue_task_batch(
        conn,
        queue_name,
        vec![TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand: None,
                project_id,
                parent_task_id,
                scheduled_for,
                entity,
            },
            payload: payload.unwrap_or(serde_json::json!({})),
        }],
    )
    .await?
    .pop()
    .map(|x| x.task_id))
}

fn generate_tq_name() -> TaskQueueName {
    TaskQueueName::from(format!("test-{}", Uuid::now_v7()))
}

#[sqlx::test]
async fn test_queue_task(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;

    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();
    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap();

    assert!(
        queue_task(
            &mut conn,
            &tq_name,
            None,
            project_id.clone(),
            None,
            None,
            TaskEntity::EntityInWarehouse {
                warehouse_id,
                entity_id,
                entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
            },
        )
        .await
        .unwrap()
        .is_none()
    );

    let entity_id3 = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id3 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity_id3,
            entity_name: vec![format!("entity-{}", entity_id3.as_uuid())],
        },
    )
    .await
    .unwrap();

    assert_ne!(id, id3);
}

#[sqlx::test]
async fn test_pick_task_dual_reads_legacy_queue_name(pool: TestPool) {
    // A task enqueued under a queue's pre-rename name must still be picked
    // up when the worker polls under the current name plus the legacy
    // alias. This is what keeps in-flight soft-deletions finalizing across
    // the `tabular_expiration` -> `soft_deletion` rename.
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let legacy_name = TaskQueueName::from("tabular_expiration");
    let current_name = TaskQueueName::from("soft_deletion");
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id = queue_task(
        &mut conn,
        &legacy_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    // Polling under the current name alone must NOT match the legacy row.
    let none = pick_task(
        &pool,
        &current_name,
        &[],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
    )
    .await
    .unwrap();
    assert!(
        none.is_none(),
        "legacy-named task must not match the current name without the alias"
    );

    // With the legacy alias supplied, the same poll picks it up.
    let task = pick_task(
        &pool,
        &current_name,
        &[&legacy_name],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(task.task_id(), id);
    assert_eq!(&task.queue_name, &legacy_name);
}

/// Queues a task of `queue_name` for a new table, due at `scheduled_for`.
async fn queue_due(
    pool: &TestPool,
    queue_name: &TaskQueueName,
    warehouse_id: WarehouseId,
    project_id: &ArcProjectId,
    scheduled_for: DateTime<Utc>,
) -> TaskId {
    let mut conn = Conn::new(pool);
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    queue_task(
        &mut conn,
        queue_name,
        None,
        project_id.clone(),
        Some(scheduled_for),
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap()
}

/// Picks tasks of `queue_name` and `legacy_name` until none is left.
async fn pick_until_none(
    pool: &TestPool,
    queue_name: &TaskQueueName,
    legacy_name: &TaskQueueName,
) -> Vec<TaskId> {
    let mut picked = Vec::new();
    while let Some(task) = pick_task(
        pool,
        queue_name,
        &[legacy_name],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
    )
    .await
    .unwrap()
    {
        picked.push(task.task_id());
    }
    picked
}

#[sqlx::test]
async fn test_pick_takes_the_oldest_due_task_across_queue_names(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let current = generate_tq_name();
    let legacy = generate_tq_name();
    let now = Utc::now();
    let ago = |minutes| now - chrono::Duration::minutes(minutes);
    let current_3 = queue_due(&pool, &current, warehouse_id, &project_id, ago(3)).await;
    let current_1 = queue_due(&pool, &current, warehouse_id, &project_id, ago(1)).await;
    let legacy_2 = queue_due(&pool, &legacy, warehouse_id, &project_id, ago(2)).await;
    let legacy_1 = queue_due(&pool, &legacy, warehouse_id, &project_id, ago(1)).await;
    queue_due(&pool, &legacy, warehouse_id, &project_id, ago(-60)).await;

    // task_id breaks the tie of the two tasks due a minute ago.
    let mut tied = [current_1, legacy_1];
    tied.sort_by_key(|id| **id);
    assert_eq!(
        pick_until_none(&pool, &current, &legacy).await,
        vec![current_3, legacy_2, tied[0], tied[1]]
    );
}

#[sqlx::test]
async fn test_pick_skips_the_tasks_another_picker_holds(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let current = generate_tq_name();
    let legacy = generate_tq_name();
    let now = Utc::now();
    let ago = |minutes| now - chrono::Duration::minutes(minutes);
    let current_3 = queue_due(&pool, &current, warehouse_id, &project_id, ago(3)).await;
    let current_1 = queue_due(&pool, &current, warehouse_id, &project_id, ago(1)).await;
    let legacy_2 = queue_due(&pool, &legacy, warehouse_id, &project_id, ago(2)).await;

    // Another picker holds the oldest task of each name.
    let holder = HeldTasks::lock(&pool, &[current_3, legacy_2]).await;
    let picked = pick_task(
        &pool,
        &current,
        &[&legacy],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(picked.task_id(), current_1);

    holder.release().await;
    assert_eq!(
        pick_until_none(&pool, &current, &legacy).await,
        vec![current_3, legacy_2]
    );
}

#[sqlx::test]
async fn test_concurrent_pickers_pick_each_task_once(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let current = generate_tq_name();
    let legacy = generate_tq_name();
    let now = Utc::now();
    let mut queued = Vec::new();
    for i in 0..50 {
        let queue_name = if i % 2 == 0 { &current } else { &legacy };
        // Five distinct due times, so the pickers also race over ties.
        let scheduled_for = now - chrono::Duration::minutes(i % 5);
        queued.push(queue_due(&pool, queue_name, warehouse_id, &project_id, scheduled_for).await);
    }

    let pickers = (0..8)
        .map(|_| {
            let (pool, current, legacy) = (pool.clone(), current.clone(), legacy.clone());
            tokio::spawn(async move { pick_until_none(&pool, &current, &legacy).await })
        })
        .collect::<Vec<_>>();
    let mut picked = Vec::new();
    for picker in pickers {
        picked.extend(picker.await.unwrap());
    }

    picked.sort_by_key(|id| **id);
    queued.sort_by_key(|id| **id);
    assert_eq!(picked, queued);
    let once = running_first_attempts(&pool, &queued).await;
    assert_eq!(once, 50);
}

#[sqlx::test]
async fn test_failed_tasks_retry_attempts(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);

    record_failure_without_backoff(&task, 5, "test details", &mut Conn::new(&pool))
        .await
        .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 2);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);

    record_failure_without_backoff(&task, 2, "test", &mut Conn::new(&pool))
        .await
        .unwrap();

    assert!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .is_none()
    );
}

#[sqlx::test]
async fn test_success_tasks_are_not_polled(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let tq_name = generate_tq_name();

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);

    record_success(&task, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();

    assert!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .is_none()
    );
}

#[sqlx::test]
async fn test_success_tasks_can_be_reinserted_with_new_id(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let tq_name = generate_tq_name();

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"a": "a"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity,
            entity_name: vec![format!("entity-{}", entity.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(task.data, serde_json::json!({"a": "a"}));

    record_success(&task, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();

    let id2 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        Some(serde_json::json!({"b": "b"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity,
            entity_name: vec![format!("entity-{}", entity.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_ne!(id, id2);

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), id2);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(task.data, serde_json::json!({"b": "b"}));
}

#[sqlx::test]
async fn test_cancelled_tasks_can_be_reinserted(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();

    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"a": "a"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity,
            entity_name: vec![format!("entity-{}", entity.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![id]),
        Some(&tq_name),
        &[],
        false,
    )
    .await
    .unwrap();

    let id2 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        Some(serde_json::json!({"b": "b"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity,
            entity_name: vec![format!("entity-{}", entity.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_ne!(id, id2);

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id2);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(task.data, serde_json::json!({"b": "b"}));
}

#[sqlx::test]
async fn test_failed_tasks_can_be_reinserted(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let tq_name = generate_tq_name();

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"a": "a"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity,
            entity_name: vec![format!("entity-{}", entity.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(task.data, serde_json::json!({"a": "a"}));

    record_failure_without_backoff(&task, 1, "failed", &mut Conn::new(&pool))
        .await
        .unwrap();

    let id2 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        Some(serde_json::json!({"b": "b"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity,
            entity_name: vec![format!("entity-{}", entity.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();
    assert_ne!(id, id2);

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), id2);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(task.data, serde_json::json!({"b": "b"}));
}

#[sqlx::test]
async fn test_scheduled_tasks_are_polled_later(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let tq_name = generate_tq_name();
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let scheduled_for = Utc::now() + chrono::Duration::milliseconds(500);
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        Some(scheduled_for),
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap(),
        None
    );

    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
}

#[sqlx::test]
async fn test_stale_tasks_are_picked_up_again(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], chrono::Duration::milliseconds(500))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);

    tokio::time::sleep(std::time::Duration::from_millis(600)).await;

    let task = pick_task(&pool, &tq_name, &[], chrono::Duration::milliseconds(500))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 2);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(
        attempt_log(&pool, id).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.".to_string())
        )]
    );
}

/// Queue one table task and pick it with a heartbeat timeout of 500 ms.
async fn queue_and_pick_timing_out_task(
    pool: &TestPool,
    retry_policy: RetryPolicy,
) -> (TaskQueueName, Task) {
    let mut conn = Conn::new(pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();
    let task = pick_task_with_retry_policy(
        pool,
        &tq_name,
        &[],
        chrono::Duration::milliseconds(500),
        retry_policy,
        TaskResourceDemandRange::default(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(task.attempt(), 1);
    (tq_name, task)
}

#[sqlx::test]
async fn test_timed_out_attempt_is_retried_after_its_backoff(pool: TestPool) {
    migrate(&pool).await;
    let policy = RetryPolicy {
        max_retries: 5,
        retry_decision: |failed| {
            RetryDecision::retry(chrono::Duration::minutes(i64::from(failed.attempt) * 10))
        },
    };
    let (tq_name, task) = queue_and_pick_timing_out_task(&pool, policy).await;
    expire_heartbeat(&pool, task.task_id()).await;

    assert!(
        pick_task_with_retry_policy(
            &pool,
            &tq_name,
            &[],
            chrono::Duration::milliseconds(500),
            policy,
            TaskResourceDemandRange::default(),
        )
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(
        retry_delay(&pool, task.task_id(), 1).await,
        chrono::Duration::seconds(600)
    );

    // The worker of attempt 1 reports after its attempt was recorded as timed out.
    let mut conn = Conn::new(&pool);
    let err = record_success(&task, &mut conn, None).await.unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (409, "TaskAttemptAlreadyCompleted")
    );
    let err = record_failure_without_backoff(&task, 5, "late", &mut conn)
        .await
        .unwrap_err();
    assert_eq!(
        (err.error.code, err.error.r#type.as_str()),
        (409, "TaskAttemptAlreadyFailed")
    );

    let (status, attempt) = task_status_and_attempt(&pool, task.task_id()).await;
    assert_eq!((status, attempt), (TaskIntermediateStatus::Scheduled, 1));
    assert_eq!(
        attempt_log(&pool, task.task_id()).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.".to_string())
        )]
    );
}

#[sqlx::test]
async fn test_timed_out_last_attempt_fails_the_task(pool: TestPool) {
    migrate(&pool).await;
    let policy = RetryPolicy {
        max_retries: 1,
        retry_decision: |_| RetryDecision::retry(chrono::Duration::zero()),
    };
    let (tq_name, task) = queue_and_pick_timing_out_task(&pool, policy).await;
    expire_heartbeat(&pool, task.task_id()).await;

    assert!(
        pick_task_with_retry_policy(
            &pool,
            &tq_name,
            &[],
            chrono::Duration::milliseconds(500),
            policy,
            TaskResourceDemandRange::default(),
        )
        .await
        .unwrap()
        .is_none()
    );
    let active = task_count(&pool, task.task_id()).await;
    assert_eq!(active, 0);
    assert_eq!(
        attempt_log(&pool, task.task_id()).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.".to_string())
        )]
    );
}

#[sqlx::test]
async fn test_timed_out_attempt_asked_to_stop_is_retried(pool: TestPool) {
    migrate(&pool).await;
    let (tq_name, task) = queue_and_pick_timing_out_task(&pool, TEST_RETRY_POLICY).await;
    set_should_stop(&pool, task.task_id()).await;
    expire_heartbeat(&pool, task.task_id()).await;

    let retried = pick_task(&pool, &tq_name, &[], chrono::Duration::milliseconds(500))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((retried.task_id(), retried.attempt()), (task.task_id(), 2));
    assert_eq!(
        attempt_log(&pool, task.task_id()).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.".to_string())
        )]
    );
}

/// Fails a task's first attempt, then cancels it with the filter `filter` builds from it while
/// it waits for its retry.
async fn assert_cancelling_a_task_waiting_for_its_retry_logs_the_cancellation(
    pool: TestPool,
    filter: impl FnOnce(&Task) -> CancelTasksFilter,
) {
    let (_, task) = queue_and_pick_timing_out_task(&pool, TEST_RETRY_POLICY).await;
    let mut conn = Conn::new(&pool);
    record_failure(
        &task,
        5,
        &RetryDecision::retry(chrono::Duration::hours(1)),
        "boom",
        &mut conn,
    )
    .await
    .unwrap();

    cancel_scheduled_tasks(&mut conn, filter(&task), None, &[], false)
        .await
        .unwrap();
    let active = task_count(&pool, task.task_id()).await;
    assert_eq!(active, 0);
    assert_eq!(
        attempt_log(&pool, task.task_id()).await,
        vec![
            (1, TaskOutcome::Failed, Some("boom".to_string())),
            (2, TaskOutcome::Cancelled, None),
        ]
    );
}

#[sqlx::test]
async fn test_cancelling_by_id_a_task_waiting_for_its_retry_logs_the_cancellation(pool: TestPool) {
    migrate(&pool).await;
    assert_cancelling_a_task_waiting_for_its_retry_logs_the_cancellation(pool, |task| {
        CancelTasksFilter::TaskIds(vec![task.task_id()])
    })
    .await;
}

#[sqlx::test]
async fn test_cancelling_by_warehouse_a_task_waiting_for_its_retry_logs_the_cancellation(
    pool: TestPool,
) {
    migrate(&pool).await;
    assert_cancelling_a_task_waiting_for_its_retry_logs_the_cancellation(pool, |task| {
        CancelTasksFilter::WarehouseId {
            warehouse_id: task.task_metadata.warehouse_id().unwrap(),
        }
    })
    .await;
}

#[sqlx::test]
async fn test_cancelling_by_project_a_task_waiting_for_its_retry_logs_the_cancellation(
    pool: TestPool,
) {
    migrate(&pool).await;
    assert_cancelling_a_task_waiting_for_its_retry_logs_the_cancellation(pool, |task| {
        CancelTasksFilter::ProjectId {
            project_id: (**task.task_metadata.project_id()).clone(),
            include_sub_tasks: true,
        }
    })
    .await;
}

#[sqlx::test]
async fn test_cancelling_a_running_task_while_its_failure_commits_logs_the_cancellation(
    pool: TestPool,
) {
    migrate(&pool).await;
    let (_, task) = queue_and_pick_timing_out_task(&pool, TEST_RETRY_POLICY).await;
    let mut failure = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    Backend::record_task_failure(
        task.id(),
        "boom",
        5,
        &RetryDecision::retry(chrono::Duration::hours(1)),
        &mut failure.transaction(),
    )
    .await
    .unwrap();

    let cancel = tokio::spawn({
        let pool = pool.clone();
        let task_id = task.task_id();
        async move {
            let mut conn = Conn::new(&pool);
            cancel_scheduled_tasks(
                &mut conn,
                CancelTasksFilter::TaskIds(vec![task_id]),
                None,
                &[],
                true,
            )
            .await
        }
    });
    // The cancel waits for the failure's row lock.
    wait_for_a_lock_wait(&pool).await;
    failure.commit().await.unwrap();
    cancel.await.unwrap().unwrap();

    assert_eq!(
        attempt_log(&pool, task.task_id()).await,
        vec![
            (1, TaskOutcome::Failed, Some("boom".to_string())),
            (2, TaskOutcome::Cancelled, None),
        ]
    );
}

/// Queue a table task with `resource_demand`, due `minutes_ago` minutes ago.
async fn queue_with_demand(
    pool: &TestPool,
    queue_name: &TaskQueueName,
    warehouse_id: WarehouseId,
    project_id: &ArcProjectId,
    resource_demand: Option<i64>,
    minutes_ago: i64,
) -> TaskId {
    queue_scheduled_for(
        pool,
        queue_name,
        warehouse_id,
        project_id,
        resource_demand,
        Utc::now() - chrono::Duration::minutes(minutes_ago),
    )
    .await
}

/// Queue a table task with `resource_demand`, due at `scheduled_for`.
async fn queue_scheduled_for(
    pool: &TestPool,
    queue_name: &TaskQueueName,
    warehouse_id: WarehouseId,
    project_id: &ArcProjectId,
    resource_demand: Option<i64>,
    scheduled_for: DateTime<Utc>,
) -> TaskId {
    let mut conn = Conn::new(pool);
    queue_task_batch(
        &mut conn,
        queue_name,
        vec![TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand,
                project_id: project_id.clone(),
                parent_task_id: None,
                scheduled_for: Some(scheduled_for),
                entity: TaskEntity::EntityInWarehouse {
                    warehouse_id,
                    entity_id: WarehouseTaskEntityId::Table {
                        table_id: Uuid::now_v7().into(),
                    },
                    entity_name: vec!["t".to_string()],
                },
            },
            payload: serde_json::json!({}),
        }],
    )
    .await
    .unwrap()
    .pop()
    .unwrap()
    .task_id
}

async fn pick_in(
    pool: &TestPool,
    queue_name: &TaskQueueName,
    retry_policy: RetryPolicy,
    range: TaskResourceDemandRange,
) -> Option<Task> {
    pick_task_with_retry_policy(
        pool,
        queue_name,
        &[],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
        retry_policy,
        range,
    )
    .await
    .unwrap()
}

#[sqlx::test]
async fn test_resource_demand_travels_with_the_task(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let task_id = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(7), 3).await;
    let cancelled = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(8), 2).await;
    let failed = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(9), 1).await;
    let mut conn = Conn::new(&pool);
    let listed = || {
        let (pool, project_id, q) = (pool.clone(), project_id.clone(), q.clone());
        async move {
            list_tasks(
                &lakekeeper::service::tasks::TaskFilter::WarehouseId {
                    warehouse_id,
                    project_id,
                },
                &lakekeeper::api::management::v1::tasks::ListTasksRequest::builder()
                    .queue_name(Some(vec![q]))
                    .build(),
                &mut Conn::new(&pool),
            )
            .await
            .unwrap()
            .tasks
            .into_iter()
            .map(|t| (t.task_id(), t.task_metadata.resource_demand()))
            .collect::<HashMap<_, _>>()
        }
    };
    let all = HashMap::from([(task_id, Some(7)), (cancelled, Some(8)), (failed, Some(9))]);
    assert_eq!(listed().await, all);
    let task = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (task.task_id(), task.task_metadata.resource_demand()),
        (task_id, Some(7))
    );
    let details = || {
        let (pool, project_id) = (pool.clone(), project_id.clone());
        async move {
            get_task_details(
                task_id,
                TaskDetailsScope::Warehouse {
                    project_id,
                    warehouse_id,
                },
                10,
                &pool,
            )
            .await
            .unwrap()
            .unwrap()
            .task
            .task_metadata
            .resource_demand()
        }
    };
    assert_eq!(details().await, Some(7));

    // Every outcome logs the attempt's resource demand.
    record_success(&task, &mut conn, None).await.unwrap();
    assert_eq!(details().await, Some(7));
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![cancelled]),
        None,
        &[],
        false,
    )
    .await
    .unwrap();
    let task = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), failed);
    record_failure(
        &task,
        1,
        &RetryDecision::retry(chrono::Duration::zero()),
        "boom",
        &mut conn,
    )
    .await
    .unwrap();
    assert_eq!(
        [
            demands(&pool, task_id).await,
            demands(&pool, cancelled).await,
            demands(&pool, failed).await
        ],
        [
            (vec![], vec![(1, Some(7))]),
            (vec![], vec![(0, Some(8))]),
            (vec![], vec![(1, Some(9))])
        ]
    );
    assert_eq!(listed().await, all);
}

#[sqlx::test]
async fn test_pick_takes_only_tasks_in_its_resource_demand_range(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let pick_all = |q: TaskQueueName, range: TaskResourceDemandRange| {
        let pool = pool.clone();
        async move {
            let mut picked = Vec::new();
            while let Some(task) = pick_in(&pool, &q, TEST_RETRY_POLICY, range).await {
                picked.push(task.task_id());
            }
            picked
        }
    };

    // Up to 10, inclusive; a task without a resource demand counts as 0.
    let q = generate_tq_name();
    queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(11), 5).await;
    let unset = queue_with_demand(&pool, &q, warehouse_id, &project_id, None, 4).await;
    let ten = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(10), 3).await;
    let zero = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(0), 2).await;
    let five = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(5), 1).await;
    let up_to_ten = TaskResourceDemandRange::builder().at_most(10).build();
    assert_eq!(pick_all(q, up_to_ten).await, vec![unset, ten, zero, five]);

    // Above 10, exclusive; above 0 leaves out 0 and tasks without one.
    let q = generate_tq_name();
    let eleven = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(11), 5).await;
    queue_with_demand(&pool, &q, warehouse_id, &project_id, None, 4).await;
    let ten = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(10), 3).await;
    queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(0), 2).await;
    let above_ten = TaskResourceDemandRange::builder().above(10).build();
    assert_eq!(pick_all(q.clone(), above_ten).await, vec![eleven]);
    let above_zero = TaskResourceDemandRange::builder().above(0).build();
    assert_eq!(pick_all(q, above_zero).await, vec![ten]);

    // Both bounds.
    let q = generate_tq_name();
    queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(11), 4).await;
    let ten = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(10), 3).await;
    let six = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(6), 2).await;
    queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(5), 1).await;
    let six_to_ten = TaskResourceDemandRange::builder()
        .above(5)
        .at_most(10)
        .build();
    assert_eq!(pick_all(q.clone(), six_to_ten).await, vec![ten, six]);

    // An empty range picks nothing.
    let empty = TaskResourceDemandRange::builder()
        .above(5)
        .at_most(5)
        .build();
    assert!(empty.is_empty());
    assert_eq!(pick_all(q, empty).await, vec![]);
}

#[sqlx::test]
async fn test_filtered_pick_closes_a_timed_out_attempt_outside_its_range(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let task_id = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(20), 1).await;
    pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    expire_heartbeat(&pool, task_id).await;

    let up_to_ten = TaskResourceDemandRange::builder().at_most(10).build();
    assert!(
        pick_in(&pool, &q, TEST_RETRY_POLICY, up_to_ten)
            .await
            .is_none()
    );
    assert_eq!(
        attempt_log(&pool, task_id).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.".to_string())
        )]
    );
    assert_eq!(
        demands(&pool, task_id).await,
        (vec![Some(20)], vec![(1, Some(20))])
    );
}

#[sqlx::test]
async fn test_a_retry_decision_can_give_up(pool: TestPool) {
    // Give up on a timed-out attempt above 10; retry anything else.
    let policy = RetryPolicy {
        max_retries: 5,
        retry_decision: |failed| {
            if failed.resource_demand > Some(10) {
                RetryDecision::give_up("above the largest class")
            } else {
                RetryDecision::retry(chrono::Duration::zero())
            }
        },
    };
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let everything = TaskResourceDemandRange::default();
    let small = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(10), 2).await;
    let large = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(11), 1).await;
    for task_id in [small, large] {
        let task = pick_in(&pool, &q, policy, everything).await.unwrap();
        assert_eq!(task.task_id(), task_id);
    }
    expire_heartbeat(&pool, small).await;
    expire_heartbeat(&pool, large).await;

    // Each pick first closes one timed-out attempt: `small` is retried, `large` is not.
    let task = pick_in(&pool, &q, policy, everything).await.unwrap();
    assert_eq!((task.task_id(), task.attempt()), (small, 2));
    assert!(pick_in(&pool, &q, policy, everything).await.is_none());
    assert_eq!(
        attempt_log(&pool, large).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.\nNot retried: above the largest class".to_string())
        )]
    );
    assert_eq!(demands(&pool, large).await, (vec![], vec![(1, Some(11))]));

    // A reported failure gives up with its reason, also on its last attempt.
    let mut conn = Conn::new(&pool);
    record_failure(&task, 2, &RetryDecision::give_up("no"), "boom", &mut conn)
        .await
        .unwrap();
    assert_eq!(
        attempt_log(&pool, small).await,
        vec![
            (
                1,
                TaskOutcome::Failed,
                Some("Attempt timed out.".to_string())
            ),
            (
                2,
                TaskOutcome::Failed,
                Some("boom\nNot retried: no".to_string())
            )
        ]
    );
    assert_eq!(
        demands(&pool, small).await,
        (vec![], vec![(1, Some(10)), (2, Some(10))])
    );
}

#[sqlx::test]
async fn test_retry_policy_sets_the_resource_demand_of_a_timed_out_attempts_retry(pool: TestPool) {
    // Double the demand of an attempt that timed out without saying it was terminating.
    let policy = RetryPolicy {
        max_retries: 5,
        retry_decision: |failed| {
            let terminating = failed
                .execution_details
                .is_some_and(|d| d.get("terminating").is_some());
            let retry = RetryDecision::retry(chrono::Duration::zero());
            if failed.kind == FailureKind::TimedOut && !terminating {
                retry.with_resource_demand(failed.resource_demand.unwrap_or(1) * 2)
            } else {
                retry
            }
        },
    };
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let task_id = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(8), 1).await;
    let everything = TaskResourceDemandRange::default();
    let mut conn = Conn::new(&pool);
    let heartbeat = |task: Task, details: serde_json::Value| {
        let pool = pool.clone();
        async move {
            let mut conn = Conn::new(&pool);
            let state = check_and_heartbeat_task(&mut conn, &task, 0.5, Some(details))
                .await
                .unwrap();
            assert_eq!(state, TaskCheckState::Continue);
        }
    };

    let task = pick_in(&pool, &q, policy, everything).await.unwrap();
    heartbeat(task, serde_json::json!({"rss": 1})).await;
    expire_heartbeat(&pool, task_id).await;
    let task = pick_in(&pool, &q, policy, everything).await.unwrap();
    assert_eq!(
        (task.attempt(), task.task_metadata.resource_demand()),
        (2, Some(16))
    );
    assert_eq!(
        demands(&pool, task_id).await,
        (vec![Some(16)], vec![(1, Some(8))])
    );

    // A terminating attempt keeps its demand.
    heartbeat(task, serde_json::json!({"terminating": true})).await;
    expire_heartbeat(&pool, task_id).await;
    let task = pick_in(&pool, &q, policy, everything).await.unwrap();
    assert_eq!(
        (task.attempt(), task.task_metadata.resource_demand()),
        (3, Some(16))
    );

    // A reported failure sets the demand it is recorded with; a negative one counts as 0.
    record_failure(
        &task,
        5,
        &RetryDecision::retry(chrono::Duration::zero()).with_resource_demand(32),
        "boom",
        &mut conn,
    )
    .await
    .unwrap();
    let task = pick_in(&pool, &q, policy, everything).await.unwrap();
    assert_eq!(task.task_metadata.resource_demand(), Some(32));
    record_failure(
        &task,
        5,
        &RetryDecision::retry(chrono::Duration::zero()).with_resource_demand(-5),
        "boom",
        &mut conn,
    )
    .await
    .unwrap();
    assert_eq!(
        demands(&pool, task_id).await,
        (
            vec![Some(0)],
            vec![(1, Some(8)), (2, Some(16)), (3, Some(16)), (4, Some(32))]
        )
    );

    // Task details show the demand of each attempt.
    let details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        (
            details.task.task_metadata.resource_demand(),
            details
                .attempts
                .iter()
                .map(|a| (a.attempt, a.resource_demand))
                .collect_vec()
        ),
        (
            Some(0),
            vec![(4, Some(32)), (3, Some(16)), (2, Some(16)), (1, Some(8))]
        )
    );
}

/// A queue's [`TaskConfig::retry_decision`] applies to the failures its tasks report.
#[sqlx::test]
async fn test_task_config_sets_the_resource_demand_of_a_reported_failures_retry(pool: TestPool) {
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    struct Config {}
    impl TaskConfig for Config {
        fn queue_name() -> &'static TaskQueueName {
            &QUEUE_NAME
        }
        fn max_time_since_last_heartbeat() -> chrono::Duration {
            chrono::Duration::seconds(3600)
        }
        fn retry_decision(failed: &FailedAttempt<'_>) -> RetryDecision {
            RetryDecision::retry(chrono::Duration::zero())
                .with_resource_demand(failed.resource_demand.map(|demand| demand + 1))
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Empty {}
    impl TaskData for Empty {}
    impl TaskExecutionDetails for Empty {}
    static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "test-retry-demand".into());
    type Specialized = SpecializedTask<Config, Empty, Empty>;

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let task_id =
        queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, Some(7), 1).await;
    let state = test_state(&pool);
    let in_range = TaskResourceDemandRange::builder().at_most(7).build();

    let task = Specialized::pick_new_task_with_resource_demand::<Backend>(state.clone(), in_range)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_metadata.resource_demand(), Some(7));
    task.record_failure::<Backend>(state.clone(), "boom").await;
    assert_eq!(
        demands(&pool, task_id).await,
        (vec![Some(8)], vec![(1, Some(7))])
    );
    // The retry is out of the range now.
    assert!(
        Specialized::pick_new_task_with_resource_demand::<Backend>(state.clone(), in_range)
            .await
            .unwrap()
            .is_none()
    );

    // Polling asks for the range before each pick.
    let mut ranges = vec![
        TaskResourceDemandRange::builder().at_most(8).build(),
        in_range,
    ];
    let task = Specialized::poll_for_new_task_with_resource_demand::<Backend>(
        state,
        || ranges.pop().unwrap(),
        &std::time::Duration::from_millis(1),
        lakekeeper::CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(
        (task.attempt(), task.task_metadata.resource_demand()),
        (2, Some(8))
    );
    assert_eq!(ranges, vec![]);
}

/// A failure recorded with a decision follows it, whatever the queue's
/// [`TaskConfig::retry_decision`] says; [`TaskConfig::max_retries`] still caps retries.
#[sqlx::test]
async fn test_a_failure_recorded_with_a_decision_overrides_the_queues_retry_decision(
    pool: TestPool,
) {
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    struct Config {}
    impl TaskConfig for Config {
        fn queue_name() -> &'static TaskQueueName {
            &QUEUE_NAME
        }
        fn max_time_since_last_heartbeat() -> chrono::Duration {
            chrono::Duration::seconds(3600)
        }
        fn max_retries() -> i32 {
            2
        }
        // The queue retries at once and keeps the demand.
        fn retry_decision(_: &FailedAttempt<'_>) -> RetryDecision {
            RetryDecision::retry(chrono::Duration::zero())
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Empty {}
    impl TaskData for Empty {}
    impl TaskExecutionDetails for Empty {}
    static QUEUE_NAME: LazyLock<TaskQueueName> =
        LazyLock::new(|| "test-failure-with-decision".into());
    type Specialized = SpecializedTask<Config, Empty, Empty>;

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let given_up =
        queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, Some(7), 2).await;
    let retried =
        queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, Some(7), 1).await;
    let state = test_state(&pool);
    let pick = || async {
        Specialized::pick_new_task::<Backend>(state.clone())
            .await
            .unwrap()
    };

    // Giving up ends the task as failed with the reason.
    let task = pick().await.unwrap();
    assert_eq!(
        task.id(),
        TaskAttemptId {
            task_id: given_up,
            attempt: 1
        }
    );
    task.record_failure_with_decision::<Backend>(
        state.clone(),
        "boom",
        RetryDecision::give_up("stopped at its time limit"),
    )
    .await;
    assert_eq!(
        attempt_log(&pool, given_up).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("boom\nNot retried: stopped at its time limit".to_string())
        )]
    );
    assert_eq!(demands(&pool, given_up).await, (vec![], vec![(1, Some(7))]));

    // A retry is scheduled with the given backoff and resource demand.
    let task = pick().await.unwrap();
    assert_eq!(
        task.id(),
        TaskAttemptId {
            task_id: retried,
            attempt: 1
        }
    );
    task.record_failure_with_decision::<Backend>(
        state.clone(),
        "boom",
        RetryDecision::retry(chrono::Duration::minutes(10)).with_resource_demand(9),
    )
    .await;
    assert_eq!(
        attempt_log(&pool, retried).await,
        vec![(1, TaskOutcome::Failed, Some("boom".to_string()))]
    );
    let (status, attempt) = task_status_and_attempt(&pool, retried).await;
    assert_eq!((status, attempt), (TaskIntermediateStatus::Scheduled, 1));
    assert_eq!(
        demands(&pool, retried).await,
        (vec![Some(9)], vec![(1, Some(7))])
    );
    assert_eq!(
        retry_delay(&pool, retried, 1).await,
        chrono::Duration::seconds(600)
    );
    assert!(pick().await.is_none());

    // After `max_retries` attempts a retry is ignored and the task fails.
    make_due_now(&pool, retried).await;
    let task = pick().await.unwrap();
    assert_eq!(
        task.id(),
        TaskAttemptId {
            task_id: retried,
            attempt: 2
        }
    );
    task.record_failure_with_decision::<Backend>(
        state.clone(),
        "boom",
        RetryDecision::retry(chrono::Duration::zero()),
    )
    .await;
    assert_eq!(
        attempt_log(&pool, retried).await,
        vec![
            (1, TaskOutcome::Failed, Some("boom".to_string())),
            (2, TaskOutcome::Failed, Some("boom".to_string()))
        ]
    );
    assert_eq!(
        demands(&pool, retried).await,
        (vec![], vec![(1, Some(7)), (2, Some(9))])
    );
}

#[sqlx::test]
async fn test_a_negative_resource_demand_counts_as_zero(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let task_id = queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(-1), 1).await;
    assert_eq!(demands(&pool, task_id).await, (vec![Some(0)], vec![]));

    // The database refuses a negative one.
    assert_negative_demand_refused(&pool, task_id).await;
}

#[sqlx::test]
async fn test_a_retry_backoff_is_kept_between_zero_and_100_years(pool: TestPool) {
    migrate(&pool).await;
    let mut conn = Conn::new(&pool);
    let (tq_name, task) = queue_and_pick_timing_out_task(&pool, TEST_RETRY_POLICY).await;

    // A negative backoff keeps the task's place in the queue.
    let before = scheduled_for(&pool, task.task_id()).await;
    record_failure(
        &task,
        5,
        &RetryDecision::retry(chrono::Duration::days(-1)),
        "negative",
        &mut conn,
    )
    .await
    .unwrap();
    let after = scheduled_for(&pool, task.task_id()).await;
    assert_eq!(after, before);

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    record_failure(
        &task,
        5,
        &RetryDecision::retry(chrono::Duration::MAX),
        "huge",
        &mut conn,
    )
    .await
    .unwrap();
    assert_eq!(
        retry_delay(&pool, task.task_id(), 2).await,
        chrono::Duration::days(36_500)
    );
}

#[sqlx::test]
async fn test_multiple_tasks(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    let entity_id2 = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let id2 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity_id2,
            entity_name: vec![format!("entity-{}", entity_id2.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task2 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .is_none(),
        "There are no tasks left, something is wrong."
    );

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);

    assert_eq!(task2.task_id(), id2);
    assert!(matches!(task2.status, TaskIntermediateStatus::Running));
    assert_eq!(task2.attempt(), 1);
    assert!(task2.picked_up_at.is_some());
    assert!(task2.task_metadata.parent_task_id.is_none());
    assert_eq!(&task2.queue_name, &tq_name);

    record_success(&task, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();
    record_success(&task2, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();
}

#[sqlx::test]
async fn test_queue_batch(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let task_1_entity_name = vec![String::from("entity-1")];
    let task_2_entity_name = vec![String::from("entity-2")];
    let ids = queue_task_batch(
        &mut conn,
        &tq_name,
        vec![
            TaskInput {
                task_metadata: ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id: None,
                    scheduled_for: None,
                    entity: TaskEntity::EntityInWarehouse {
                        entity_id: WarehouseTaskEntityId::Table {
                            table_id: Uuid::now_v7().into(),
                        },
                        entity_name: task_1_entity_name.clone(),
                        warehouse_id,
                    },
                },

                payload: serde_json::Value::default(),
            },
            TaskInput {
                task_metadata: ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id,
                    parent_task_id: None,
                    scheduled_for: None,
                    entity: TaskEntity::EntityInWarehouse {
                        entity_id: WarehouseTaskEntityId::Table {
                            table_id: Uuid::now_v7().into(),
                        },
                        entity_name: task_2_entity_name.clone(),
                        warehouse_id,
                    },
                },
                payload: serde_json::Value::default(),
            },
        ],
    )
    .await
    .unwrap();
    let id = ids[0].task_id;
    let id2 = ids[1].task_id;

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    let task2 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .is_none(),
        "There are no tasks left, something is wrong."
    );

    assert_eq!(task.task_id(), id);
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert_eq!(task.task_metadata.entity_name(), Some(&task_1_entity_name));

    assert_eq!(task2.task_id(), id2);
    assert!(matches!(task2.status, TaskIntermediateStatus::Running));
    assert_eq!(task2.attempt(), 1);
    assert!(task2.picked_up_at.is_some());
    assert!(task2.task_metadata.parent_task_id.is_none());
    assert_eq!(&task2.queue_name, &tq_name);
    assert_eq!(task2.task_metadata.entity_name(), Some(&task_2_entity_name));

    record_success(&task, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();
    record_success(&task2, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();
}

#[sqlx::test]
async fn test_set_get_task_config(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();

    assert!(
        get_task_queue_config(
            &mut conn,
            &TaskQueueConfigFilter::WarehouseId { warehouse_id },
            &tq_name
        )
        .await
        .unwrap()
        .is_none()
    );

    let config = SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(serde_json::json!({"max_attempts": 5})),
        max_seconds_since_last_heartbeat: Some(3600),
    };

    set_task_queue_config(
        &mut conn,
        &tq_name,
        project_id.clone(),
        Some(warehouse_id),
        &config,
    )
    .await
    .unwrap();

    let response = get_task_queue_config(
        &mut conn,
        &TaskQueueConfigFilter::WarehouseId { warehouse_id },
        &tq_name,
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(&response.queue_config.queue_name, &tq_name);
    assert_eq!(
        response.queue_config.config,
        serde_json::json!({"max_attempts": 5})
    );
    assert_eq!(response.max_seconds_since_last_heartbeat, Some(3600));
}

#[sqlx::test]
async fn test_get_task_queue_config_with_project_filter(pool: TestPool) {
    let mut conn = Conn::new(&pool);

    let (warehouse_id, project_id) = setup_warehouse(pool).await;

    // Add warehouse-level task config
    let warehouse_task_queue_name = generate_tq_name();
    let warehouse_queue_config = serde_json::json!({"answer": 42});
    let warehouse_config = SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(warehouse_queue_config),
        max_seconds_since_last_heartbeat: None,
    };
    set_task_queue_config(
        &mut conn,
        &warehouse_task_queue_name,
        project_id.clone(),
        Some(warehouse_id),
        &warehouse_config,
    )
    .await
    .unwrap();

    // Add project-level task config
    let project_task_queue_name = generate_tq_name();
    let project_queue_config = serde_json::json!({"message": "Hello, World!"});
    let project_config = SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(project_queue_config.clone()),
        max_seconds_since_last_heartbeat: None,
    };
    set_task_queue_config(
        &mut conn,
        &project_task_queue_name,
        project_id.clone(),
        None,
        &project_config,
    )
    .await
    .unwrap();

    // Retrieve and verify projet-level task queue config
    let response = get_task_queue_config(
        &mut conn,
        &TaskQueueConfigFilter::ProjectId { project_id },
        &project_task_queue_name,
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(response.queue_config.config, project_queue_config);
}

#[sqlx::test]
async fn test_get_task_queue_config_with_project_filter_and_all_have_same_queue_name(
    pool: TestPool,
) {
    let mut conn = Conn::new(&pool);

    let (warehouse_id, project_id) = setup_warehouse(pool).await;

    let task_queue_name = generate_tq_name();

    // Add warehouse-level task config
    let warehouse_queue_config = serde_json::json!({"answer": 42});
    let warehouse_config = SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(warehouse_queue_config),
        max_seconds_since_last_heartbeat: None,
    };
    set_task_queue_config(
        &mut conn,
        &task_queue_name,
        project_id.clone(),
        Some(warehouse_id),
        &warehouse_config,
    )
    .await
    .unwrap();

    // Add project-level task config
    let project_queue_config = serde_json::json!({"message": "Hello, World!"});
    let project_config = SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(project_queue_config.clone()),
        max_seconds_since_last_heartbeat: None,
    };
    set_task_queue_config(
        &mut conn,
        &task_queue_name,
        project_id.clone(),
        None,
        &project_config,
    )
    .await
    .unwrap();

    // Retrieve and verify projet-level task queue config
    let response = get_task_queue_config(
        &mut conn,
        &TaskQueueConfigFilter::ProjectId { project_id },
        &task_queue_name,
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(response.queue_config.config, project_queue_config);
}

#[sqlx::test]
async fn test_set_task_config_yields_a_task_with_config(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();

    let config = SetTaskQueueConfigRequest {
        queue_config: QueueConfig::from_json(serde_json::json!({"max_attempts": 5})),
        max_seconds_since_last_heartbeat: Some(3600),
    };

    set_task_queue_config(
        &mut conn,
        &tq_name,
        project_id.clone(),
        Some(warehouse_id),
        &config,
    )
    .await
    .unwrap();
    let payload = serde_json::json!("our-task");
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let _task = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(payload.clone()),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.queue_name, tq_name);
    assert_eq!(task.config, Some(serde_json::json!({"max_attempts": 5})));
    assert_eq!(task.data, payload);

    let other_tq_name = generate_tq_name();
    let other_payload = serde_json::json!("other-task");
    let other_entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let _task = queue_task(
        &mut conn,
        &other_tq_name,
        None,
        project_id,
        None,
        Some(other_payload.clone()),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: other_entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let task = pick_task(
        &pool,
        &other_tq_name,
        &[],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(task.queue_name, other_tq_name);
    assert_eq!(task.config, None);
    assert_eq!(task.data, other_payload);
}

#[sqlx::test]
async fn test_record_success_attempt(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "data"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);

    // Record success for non-existant attempt
    let mut id = picked_task.id();
    id.attempt += 1;
    record_success(id, &mut conn, Some("First success"))
        .await
        .unwrap_err();

    // Record success first time
    record_success(&picked_task, &mut conn, Some("First success"))
        .await
        .unwrap();

    // Verify task is no longer in active tasks table
    let active_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(active_task.is_none());

    // Record success second time - should fail
    record_success(&picked_task, &mut conn, Some("Second success"))
        .await
        .unwrap_err();

    // Verify task is in task_log using get_task_details
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist in task_log");

    // Should be marked as successful
    assert!(matches!(task_details.task.status, TaskStatus::Success));
    // Should have no historical attempts since it succeeded on first try
    assert!(task_details.attempts.is_empty());
    assert_eq!(task_details.task.attempt(), 1);
}

#[sqlx::test]
async fn test_record_success_conflict_on_duplicate(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);

    // Record success for the first time
    record_success(&picked_task, &mut Conn::new(&pool), Some("first success"))
        .await
        .unwrap();

    // Try to record success again for the same attempt - should return 409 Conflict
    let result = record_success(&picked_task, &mut Conn::new(&pool), Some("second success")).await;

    assert!(result.is_err());
    let error = result.unwrap_err();
    assert_eq!(error.error.code, 409);
    assert_eq!(error.error.r#type, "TaskAttemptAlreadyCompleted");
    assert!(
        error
            .error
            .message
            .contains("has already been recorded as completed")
    );
}

#[sqlx::test]
async fn test_record_success_not_found_error(pool: TestPool) {
    migrate(&pool).await;
    let task_attempt_id = TaskAttemptId {
        task_id: TaskId::from(Uuid::now_v7()),
        attempt: 1,
    };

    // Try to record success for non-existent task - should return 404 Not Found
    let result = record_success(
        &task_attempt_id,
        &mut Conn::new(&pool),
        Some("success message"),
    )
    .await;

    assert!(result.is_err());
    let error = result.unwrap_err();
    assert_eq!(error.error.code, 404);
    assert_eq!(error.error.r#type, "TaskNotFound");
    assert!(error.error.message.contains("not found in active tasks"));
}

#[sqlx::test]
async fn test_record_success_normal_case(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);

    // Record success should work fine
    let result = record_success(&picked_task, &mut Conn::new(&pool), Some("success message")).await;
    assert!(result.is_ok());

    // Task should no longer be available for picking
    let no_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(no_task.is_none());
}

#[sqlx::test]
async fn test_record_failure_attempts(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "failure_data"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);

    // Record failure for non-existant attempt
    let mut id = picked_task.id();
    id.attempt += 1;
    record_failure_without_backoff(id, 2, "First failure", &mut conn)
        .await
        .unwrap_err();

    // Record failure with max_retries=1 (should fail permanently)
    record_failure_without_backoff(&picked_task, 1, "First failure", &mut conn)
        .await
        .unwrap();

    // Verify task is no longer in active tasks table
    let active_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(active_task.is_none());

    // Record failure second time
    record_failure_without_backoff(&picked_task, 1, "Second failure", &mut conn)
        .await
        .unwrap_err();

    // Verify task is in task_log using get_task_details
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist in task_log");

    assert_eq!(task_details.attempts.len(), 0); // No retries, so no historical attempts

    // Should be marked as failed
    assert!(matches!(task_details.task.status, TaskStatus::Failed));
    // Should have no historical attempts since it failed permanently on first try
    assert!(task_details.attempts.is_empty());
    assert_eq!(task_details.task.attempt(), 1);
}

#[sqlx::test]
async fn test_record_failure_conflict_on_duplicate(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "conflict_test"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);

    // Record failure first time (should succeed)
    record_failure_without_backoff(&picked_task, 2, "First failure", &mut conn)
        .await
        .unwrap();
    // Get original task details, assert last_heartbeat is reset
    let original_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist in task_log");
    assert_eq!(original_details.task.last_heartbeat_at, None);

    // Task should be rescheduled for retry since max_retries=2 > attempt=1
    let rescheduled_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rescheduled_task.task_id(), task_id);
    assert_eq!(rescheduled_task.attempt(), 2);

    // Try to record failure again with the original attempt ID
    // This should return a 409 Conflict since the log entry already exists
    let error = record_failure_without_backoff(&picked_task, 2, "Duplicate failure", &mut conn)
        .await
        .unwrap_err();

    // Verify it's a conflict error, not a not found error
    let iceberg_error = error.error;
    assert_eq!(iceberg_error.r#type, "TaskAttemptAlreadyFailed");
    assert!(
        iceberg_error
            .message
            .contains("has already been recorded as failed")
    );

    // Verify the task is still active and can be processed
    let still_active = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(still_active.is_none()); // Already picked up above

    // Test with max_retries_exceeded scenario
    record_failure_without_backoff(&rescheduled_task, 2, "Second failure", &mut conn)
        .await
        .unwrap();

    // Task should now be permanently failed
    let no_more_tasks = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(no_more_tasks.is_none());

    // Try to record failure on the permanently failed task (second attempt)
    // This should also return a 409 Conflict
    let error2 =
        record_failure_without_backoff(&rescheduled_task, 2, "Another duplicate", &mut conn)
            .await
            .unwrap_err();

    let iceberg_error2 = error2.error;
    assert_eq!(iceberg_error2.r#type, "TaskAttemptAlreadyFailed");
    assert!(
        iceberg_error2
            .message
            .contains("has already been recorded as failed")
    );
}

#[sqlx::test]
async fn test_record_failure_not_found_error(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (_warehouse_id, _project_id) = setup_warehouse(pool.clone()).await;
    let non_existent_task_id = TaskAttemptId {
        task_id: TaskId::from(Uuid::now_v7()),
        attempt: 1,
    };

    // Try to record failure for a non-existent task
    let error =
        record_failure_without_backoff(&non_existent_task_id, 2, "Should not work", &mut conn)
            .await
            .unwrap_err();

    // Verify it's a not found error, not a conflict error
    let iceberg_error = error.error;
    assert_eq!(iceberg_error.r#type, "TaskNotFound");
    assert_eq!(iceberg_error.code, 404);
    assert!(iceberg_error.message.contains("not found in active tasks"));
}

#[sqlx::test]
async fn test_cancel_scheduled_tasks_idempotent(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue a task but don't pick it up (leave it scheduled)
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "cancel_data"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    // Cancel the task first time
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        false,
    )
    .await
    .unwrap();

    // Verify task is no longer in active tasks table
    let active_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(active_task.is_none());

    // Cancel the task second time - should be idempotent (no error)
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        false,
    )
    .await
    .unwrap();

    // Cancel the task third time - should still be idempotent
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        false,
    )
    .await
    .unwrap();

    // Verify task is in task_log using get_task_details
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist in task_log");

    // Should be marked as cancelled
    assert!(matches!(task_details.task.status, TaskStatus::Cancelled));
    // Should have no historical attempts since it was cancelled while scheduled
    assert!(task_details.attempts.is_empty());
    assert_eq!(task_details.task.attempt(), 0);
}

#[sqlx::test]
async fn test_cancel_running_tasks_idempotent_with_force_delete(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task (make it running)
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "running_cancel_data"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);
    assert!(matches!(
        picked_task.status,
        TaskIntermediateStatus::Running
    ));

    // Cancel the running task with force_delete=true first time
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        true, // force_delete_running_tasks
    )
    .await
    .unwrap();

    // Verify task is no longer in active tasks table
    let active_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(active_task.is_none());

    // Cancel the task second time - should be idempotent (no error)
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        true,
    )
    .await
    .unwrap();

    // Cancel the task third time - should still be idempotent
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        true,
    )
    .await
    .unwrap();

    // Verify task is in task_log using get_task_details
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist in task_log");

    // Should be marked as cancelled
    assert!(matches!(task_details.task.status, TaskStatus::Cancelled));
    // Should have no historical attempts since it was cancelled while running
    assert!(task_details.attempts.is_empty());
    assert_eq!(task_details.task.attempt(), 1);
}

#[sqlx::test]
async fn test_mixed_operations(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Queue and pick up a task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "mixed_operations"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);

    // Record success first
    record_success(&picked_task, &mut conn, Some("Task completed"))
        .await
        .unwrap();

    // Now try to record failure - success was already recorded, so this should error
    record_failure_without_backoff(
        &picked_task,
        5,
        "Attempting to fail completed task",
        &mut conn,
    )
    .await
    .unwrap_err();

    // Try to cancel the already completed task - should be idempotent
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        true,
    )
    .await
    .unwrap();

    // Try to cancel the already completed task - should be idempotent
    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::TaskIds(vec![task_id]),
        Some(&tq_name),
        &[],
        true,
    )
    .await
    .unwrap();

    // Verify task is still marked as successful using get_task_details
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist in task_log");

    // Should remain marked as successful despite later operations
    assert!(matches!(task_details.task.status, TaskStatus::Success));
    // Should have no historical attempts since it succeeded on first try
    assert!(task_details.attempts.is_empty());
    assert_eq!(task_details.task.attempt(), 1);
}

#[sqlx::test]
async fn test_run_tasks_at_with_and_without_scheduled_for(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();

    // Test 1: run_tasks_at with None (should run immediately)
    let entity_id1 = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let future_time = Utc::now() + chrono::Duration::hours(2);

    let task_id1 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        Some(future_time), // Schedule for 2 hours in the future
        Some(serde_json::json!({"test": "run_now"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity_id1,
            entity_name: vec![format!("entity-{}", entity_id1.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    // Verify task is scheduled for future (not pickable now)
    let task_before = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();
    assert!(task_before.is_none(), "Task should not be pickable yet");

    // Use run_tasks_at with None to run immediately
    reschedule_tasks_for(&mut conn, &[task_id1], None)
        .await
        .unwrap();

    // Now the task should be pickable immediately
    let task_after = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task_after.task_id(), task_id1);

    // Test 2: run_tasks_at with specific time
    let entity_id2 = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let specific_time = Utc::now() + chrono::Duration::minutes(30);

    let task_id2 = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        Some(future_time), // Schedule for 2 hours in the future
        Some(serde_json::json!({"test": "run_at_specific_time"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: entity_id2,
            entity_name: vec![format!("entity-{}", entity_id2.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    // Use run_tasks_at with specific time
    reschedule_tasks_for(&mut conn, &[task_id2], Some(specific_time))
        .await
        .unwrap();

    // Verify the task's scheduled_for was updated to the specific time
    let details2 = get_task_details(
        task_id2,
        TaskDetailsScope::Warehouse {
            project_id: project_id.clone(),
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task 2 should exist");

    // The scheduled_for should be close to our specific_time (within a few seconds tolerance)
    let time_diff = (details2.task.scheduled_for() - specific_time)
        .num_seconds()
        .abs();
    assert!(
        time_diff <= 5,
        "Task should be scheduled for the specified time (within 5 second tolerance)"
    );

    // Test 3: Verify using get_task_details shows the updated scheduling
    let details1 = get_task_details(
        task_id1,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task 1 should exist");

    assert!(matches!(
        details1.task.status,
        TaskStatus::Running // Task was picked up
    ));
    assert!(matches!(details2.task.status, TaskStatus::Scheduled));

    // Task 2 should be scheduled for the specific time we set
    let task2_scheduled_diff = (details2.task.scheduled_for() - specific_time)
        .num_seconds()
        .abs();
    assert!(
        task2_scheduled_diff <= 10,
        "Task 2 should be scheduled for the specific time"
    );

    // Test 4: Test with tasks that don't exist (should not error)
    let non_existent_task_id = TaskId::from(Uuid::now_v7());
    reschedule_tasks_for(&mut conn, &[non_existent_task_id], None)
        .await
        .unwrap();
}

#[sqlx::test]
async fn test_reschedule_running_task_creates_failed_attempt(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };

    // Step 1: Queue a new task
    let task_id = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        Some(serde_json::json!({"test": "reschedule_running_task"})),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    // Step 2: Pick that task (makes it running)
    let picked_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked_task.task_id(), task_id);
    assert_eq!(picked_task.status, TaskIntermediateStatus::Running);
    assert_eq!(picked_task.attempt(), 1);

    let original_attempt_id = picked_task.id();

    // Step 3: Reschedule the running task
    let future_time = Utc::now() + chrono::Duration::minutes(30);
    reschedule_tasks_for(&mut conn, &[task_id], Some(future_time))
        .await
        .unwrap();

    // Step 4: Verify task details - should not be running anymore and should have a failed attempt
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id: project_id.clone(),
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist");

    // Task should still be running, as rescheduling does not affect running tasks
    assert_eq!(task_details.task.status, TaskStatus::Running);

    // Stop task.
    request_tasks_stop(&mut conn, &[task_id]).await.unwrap();
    let future_time = Utc::now() + chrono::Duration::minutes(30);
    reschedule_tasks_for(&mut conn, &[task_id], Some(future_time))
        .await
        .unwrap();

    // Step 4: Verify task details - should not be running anymore and should have a failed attempt
    let task_details = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap()
    .expect("Task should exist");

    assert_eq!(task_details.task.status, TaskStatus::Scheduled);

    // Task should be rescheduled for the future time
    let time_diff = (task_details.task.scheduled_for() - future_time)
        .num_seconds()
        .abs();
    assert!(
        time_diff <= 5,
        "Task should be scheduled for the specified time (within 5 second tolerance)"
    );

    // Should have exactly one failed attempt (the original running attempt)
    assert_eq!(
        task_details.attempts.len(),
        1,
        "Should have one failed attempt"
    );
    let failed_attempt = &task_details.attempts[0];
    assert_eq!(failed_attempt.attempt, 1);
    assert_eq!(failed_attempt.status, ApiTaskStatus::Failed);
    assert_eq!(
        failed_attempt.message.as_deref(),
        Some("Task did not stop in time before being rescheduled.")
    );

    // The current task should be on attempt 2 (since the previous attempt was failed)
    assert_eq!(
        task_details.task.attempt(),
        1,
        "Task should still be on attempt 1 since it was rescheduled, not retried"
    );

    // Step 5: check_and_heartbeat on the original attempt should yield Stop
    let heartbeat_result = check_and_heartbeat_task(
        &mut conn,
        original_attempt_id,
        0.5,
        Some(serde_json::json!({"progress": "halfway"})),
    )
    .await
    .unwrap();

    assert_eq!(
        heartbeat_result,
        TaskCheckState::Stop,
        "Original attempt should be Stop since it was rescheduled"
    );

    // Step 6: Verify that the rescheduled task can be picked up again
    let rescheduled_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap();

    // Should not be pickable yet since it's scheduled for the future
    assert!(
        rescheduled_task.is_none(),
        "Task should not be pickable yet since it's scheduled for the future"
    );

    // Step 7: Reschedule to run now and verify it can be picked up
    reschedule_tasks_for(&mut conn, &[task_id], None)
        .await
        .unwrap();

    let now_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(now_task.task_id(), task_id);
    assert_eq!(now_task.status, TaskIntermediateStatus::Running);
    assert_eq!(now_task.attempt(), 2); // Attempt 2 now as the task used to be running
}

/// A stopped attempt that records its success after "run now" keeps the rescheduled task.
#[sqlx::test]
async fn test_record_success_in_transaction_keeps_rescheduled_task(pool: TestPool) {
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    struct Config {}
    impl TaskConfig for Config {
        fn queue_name() -> &'static TaskQueueName {
            &QUEUE_NAME
        }
        fn max_time_since_last_heartbeat() -> chrono::Duration {
            chrono::Duration::seconds(3600)
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Empty {}
    impl TaskData for Empty {}
    impl TaskExecutionDetails for Empty {}
    static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "test-closed-attempt".into());

    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let entity = TaskEntity::EntityInWarehouse {
        warehouse_id,
        entity_id,
        entity_name: vec!["table".to_string()],
    };
    let task_id = queue_task(&mut conn, &QUEUE_NAME, None, project_id, None, None, entity)
        .await
        .unwrap()
        .unwrap();
    let state = test_state(&pool);
    let picked = SpecializedTask::<Config, Empty, Empty>::pick_new_task::<Backend>(state.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        picked.id(),
        TaskAttemptId {
            task_id,
            attempt: 1
        }
    );

    request_tasks_stop(&mut conn, &[task_id]).await.unwrap();
    reschedule_tasks_for(&mut conn, &[task_id], None)
        .await
        .unwrap();
    let expected_rows = (
        vec![("scheduled".to_string(), 1)],
        vec![(
            1,
            "failed".to_string(),
            Some("Task did not stop in time before being rescheduled.".to_string()),
        )],
    );
    assert_eq!(task_and_log_rows(&pool, task_id).await, expected_rows);

    let mut transaction = <Backend as CatalogStore>::Transaction::begin_write(state)
        .await
        .unwrap();
    picked
        .record_success_in_transaction::<Backend>(transaction.transaction(), None)
        .await;
    transaction.commit().await.unwrap();

    assert_eq!(task_and_log_rows(&pool, task_id).await, expected_rows);
}

async fn setup_project(state: CatalogState) -> lakekeeper::api::Result<ArcProjectId> {
    let project_id = Arc::new(ProjectId::new_random());
    let mut transaction = <Backend as CatalogStore>::Transaction::begin_write(state).await?;
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        transaction.transaction(),
    )
    .await?;
    transaction.commit().await?;
    Ok(project_id)
}

/// Test: Project-level tasks across different projects get picked correctly
#[sqlx::test]
async fn test_pick_task_finds_correct_config_for_project_level_tasks_on_different_projects(
    pool: TestPool,
) {
    migrate(&pool).await;
    let mut conn = Conn::new(&pool);
    let state = test_state(&pool);

    // 1. Set up two projects
    let project_id_1 = setup_project(state.clone()).await.unwrap();
    let project_id_2 = setup_project(state.clone()).await.unwrap();

    // 2. Store expected data per task_id in HashMap (pick order can be random)
    let mut config_expected = HashMap::with_capacity(2);
    config_expected.insert(
        project_id_1.clone(),
        serde_json::json!({"test": "Task in Project 1"}),
    );
    config_expected.insert(
        project_id_2.clone(),
        serde_json::json!({"test": "Task in Project 2"}),
    );

    // 3. Queue one project-level task per project (warehouse_id = None)
    let tq_name = generate_tq_name();

    set_task_config_helper(
        &mut conn,
        &tq_name,
        config_expected.get(&project_id_1).cloned().unwrap(),
        project_id_1.clone(),
        None,
    )
    .await
    .unwrap();
    set_task_config_helper(
        &mut conn,
        &tq_name,
        config_expected.get(&project_id_2).cloned().unwrap(),
        project_id_2.clone(),
        None,
    )
    .await
    .unwrap();

    let _ = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id_1.clone(),
        None,
        None,
        TaskEntity::Project,
    )
    .await
    .unwrap()
    .unwrap();
    let _ = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id_2.clone(),
        None,
        None,
        TaskEntity::Project,
    )
    .await
    .unwrap()
    .unwrap();

    // 4. Pick both tasks and verify:
    //    - data matches the project's data
    let mut picked_project_tasks = Vec::new();

    while let Some(picked_task) =
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
    {
        if picked_task.task_metadata.warehouse_id().is_some() {
            continue;
        }
        picked_project_tasks.push(picked_task.clone());
        let project_id = picked_task.task_metadata.project_id.clone();
        let config = picked_task.config.unwrap();
        assert_eq!(config_expected.get(&project_id).cloned().unwrap(), config);
    }
    assert_eq!(picked_project_tasks.len(), 2);
}

// Test: Project-level and warehouse-level tasks for same project are isolated
#[sqlx::test]
async fn test_pick_task_finds_correct_config_for_project_and_warehouse_level_tasks_in_same_project(
    pool: TestPool,
) {
    migrate(&pool).await;
    let mut conn = Conn::new(&pool);
    let state = test_state(&pool);

    // 1. Set up one project with one warehouse
    let project_id = setup_project(state).await.unwrap();
    let (_, warehouse) = SetupTestCatalog::builder()
        .project_id(Some(project_id.clone()))
        .pool(pool.clone())
        .authorizer(AllowAllAuthorizer::default())
        .build()
        .setup()
        .await;

    // 2. Store expected data
    let project_level_config = serde_json::json!({"level": "project"});
    let warehouse_level_config = serde_json::json!({"level": "warehouse"});

    // 3. Queue one project-level task and one warehouse-level task
    let tq_name = generate_tq_name();

    set_task_config_helper(
        &mut conn,
        &tq_name,
        project_level_config.clone(),
        project_id.clone(),
        None,
    )
    .await
    .unwrap();
    set_task_config_helper(
        &mut conn,
        &tq_name,
        warehouse_level_config.clone(),
        project_id.clone(),
        Some(warehouse.warehouse_id),
    )
    .await
    .unwrap();

    let _ = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id.clone(),
        None,
        None,
        TaskEntity::Project,
    )
    .await
    .unwrap()
    .unwrap();
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: TableId::new_random(),
    };
    let _ = queue_task(
        &mut conn,
        &tq_name,
        None,
        project_id,
        None,
        None,
        TaskEntity::EntityInWarehouse {
            warehouse_id: warehouse.warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    )
    .await
    .unwrap()
    .unwrap();

    // 4. Pick both tasks and verify:
    //    - data matches with the corresponding task
    let mut picked_tasks = Vec::new();

    while let Some(picked_task) =
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
    {
        picked_tasks.push(picked_task.clone());
        if picked_task.task_metadata.warehouse_id().is_none() {
            let config = picked_task.config.unwrap();
            assert_eq!(project_level_config, config);
        } else {
            let config = picked_task.config.unwrap();
            assert_eq!(warehouse_level_config, config);
        }
    }
    assert_eq!(picked_tasks.len(), 2);
}

/// The real poll under a runner: a picked task runs until the worker polls again, and a
/// closed gate lets the poll pick nothing.
#[sqlx::test]
async fn test_poll_counts_picked_tasks_and_stops_at_the_drain_gate(pool: TestPool) {
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    struct Config {}
    impl TaskConfig for Config {
        fn queue_name() -> &'static TaskQueueName {
            &QUEUE_NAME
        }
        fn max_time_since_last_heartbeat() -> chrono::Duration {
            chrono::Duration::seconds(3600)
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Empty {}
    impl TaskData for Empty {}
    impl TaskExecutionDetails for Empty {}
    static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "test-drain-gate".into());
    type Specialized = SpecializedTask<Config, Empty, Empty>;

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let first = queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, None, 3).await;
    let second = queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, None, 2).await;
    let third = queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, None, 1).await;
    let state = test_state(&pool);
    let runner = lakekeeper::service::tasks::TestTaskRunner::default();
    let poll_interval = std::time::Duration::from_millis(10);
    let poll = |token: lakekeeper::CancellationToken| {
        Specialized::poll_for_new_task::<Backend>(state.clone(), &poll_interval, token)
    };

    let worker_runner = runner.clone();
    runner
        .run_as_worker(async move {
            let token = lakekeeper::CancellationToken::new();
            assert_eq!(worker_runner.running_tasks(), 0);
            let task = poll(token.clone()).await.unwrap();
            assert_eq!(task.task_id(), first);
            assert_eq!(worker_runner.running_tasks(), 1);
            // Polling again ends the first task and picks the second.
            let task = poll(token.clone()).await.unwrap();
            assert_eq!(task.task_id(), second);
            assert_eq!(worker_runner.running_tasks(), 1);

            // The running task learns of the drain through its token.
            let drain = lakekeeper::service::tasks::drain_token();
            assert!(!drain.is_cancelled());
            worker_runner.stop_picking();
            assert!(drain.is_cancelled());
            let cancel = token.clone();
            tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(300)).await;
                cancel.cancel();
            });
            assert!(poll(token).await.is_none());
            assert_eq!(worker_runner.running_tasks(), 0);
        })
        .await;

    // The gate left the third task due.
    let task = pick_task(&pool, &QUEUE_NAME, &[], chrono::Duration::seconds(3600))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), third);
}

/// A worker that picks once and never polls again, like a run-once Job: its task runs until
/// the worker ends, and a closed gate lets the pick return nothing.
#[sqlx::test]
async fn test_a_single_pick_in_a_worker_is_counted_and_gated(pool: TestPool) {
    #[derive(Clone, Debug, Serialize, Deserialize)]
    #[cfg_attr(feature = "open-api", derive(utoipa::ToSchema))]
    struct Config {}
    impl TaskConfig for Config {
        fn queue_name() -> &'static TaskQueueName {
            &QUEUE_NAME
        }
        fn max_time_since_last_heartbeat() -> chrono::Duration {
            chrono::Duration::seconds(3600)
        }
    }
    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Empty {}
    impl TaskData for Empty {}
    impl TaskExecutionDetails for Empty {}
    static QUEUE_NAME: LazyLock<TaskQueueName> = LazyLock::new(|| "test-drain-single-pick".into());
    type Specialized = SpecializedTask<Config, Empty, Empty>;

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let first = queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, None, 2).await;
    let second = queue_with_demand(&pool, &QUEUE_NAME, warehouse_id, &project_id, None, 1).await;
    let state = test_state(&pool);
    let runner = lakekeeper::service::tasks::TestTaskRunner::default();

    let worker_runner = runner.clone();
    let worker_state = state.clone();
    runner
        .run_as_worker(async move {
            let task = Specialized::pick_new_task::<Backend>(worker_state)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(task.task_id(), first);
            assert_eq!(worker_runner.running_tasks(), 1);
        })
        .await;
    assert_eq!(runner.running_tasks(), 0);

    runner.stop_picking();
    runner
        .run_as_worker(async move {
            let task = Specialized::pick_new_task::<Backend>(state).await.unwrap();
            assert!(task.is_none());
        })
        .await;
    assert_eq!(runner.running_tasks(), 0);

    // The gate left the second task due.
    let task = pick_task(&pool, &QUEUE_NAME, &[], chrono::Duration::seconds(3600))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), second);
}

async fn demand_in(
    pool: &TestPool,
    queue_name: &TaskQueueName,
    legacy_queue_names: &[&TaskQueueName],
    range: TaskResourceDemandRange,
) -> (i64, i64, i64) {
    let demand = task_queue_demand(
        pool,
        TaskQueueDemandRequest::builder()
            .queue_name(queue_name)
            .legacy_queue_names(legacy_queue_names)
            .default_max_time_since_last_heartbeat(chrono::Duration::minutes(5))
            .resource_demand(range)
            .build(),
    )
    .await
    .unwrap();
    (demand.due, demand.heartbeat_expired, demand.running)
}

#[sqlx::test]
async fn test_task_queue_demand_counts_each_range(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let legacy = generate_tq_name();
    let other = generate_tq_name();
    let queue = |name: &TaskQueueName, demand: Option<i64>, minutes_ago: i64| {
        let pool = pool.clone();
        let name = name.clone();
        let project_id = project_id.clone();
        async move {
            queue_with_demand(&pool, &name, warehouse_id, &project_id, demand, minutes_ago).await
        }
    };

    // Due, at the edges of the ranges (-, 10], (10, 20] and (20, -).
    queue(&q, None, 9).await;
    queue(&q, Some(0), 8).await;
    queue(&q, Some(10), 7).await;
    queue(&q, Some(11), 6).await;
    queue(&q, Some(20), 5).await;
    queue(&q, Some(21), 4).await;
    // Under the queue's earlier name, and in another queue.
    queue(&legacy, None, 3).await;
    queue(&other, Some(5), 3).await;
    // Not due yet.
    queue(&q, Some(5), -10).await;
    // Running with a live heartbeat, asked to stop, and with an expired heartbeat.
    let running = queue(&q, Some(5), 2).await;
    set_picked(&pool, running, "running", Utc::now()).await;
    let stopping = queue(&q, Some(15), 2).await;
    set_picked(
        &pool,
        stopping,
        "should-stop",
        Utc::now() - chrono::Duration::seconds(10),
    )
    .await;
    let expired = queue(&q, Some(10), 2).await;
    set_picked(
        &pool,
        expired,
        "running",
        Utc::now() - chrono::Duration::hours(1),
    )
    .await;
    let live = queue(&q, Some(30), 2).await;
    set_picked(
        &pool,
        live,
        "running",
        Utc::now() - chrono::Duration::seconds(30),
    )
    .await;

    // A second project whose heartbeat timeout is 1 second: the same 30 seconds are expired.
    let second_project = Arc::new(ProjectId::from_db_unchecked(Uuid::now_v7().to_string()));
    insert_project(&pool, second_project.as_str(), "second").await;
    let mut conn = Conn::new(&pool);
    set_task_queue_config(
        &mut conn,
        &q,
        second_project.clone(),
        None,
        &SetTaskQueueConfigRequest {
            queue_config: QueueConfig::from_json(serde_json::json!({})),
            max_seconds_since_last_heartbeat: Some(1),
        },
    )
    .await
    .unwrap();
    let second = queue_task_batch(
        &mut conn,
        &q,
        vec![TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand: Some(25),
                project_id: second_project,
                parent_task_id: None,
                scheduled_for: None,
                entity: TaskEntity::Project,
            },
            payload: serde_json::json!({}),
        }],
    )
    .await
    .unwrap()
    .pop()
    .unwrap()
    .task_id;
    set_picked(
        &pool,
        second,
        "running",
        Utc::now() - chrono::Duration::seconds(30),
    )
    .await;

    let small = TaskResourceDemandRange::builder().at_most(10).build();
    let medium = TaskResourceDemandRange::builder()
        .above(10)
        .at_most(20)
        .build();
    let large = TaskResourceDemandRange::builder().above(20).build();
    let empty = TaskResourceDemandRange::builder()
        .above(5)
        .at_most(5)
        .build();
    for (range, legacy_names, expected) in [
        // (due, heartbeat expired, running)
        (small, vec![&legacy], (4, 1, 1)),
        (small, vec![], (3, 1, 1)),
        (medium, vec![&legacy], (2, 0, 1)),
        (large, vec![&legacy], (1, 1, 1)),
        (TaskResourceDemandRange::default(), vec![&legacy], (7, 2, 3)),
        (empty, vec![&legacy], (0, 0, 0)),
    ] {
        assert_eq!(
            demand_in(&pool, &q, &legacy_names, range).await,
            expected,
            "{range:?} {legacy_names:?}"
        );
    }

    // Each pick fails one of the two attempts counted as expired; with no backoff it is due again.
    for expired_left in [1, 0] {
        let picked = pick_task_with_retry_policy(
            &pool,
            &q,
            &[&legacy],
            chrono::Duration::minutes(5),
            TEST_RETRY_POLICY,
            TaskResourceDemandRange::builder().above(1000).build(),
        )
        .await
        .unwrap();
        assert!(picked.is_none());
        assert_eq!(
            demand_in(&pool, &q, &[&legacy], TaskResourceDemandRange::default()).await,
            (7 + 2 - expired_left, expired_left, 3)
        );
    }
}

#[sqlx::test]
async fn test_task_queue_demand_finds_the_longest_waiting_task(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    let legacy = generate_tq_name();
    let other = generate_tq_name();
    // The count and the sampler's statement agree.
    let oldest_due_in = |range, legacy_queue_names: Vec<TaskQueueName>| {
        let pool = pool.clone();
        let q = q.clone();
        async move {
            let legacy_queue_names: Vec<_> = legacy_queue_names.iter().collect();
            let request = TaskQueueDemandRequest::builder()
                .queue_name(&q)
                .legacy_queue_names(&legacy_queue_names)
                .default_max_time_since_last_heartbeat(chrono::Duration::minutes(5))
                .resource_demand(range)
                .build();
            let counted = task_queue_demand(&pool, request.clone())
                .await
                .unwrap()
                .oldest_due_since;
            let sampled = task_queue_oldest_due(&pool, request).await.unwrap();
            assert_eq!(counted, sampled, "{range:?}");
            counted
        }
    };
    let oldest_due = |range| oldest_due_in(range, vec![]);
    let small = TaskResourceDemandRange::builder().at_most(10).build();
    let large = TaskResourceDemandRange::builder().above(10).build();
    assert_eq!(oldest_due(TaskResourceDemandRange::default()).await, None);

    // Postgres keeps microseconds.
    let now = Utc::now().trunc_subsecs(6);
    let minutes_ago = |m| now - chrono::Duration::minutes(m);
    let queue = |name: &TaskQueueName, demand: Option<i64>, scheduled_for| {
        let pool = pool.clone();
        let name = name.clone();
        let project_id = project_id.clone();
        async move {
            queue_scheduled_for(
                &pool,
                &name,
                warehouse_id,
                &project_id,
                demand,
                scheduled_for,
            )
            .await
        }
    };
    // Older, but running; in another queue; not due yet.
    let running = queue(&q, Some(5), minutes_ago(60)).await;
    set_picked(&pool, running, "running", now).await;
    queue(&other, Some(5), minutes_ago(30)).await;
    queue(&q, Some(5), minutes_ago(-10)).await;
    assert_eq!(oldest_due(TaskResourceDemandRange::default()).await, None);

    queue(&q, None, minutes_ago(3)).await;
    queue(&q, Some(5), minutes_ago(7)).await;
    queue(&q, Some(15), minutes_ago(9)).await;
    assert_eq!(
        oldest_due(TaskResourceDemandRange::default()).await,
        Some(minutes_ago(9))
    );
    assert_eq!(oldest_due(small).await, Some(minutes_ago(7)));
    assert_eq!(oldest_due(large).await, Some(minutes_ago(9)));

    // Its worker stopped 20 minutes ago. With the default timeout of 5 minutes, the next pick
    // could fail it since 15 minutes ago.
    let stalled = queue(&q, Some(5), minutes_ago(90)).await;
    set_picked(&pool, stalled, "running", minutes_ago(20)).await;
    assert_eq!(
        oldest_due(TaskResourceDemandRange::default()).await,
        Some(minutes_ago(15))
    );
    assert_eq!(oldest_due(small).await, Some(minutes_ago(15)));
    assert_eq!(oldest_due(large).await, Some(minutes_ago(9)));

    // The queue's configured timeout applies: since 8 minutes ago with 12 minutes, and not
    // expired with 30 minutes.
    for (timeout_minutes, expected_small) in [(12, minutes_ago(8)), (30, minutes_ago(7))] {
        let mut conn = Conn::new(&pool);
        set_task_queue_config(
            &mut conn,
            &q,
            project_id.clone(),
            Some(warehouse_id),
            &SetTaskQueueConfigRequest {
                queue_config: QueueConfig::from_json(serde_json::json!({})),
                max_seconds_since_last_heartbeat: Some(timeout_minutes * 60),
            },
        )
        .await
        .unwrap();
        assert_eq!(
            oldest_due(TaskResourceDemandRange::default()).await,
            Some(minutes_ago(9))
        );
        assert_eq!(
            oldest_due(small).await,
            Some(expected_small),
            "{timeout_minutes}"
        );
    }

    // Under the queue's earlier name.
    queue(&legacy, Some(5), minutes_ago(40)).await;
    assert_eq!(oldest_due(small).await, Some(minutes_ago(7)));
    assert_eq!(
        oldest_due_in(small, vec![legacy.clone()]).await,
        Some(minutes_ago(40))
    );
    let empty = TaskResourceDemandRange::builder()
        .above(5)
        .at_most(5)
        .build();
    assert_eq!(oldest_due_in(empty, vec![legacy.clone()]).await, None);
}

async fn set_task_config_helper(
    conn: &mut Conn,
    queue_name: &TaskQueueName,
    config: Value,
    project_id: ArcProjectId,
    warehouse_id: Option<WarehouseId>,
) -> lakekeeper::api::Result<()> {
    set_task_queue_config(
        conn,
        queue_name,
        project_id,
        warehouse_id,
        &SetTaskQueueConfigRequest {
            queue_config: QueueConfig::from_json(config),
            max_seconds_since_last_heartbeat: None,
        },
    )
    .await
}

fn table_task_metadata(
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    entity_id: WarehouseTaskEntityId,
) -> ScheduleTaskMetadata {
    ScheduleTaskMetadata {
        resource_demand: None,
        project_id,
        parent_task_id: None,
        scheduled_for: None,
        entity: TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id,
            entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
        },
    }
}

/// Queueing the same entity again while its task is active inserts nothing; once the task is done,
/// the entity can be queued again.
#[sqlx::test]
async fn test_queue_batch_idempotency(pool: TestPool) {
    migrate(&pool).await;
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let table = || WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let (first_entity, second_entity) = (table(), table());
    let tq_name = generate_tq_name();
    let input = |entity| TaskInput {
        task_metadata: table_task_metadata(project_id.clone(), warehouse_id, entity),
        payload: serde_json::Value::default(),
    };
    queue_task_batch(
        &mut conn,
        &tq_name,
        vec![input(first_entity), input(second_entity)],
    )
    .await
    .unwrap();

    let picks = [
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .unwrap(),
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .unwrap(),
    ];
    assert!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .is_none(),
        "there are no tasks left"
    );
    for task in &picks {
        assert!(matches!(task.status, TaskIntermediateStatus::Running));
        assert_eq!(task.attempt(), 1);
        assert!(task.picked_up_at.is_some());
        assert!(task.task_metadata.parent_task_id.is_none());
        assert_eq!(&task.queue_name, &tq_name);
    }

    // The first entity is active, so only the new one is inserted.
    let new_entity = table();
    let inserted = queue_task_batch(
        &mut conn,
        &tq_name,
        vec![input(first_entity), input(new_entity)],
    )
    .await
    .unwrap();
    assert_eq!(inserted.len(), 1);
    let new_id = inserted[0].task_id;

    for task in &picks {
        record_success(task, &mut Conn::new(&pool), Some(""))
            .await
            .unwrap();
    }
    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task.task_id(), new_id);
    assert_eq!(task.task_metadata.entity_id(), Some(new_entity));
    assert!(matches!(task.status, TaskIntermediateStatus::Running));
    assert_eq!(task.attempt(), 1);
    assert!(task.picked_up_at.is_some());
    assert!(task.task_metadata.parent_task_id.is_none());
    assert_eq!(&task.queue_name, &tq_name);
    assert!(
        pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .is_none()
    );
    record_success(&task, &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();
}

/// Two picks race for one timed-out attempt: one fails it, and it is counted once.
#[sqlx::test]
async fn test_timed_out_attempt_is_counted_once_for_its_queue(pool: TestPool) {
    migrate(&pool).await;
    let recorder =
        axum_prometheus::metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _local_recorder = metrics::set_default_local_recorder(&recorder);
    let (tq_name, task) = queue_and_pick_timing_out_task(&pool, TEST_RETRY_POLICY).await;
    expire_heartbeat(&pool, task.task_id()).await;

    let pick = || {
        pick_task_with_retry_policy(
            &pool,
            &tq_name,
            &[],
            chrono::Duration::milliseconds(500),
            TEST_RETRY_POLICY,
            TaskResourceDemandRange::default(),
        )
    };
    let (first, second) = tokio::join!(pick(), pick());
    first.unwrap();
    second.unwrap();

    let counted: Vec<_> = recorder
        .handle()
        .render()
        .lines()
        .filter(|line| line.starts_with("lakekeeper_task_queue_timed_out_attempts_total"))
        .map(str::to_string)
        .collect();
    assert_eq!(
        counted,
        vec![format!(
            r#"lakekeeper_task_queue_timed_out_attempts_total{{queue_name="{tq_name}"}} 1"#
        )]
    );
    assert_eq!(
        attempt_log(&pool, task.task_id()).await,
        vec![(
            1,
            TaskOutcome::Failed,
            Some("Attempt timed out.".to_string())
        )]
    );
}

/// Finishing an attempt successfully logs its progress as complete, for that attempt of that
/// task only: the failed first attempts of both tasks keep their own.
#[sqlx::test]
async fn test_a_success_logs_the_progress_of_its_own_attempt_only(pool: TestPool) {
    migrate(&pool).await;
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let tq_name = generate_tq_name();
    let mut ids = Vec::new();
    for _ in 0..2 {
        let entity_id = WarehouseTaskEntityId::Table {
            table_id: Uuid::now_v7().into(),
        };
        ids.push(
            queue_task(
                &mut conn,
                &tq_name,
                None,
                project_id.clone(),
                None,
                None,
                TaskEntity::EntityInWarehouse {
                    warehouse_id,
                    entity_id,
                    entity_name: vec![format!("entity-{}", entity_id.as_uuid())],
                },
            )
            .await
            .unwrap()
            .unwrap(),
        );
    }

    let mut first_attempts = Vec::new();
    for _ in 0..2 {
        let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.attempt(), 1);
        first_attempts.push(task);
    }
    for task in &first_attempts {
        let state = check_and_heartbeat_task(&mut conn, task, 0.25, None)
            .await
            .unwrap();
        assert_eq!(state, TaskCheckState::Continue);
        record_failure_without_backoff(task, 5, "first attempt", &mut Conn::new(&pool))
            .await
            .unwrap();
    }
    let mut second_attempts = Vec::new();
    for _ in 0..2 {
        second_attempts.push(
            pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert!(second_attempts.iter().all(|task| task.attempt() == 2));
    record_success(&second_attempts[0], &mut Conn::new(&pool), Some(""))
        .await
        .unwrap();

    let [task_id, ..] = lakekeeper_integration_tests::BIND;
    let progress_of = async |id: TaskId| -> Vec<(i32, f32)> {
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT attempt, progress FROM task_log WHERE task_id = {task_id} ORDER BY attempt"
        )))
        .bind(*id)
        .fetch_all(&pool)
        .await
        .unwrap()
    };
    let finished = second_attempts[0].task_id();
    let other = ids
        .iter()
        .copied()
        .find(|id| *id != finished)
        .expect("two tasks");
    assert_eq!(progress_of(finished).await, vec![(1, 0.25), (2, 1.0)]);
    assert_eq!(progress_of(other).await, vec![(1, 0.25)]);
}

/// Cancelling the tasks of a project leaves the tasks of other projects.
#[sqlx::test]
async fn test_cancelling_by_project_leaves_the_tasks_of_other_projects(pool: TestPool) {
    migrate(&pool).await;
    let mut conn = Conn::new(&pool);
    let (_, first_project) = setup_warehouse(pool.clone()).await;
    let second_project = Arc::new(ProjectId::from_db_unchecked(Uuid::now_v7().to_string()));
    insert_project(&pool, second_project.as_str(), "second").await;
    let tq_name = generate_tq_name();
    let mut ids = Vec::new();
    for project_id in [&first_project, &second_project] {
        ids.push(
            queue_task(
                &mut conn,
                &tq_name,
                None,
                project_id.clone(),
                None,
                None,
                TaskEntity::Project,
            )
            .await
            .unwrap()
            .unwrap(),
        );
    }

    cancel_scheduled_tasks(
        &mut conn,
        CancelTasksFilter::ProjectId {
            project_id: (*first_project).clone(),
            include_sub_tasks: false,
        },
        Some(&tq_name),
        &[],
        false,
    )
    .await
    .unwrap();

    assert_eq!(task_count(&pool, ids[0]).await, 0);
    assert_eq!(task_count(&pool, ids[1]).await, 1);
}

/// Requesting a stop leaves other running tasks of the queue alone.
#[sqlx::test]
async fn test_request_stop_only_stops_the_named_tasks(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    queue_with_demand(&pool, &q, warehouse_id, &project_id, None, 1).await;
    queue_with_demand(&pool, &q, warehouse_id, &project_id, None, 1).await;
    let first = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    let second = pick_task(&pool, &q, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    let mut conn = Conn::new(&pool);
    request_tasks_stop(&mut conn, &[first.task_id()])
        .await
        .unwrap();

    let (first_status, _) = task_status_and_attempt(&pool, first.task_id()).await;
    let (second_status, _) = task_status_and_attempt(&pool, second.task_id()).await;
    assert_eq!(first_status, TaskIntermediateStatus::ShouldStop);
    assert_eq!(second_status, TaskIntermediateStatus::Running);
}

/// A task whose demand equals the upper bound is due.
#[sqlx::test]
async fn test_oldest_due_counts_a_task_at_the_demand_bound(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let q = generate_tq_name();
    queue_with_demand(&pool, &q, warehouse_id, &project_id, Some(10), 1).await;

    let request = TaskQueueDemandRequest::builder()
        .queue_name(&q)
        .legacy_queue_names(&[] as &[&TaskQueueName])
        .default_max_time_since_last_heartbeat(DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .resource_demand(TaskResourceDemandRange::builder().at_most(10).build())
        .build();
    let oldest = task_queue_oldest_due(&pool, request).await.unwrap();
    assert!(oldest.is_some());
}
