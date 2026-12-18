//! Task details of a task and its attempts through the catalog store, on every backend.

use chrono::{Duration, Utc};
use iceberg_ext::catalog::rest::IcebergErrorResponse;
use itertools::Itertools;
use lakekeeper::{
    WarehouseId,
    api::management::v1::tasks::TaskStatus,
    service::{
        ArcProjectId,
        tasks::{
            DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT, ScheduleTaskMetadata, TaskCheckState,
            TaskDetailsScope, TaskEntity, TaskId, TaskInput, TaskQueueName, WarehouseTaskEntityId,
        },
    },
};
use lakekeeper_integration_tests::{
    Conn, TestPool, check_and_heartbeat_task, get_task_details, pick_task, queue_task_batch,
    record_failure_without_backoff, record_success, setup_warehouse,
};
use uuid::Uuid;

/// A task of a warehouse entity, as the tests queue it.
#[derive(typed_builder::TypedBuilder)]
struct WarehouseTask {
    #[builder(default)]
    parent_task_id: Option<TaskId>,
    entity_id: WarehouseTaskEntityId,
    #[builder(default = vec!["ns".to_string(), "table".to_string()])]
    entity_name: Vec<String>,
    project_id: ArcProjectId,
    warehouse_id: WarehouseId,
    #[builder(default)]
    scheduled_for: Option<chrono::DateTime<chrono::Utc>>,
    #[builder(default)]
    payload: Option<serde_json::Value>,
}

async fn queue_wh_task_helper(
    conn: &mut Conn,
    queue_name: &TaskQueueName,
    task: WarehouseTask,
) -> Result<Option<TaskId>, IcebergErrorResponse> {
    let WarehouseTask {
        parent_task_id,
        entity_id,
        entity_name,
        project_id,
        warehouse_id,
        scheduled_for,
        payload,
    } = task;
    Ok(queue_task_batch(
        conn,
        queue_name,
        vec![TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand: None,
                project_id,
                parent_task_id,
                entity: TaskEntity::EntityInWarehouse {
                    entity_id,
                    entity_name,
                    warehouse_id,
                },
                scheduled_for,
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
async fn current_tabular_scope_excludes_tasks_from_a_reused_table_id(pool: TestPool) {
    use lakekeeper::service::WriteTransaction;
    use lakekeeper_integration_tests::{Backend, drop_tabular, initialize_table, test_state};

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let state = test_state(&pool);
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
    let queue = generate_tq_name();
    let mut conn = Conn::new(&pool);
    let task_id = queue_wh_task_helper(
        &mut conn,
        &queue,
        WarehouseTask::builder()
            .entity_id(WarehouseTaskEntityId::Table {
                table_id: table.table_id,
            })
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .build(),
    )
    .await
    .unwrap()
    .unwrap();
    let picked = pick_task(&pool, &queue, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(picked.task_id(), task_id);
    let scope = TaskDetailsScope::WarehouseCurrentTabulars {
        project_id: project_id.clone(),
        warehouse_id,
    };
    for archived in [false, true] {
        let details = get_task_details(task_id, scope.clone(), 10, &pool)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(details.task.task_id(), task_id);
        assert_eq!(
            details.task.status,
            if archived {
                TaskStatus::Success
            } else {
                TaskStatus::Running
            }
        );
        if !archived {
            record_success(&picked, &mut conn, None).await.unwrap();
        }
    }
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    drop_tabular(warehouse_id, table.table_id.into(), false, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    let dropped = get_task_details(task_id, scope.clone(), 10, &pool)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dropped.task.task_id(), task_id);
    assert_eq!(dropped.task.status, TaskStatus::Success);
    initialize_table(
        warehouse_id,
        state,
        false,
        Some(table.namespace),
        Some(table.table_id),
        Some(table.table_ident.name),
    )
    .await;
    assert!(
        get_task_details(task_id, scope, 10, &pool)
            .await
            .unwrap()
            .is_none()
    );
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
    assert_eq!(details.task.task_id(), task_id);
    assert_eq!(details.task.status, TaskStatus::Success);
}

#[sqlx::test]
async fn test_get_task_details_nonexistent_task(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let task_id = TaskId::from(Uuid::now_v7());

    let result = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap();

    assert!(result.is_none());
}

#[sqlx::test]
async fn test_get_task_details_active_task_only(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let entity_name = vec!["ns".to_string(), "table".to_string()];
    let tq_name = generate_tq_name();
    let payload = serde_json::json!({"test": "data"});
    let scheduled_for = Utc::now() - chrono::Duration::minutes(1);
    // Truncate scheduled_for to seconds as postgres does not store nanoseconds
    let scheduled_for = scheduled_for
        - chrono::Duration::nanoseconds(i64::from(scheduled_for.timestamp_subsec_nanos()));

    // Queue a task
    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .entity_name(entity_name.clone())
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .scheduled_for(Some(scheduled_for))
            .payload(Some(payload.clone()))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Pick up the task to make it active
    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(task.task_id(), task_id);
    assert_eq!(task.task_metadata.entity_name().unwrap(), &entity_name);

    // Update progress and execution details
    let execution_details = serde_json::json!({"progress": "in progress"});
    let check_result =
        check_and_heartbeat_task(&mut conn, &task, 0.5, Some(execution_details.clone()))
            .await
            .unwrap();
    assert_eq!(check_result, TaskCheckState::Continue);

    // Get task details
    let result = get_task_details(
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

    // Verify task details
    assert_eq!(result.task.task_id(), task_id);
    assert_eq!(result.task.task_metadata.warehouse_id(), Some(warehouse_id));
    assert_eq!(result.task.queue_name.as_str(), tq_name.as_str());
    assert_eq!(result.task.id.attempt, 1);
    assert!(matches!(result.task.status, TaskStatus::Running));
    assert!(result.task.picked_up_at.is_some());
    assert_eq!(result.task.progress, 0.5);
    assert!(result.task.last_heartbeat_at.is_some());
    assert!(result.task.task_metadata.parent_task_id.is_none());
    assert_eq!(result.task.task_metadata.scheduled_for, scheduled_for);
    // Check that created is now +- a few seconds
    let now = Utc::now();
    assert!(result.task.created_at <= now + chrono::Duration::seconds(10));
    assert!(result.task.created_at >= now - chrono::Duration::seconds(10));

    match result.task.task_metadata.entity_id() {
        Some(WarehouseTaskEntityId::Table { table_id }) => {
            assert_eq!(*table_id, entity_id.as_uuid());
        }
        _ => {
            panic!("Expected TaskEntity::Table")
        }
    }

    // Verify task data and execution details
    assert_eq!(result.data, payload);
    assert_eq!(result.execution_details, Some(execution_details));

    // No historical attempts for active task only
    assert!(result.attempts.is_empty());
}

#[sqlx::test]
async fn test_get_task_details_completed_task_only(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();
    let payload = serde_json::json!({"cleanup": "data"});

    // Queue a task
    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(payload.clone()))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Pick up the task
    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    // Complete the task successfully
    record_success(&task, &mut conn, Some("Task completed successfully"))
        .await
        .unwrap();

    // Get task details
    let result = get_task_details(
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

    // Verify task details
    assert_eq!(result.task.task_id(), task_id);
    assert_eq!(result.task.task_metadata.warehouse_id(), Some(warehouse_id));
    assert_eq!(result.task.queue_name.as_str(), tq_name.as_str());
    assert_eq!(result.task.attempt(), 1);
    assert!(matches!(result.task.status, TaskStatus::Success));
    assert!(result.task.picked_up_at.is_some());

    // Verify task data
    assert_eq!(result.data, payload);

    // No historical attempts for single completed task
    assert!(result.attempts.is_empty());
    // The current attempt's message (here: success result details) is
    // surfaced at the top level.
    assert_eq!(
        result.message,
        Some("Task completed successfully".to_string())
    );
}

#[sqlx::test]
async fn test_get_task_details_single_terminal_failure(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();

    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Pick and fail terminally (max_retries = 1 => attempt 1 is terminal,
    // mirroring how remove_orphan_files runs as a single-attempt task).
    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    record_failure_without_backoff(&task, 1, "only attempt failed", &mut conn)
        .await
        .unwrap();

    let result = get_task_details(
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

    assert_eq!(result.task.task_id(), task_id);
    assert_eq!(result.task.attempt(), 1);
    assert!(matches!(result.task.status, TaskStatus::Failed));
    // The reported bug: a single failed attempt has no historical attempts,
    // and its message used to be dropped. It is now surfaced top-level.
    assert!(result.attempts.is_empty());
    assert_eq!(result.message, Some("only attempt failed".to_string()));
}

#[sqlx::test]
async fn test_get_task_details_with_retry_history(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();
    let payload = serde_json::json!({"retry": "test"});

    // Queue a task
    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(payload.clone()))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // First attempt - pick and fail
    let task1 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task1.attempt(), 1);

    record_failure_without_backoff(&task1, 5, "First attempt failed", &mut conn)
        .await
        .unwrap();

    // Second attempt - pick and fail
    let task2 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task2.attempt(), 2);

    record_failure_without_backoff(&task2, 5, "Second attempt failed", &mut conn)
        .await
        .unwrap();

    // Third attempt - pick and succeed
    let task3 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task3.attempt(), 3);

    record_success(&task3, &mut conn, Some("Third attempt succeeded"))
        .await
        .unwrap();

    // Get task details
    let result = get_task_details(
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

    // Verify main task details (should be the most recent successful attempt)
    assert_eq!(result.task.task_id(), task_id);
    assert_eq!(result.task.attempt(), 3);
    assert!(matches!(result.task.status, TaskStatus::Success));
    // Top-level message is the most-recent (3rd) attempt's message; the
    // current attempt is NOT duplicated into attempts[].
    assert_eq!(result.message, Some("Third attempt succeeded".to_string()));

    // Verify we have 2 historical attempts (failed attempts 1 and 2)
    assert_eq!(result.attempts.len(), 2);

    // Check attempts are sorted by attempt number descending
    let attempt2 = &result.attempts[0];
    assert_eq!(attempt2.attempt, 2);
    assert!(matches!(attempt2.status, TaskStatus::Failed));
    assert_eq!(attempt2.message, Some("Second attempt failed".to_string()));

    let attempt1 = &result.attempts[1];
    assert_eq!(attempt1.attempt, 1);
    assert!(matches!(attempt1.status, TaskStatus::Failed));
    assert_eq!(attempt1.message, Some("First attempt failed".to_string()));
}

#[sqlx::test]
async fn test_get_task_details_active_with_history(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();
    let payload = serde_json::json!({"active_with_history": "test"});

    // Queue a task
    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(payload.clone()))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // First attempt - pick and fail
    let task1 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    record_failure_without_backoff(&task1, 5, "First attempt failed", &mut conn)
        .await
        .unwrap();

    // Second attempt - pick but keep running
    let task2 = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(task2.attempt(), 2);

    // Update progress for the active task
    let execution_details = serde_json::json!({"current_step": "processing"});
    let _ = check_and_heartbeat_task(&mut conn, &task2, 0.7, Some(execution_details.clone()))
        .await
        .unwrap();

    // Get task details
    let result = get_task_details(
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

    // Verify main task details (should be the currently running attempt)
    assert_eq!(result.task.task_id(), task_id);
    assert_eq!(result.task.attempt(), 2);
    assert!(matches!(result.task.status, TaskStatus::Running));
    assert_eq!(result.task.progress, 0.7);
    assert_eq!(result.execution_details, Some(execution_details));

    // Verify we have 1 historical attempt (failed attempt 1)
    assert_eq!(result.attempts.len(), 1);

    let attempt1 = &result.attempts[0];
    assert_eq!(attempt1.attempt, 1);
    assert!(matches!(attempt1.status, TaskStatus::Failed));
    assert_eq!(attempt1.message, Some("First attempt failed".to_string()));
}

#[sqlx::test]
async fn test_get_task_details_limit_attempts(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();

    // Queue a task
    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(serde_json::json!({"many_attempts": "test"})))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Create 5 failed attempts
    for i in 1..=5 {
        let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
            .await
            .unwrap()
            .unwrap();

        record_failure_without_backoff(&task, 10, &format!("Attempt {i} failed"), &mut conn)
            .await
            .unwrap();
    }

    // 6th attempt succeeds
    let task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    record_success(&task, &mut conn, Some("Final attempt succeeded"))
        .await
        .unwrap();

    // Get task details with limit of 3 attempts
    let result = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id,
        },
        3,
        &pool,
    )
    .await
    .unwrap()
    .unwrap();

    // Should have only 3 historical attempts (most recent ones: attempts 5, 4, 3)
    assert_eq!(result.attempts.len(), 3);
    assert_eq!(result.attempts[0].attempt, 5);
    assert_eq!(result.attempts[1].attempt, 4);
    assert_eq!(result.attempts[2].attempt, 3);

    // Main task should be the successful 6th attempt
    assert_eq!(result.task.attempt(), 6);
    assert!(matches!(result.task.status, TaskStatus::Success));
}

#[sqlx::test]
async fn test_get_task_details_with_parent_task(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let parent_entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let child_entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();

    // Queue parent task
    let parent_task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(parent_entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(serde_json::json!({"type": "parent"})))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Queue child task with parent
    let child_task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .parent_task_id(Some(parent_task_id))
            .entity_id(child_entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(serde_json::json!({"type": "child"})))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Pick up child task
    let _child_task = pick_task(&pool, &tq_name, &[], DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT)
        .await
        .unwrap()
        .unwrap();

    // Get child task details
    let result = get_task_details(
        child_task_id,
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

    // Verify child task has parent reference
    assert_eq!(result.task.task_id(), child_task_id);
    assert_eq!(result.task.parent_task_id(), Some(parent_task_id));
    assert_eq!(result.data, serde_json::json!({"type": "child"}));
}

#[sqlx::test]
async fn test_get_task_details_wrong_warehouse(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let wrong_warehouse_id = WarehouseId::from(Uuid::now_v7());
    let entity_id = WarehouseTaskEntityId::Table {
        table_id: Uuid::now_v7().into(),
    };
    let tq_name = generate_tq_name();

    // Queue a task in the correct warehouse
    let task_id = queue_wh_task_helper(
        &mut conn,
        &tq_name,
        WarehouseTask::builder()
            .entity_id(entity_id)
            .project_id(project_id.clone())
            .warehouse_id(warehouse_id)
            .payload(Some(serde_json::json!({"test": "data"})))
            .build(),
    )
    .await
    .unwrap()
    .unwrap();

    // Try to get task details with wrong warehouse ID
    let result = get_task_details(
        task_id,
        TaskDetailsScope::Warehouse {
            project_id,
            warehouse_id: wrong_warehouse_id,
        },
        10,
        &pool,
    )
    .await
    .unwrap();

    // Should return None since task doesn't exist in the wrong warehouse
    assert!(result.is_none());
}

#[sqlx::test]
async fn test_get_task_details_retrieve_project_task(pool: TestPool) {
    let mut conn = Conn::new(&pool);

    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;

    let tq_name = generate_tq_name();

    let entity_uuid_1 = Uuid::now_v7().into();
    let entity_id_1 = WarehouseTaskEntityId::Table {
        table_id: entity_uuid_1,
    };
    let entity_name_1 = vec![format!("entity-{}", entity_uuid_1)];

    let entity_uuid_2 = Uuid::now_v7().into();
    let entity_id_2 = WarehouseTaskEntityId::Table {
        table_id: entity_uuid_2,
    };
    let entity_name_2 = vec![format!("entity-{}", entity_uuid_2)];

    let schedule_for = Some(Utc::now() + Duration::minutes(5));
    let parent_task_id = None;

    let project_payload = serde_json::json!({"data": "project_task"});
    let warehouse_payload = serde_json::json!({"data": "warehouse_task"});

    let results = queue_task_batch(
        &mut conn,
        &tq_name,
        vec![
            TaskInput {
                task_metadata: ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id,
                    entity: TaskEntity::EntityInWarehouse {
                        warehouse_id,
                        entity_id: entity_id_1,
                        entity_name: entity_name_1,
                    },
                    scheduled_for: schedule_for,
                },

                payload: warehouse_payload.clone(),
            },
            TaskInput {
                task_metadata: ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id,
                    entity: TaskEntity::Project,
                    scheduled_for: schedule_for,
                },

                payload: project_payload.clone(),
            },
            TaskInput {
                task_metadata: ScheduleTaskMetadata {
                    resource_demand: None,
                    project_id: project_id.clone(),
                    parent_task_id,
                    entity: TaskEntity::EntityInWarehouse {
                        warehouse_id,
                        entity_id: entity_id_2,
                        entity_name: entity_name_2,
                    },
                    scheduled_for: schedule_for,
                },

                payload: warehouse_payload,
            },
        ],
    )
    .await
    .unwrap();

    // Retrieve the project-level task
    let task_ids = results.iter().map(|result| result.task_id).collect_vec();
    let project_task_id = task_ids[1];

    let result = get_task_details(
        project_task_id,
        TaskDetailsScope::Project { project_id },
        10,
        &pool,
    )
    .await
    .unwrap()
    .unwrap();

    assert!(result.task.task_metadata.warehouse_id().is_none());
    assert_eq!(result.data, project_payload);
}
