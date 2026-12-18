//! Tasks of every kind of entity resolve to it, and rows that do not describe an entity are
//! refused, on every backend.

use iceberg_ext::catalog::rest::IcebergErrorResponse;
use lakekeeper::{
    WarehouseId,
    api::management::v1::tasks::ListTasksRequest,
    service::{
        ArcProjectId,
        tasks::{
            DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT, ResolvedTaskEntity, ScheduleTaskMetadata,
            TaskEntity, TaskFilter, TaskId, TaskInput, TaskQueueName, TaskResolveScope,
            WarehouseTaskEntityId,
        },
    },
};
use lakekeeper_integration_tests::{
    Conn, TestPool, list_tasks, pick_task, queue_task_batch, resolve_tasks, setup_warehouse,
};
use uuid::Uuid;

async fn queue(
    conn: &mut Conn,
    queue_name: &TaskQueueName,
    project_id: ArcProjectId,
    entity: TaskEntity,
) -> TaskId {
    queue_task_batch(
        conn,
        queue_name,
        vec![TaskInput {
            task_metadata: ScheduleTaskMetadata {
                resource_demand: None,
                project_id,
                parent_task_id: None,
                entity,
                scheduled_for: None,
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

fn queue_name() -> TaskQueueName {
    TaskQueueName::from(format!("test-{}", Uuid::now_v7()))
}

async fn resolve(
    pool: &TestPool,
    project_id: ArcProjectId,
    warehouse_id: Option<WarehouseId>,
    task_id: TaskId,
) -> ResolvedTaskEntity {
    resolve_tasks(
        TaskResolveScope::Warehouse {
            project_id,
            warehouse_id,
        },
        &[task_id],
        pool,
    )
    .await
    .unwrap()
    .remove(0)
    .entity
}

#[sqlx::test]
async fn a_view_task_resolves_to_its_view(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let view_id = Uuid::now_v7();
    let queue_name = queue_name();
    let task_id = queue(
        &mut conn,
        &queue_name,
        project_id.clone(),
        TaskEntity::EntityInWarehouse {
            warehouse_id,
            entity_id: WarehouseTaskEntityId::View {
                view_id: view_id.into(),
            },
            entity_name: vec!["ns".to_string(), "v".to_string()],
        },
    )
    .await;
    pick_task(
        &pool,
        &queue_name,
        &[],
        DEFAULT_MAX_TIME_SINCE_LAST_HEARTBEAT,
    )
    .await
    .unwrap()
    .unwrap();

    match resolve(&pool, project_id, Some(warehouse_id), task_id).await {
        ResolvedTaskEntity::View(view) => {
            assert_eq!(*view.view_id, view_id);
            assert_eq!(view.warehouse_id, warehouse_id);
            assert_eq!(view.view_ident.name, "v");
        }
        other => panic!("expected a view, got {other:?}"),
    }
}

#[sqlx::test]
async fn warehouse_and_project_tasks_resolve_to_their_entity(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let warehouse_queue = queue_name();
    let project_queue = queue_name();
    let warehouse_task = queue(
        &mut conn,
        &warehouse_queue,
        project_id.clone(),
        TaskEntity::Warehouse { warehouse_id },
    )
    .await;
    let project_task = queue(
        &mut conn,
        &project_queue,
        project_id.clone(),
        TaskEntity::Project,
    )
    .await;

    let entity = resolve(
        &pool,
        project_id.clone(),
        Some(warehouse_id),
        warehouse_task,
    )
    .await;
    assert!(matches!(entity, ResolvedTaskEntity::Warehouse(id) if id == warehouse_id));

    let entity = resolve(&pool, project_id, None, project_task).await;
    assert!(matches!(entity, ResolvedTaskEntity::Project));
}

/// Listing by task ids is not a filter the list supports.
#[sqlx::test]
async fn listing_tasks_by_task_ids_is_refused(pool: TestPool) {
    let mut conn = Conn::new(&pool);
    let err: IcebergErrorResponse = list_tasks(
        &TaskFilter::TaskIds(vec![TaskId::from(Uuid::now_v7())]),
        ListTasksRequest::default(),
        &mut conn,
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, 500);
}

#[cfg(not(lakekeeper_test_mariadb))]
const NOW: &str = "now()";
#[cfg(lakekeeper_test_mariadb)]
const NOW: &str = "UTC_TIMESTAMP(6)";
#[cfg(not(lakekeeper_test_mariadb))]
const EMPTY_DATA: &str = "'{}'::jsonb";
#[cfg(lakekeeper_test_mariadb)]
const EMPTY_DATA: &str = "'{}'";
#[cfg(not(lakekeeper_test_mariadb))]
const A_NAME: &str = "ARRAY['name']";
#[cfg(lakekeeper_test_mariadb)]
const A_NAME: &str = "JSON_ARRAY('name')";

/// Inserts a task row of `entity_type` with the given entity id and name (`NULL` or [`A_NAME`]),
/// in the warehouse unless the row is a project's.
async fn insert_task_row(
    pool: &TestPool,
    entity_type: &str,
    in_warehouse: bool,
    with_entity_id: bool,
    entity_name: &str,
    ids: (WarehouseId, &ArcProjectId),
) -> String {
    // The placeholders are numbered in the order the values are bound.
    let mut bound = 1;
    let mut placeholder = |used: bool| {
        if !used {
            return "NULL".to_string();
        }
        let placeholder = if cfg!(lakekeeper_test_mariadb) {
            "?".to_string()
        } else {
            format!("${bound}")
        };
        bound += 1;
        placeholder
    };
    let task = placeholder(true);
    let warehouse = placeholder(in_warehouse);
    let entity_id = placeholder(with_entity_id);
    let project = placeholder(true);
    let statement = format!(
        "INSERT INTO task (task_id, warehouse_id, queue_name, status, scheduled_for, task_data,
                           entity_id, entity_type, entity_name, project_id)
         VALUES ({task}, {warehouse}, 'corrupt', 'scheduled', {NOW}, {EMPTY_DATA}, {entity_id},
                 '{entity_type}', {entity_name}, {project})"
    );
    let mut query = sqlx::query(sqlx::AssertSqlSafe(statement)).bind(Uuid::now_v7());
    if in_warehouse {
        query = query.bind(*ids.0);
    }
    if with_entity_id {
        query = query.bind(Uuid::now_v7());
    }
    query
        .bind(ids.1.to_string())
        .execute(pool)
        .await
        .expect_err("the row was accepted")
        .to_string()
}

/// A table task row needs the entity and its name, and a project or warehouse task row has no
/// name: the schema refuses any other row, in the log of finished attempts as well.
#[sqlx::test]
async fn a_task_row_that_does_not_describe_an_entity_is_refused(pool: TestPool) {
    let (warehouse_id, project_id) = setup_warehouse(pool.clone()).await;
    let ids = (warehouse_id, &project_id);

    let without_name = insert_task_row(&pool, "table", true, true, "NULL", ids).await;
    let without_entity = insert_task_row(&pool, "view", true, false, A_NAME, ids).await;
    let project_with_name = insert_task_row(&pool, "project", false, false, A_NAME, ids).await;

    for (case, error) in [
        ("a table task without a name", without_name),
        ("a view task without an entity id", without_entity),
        ("a project task with a name", project_with_name),
    ] {
        assert!(error.contains("task_entity_check"), "{case}: {error}");
    }
}
