//! The queries of the task queue read the queue's index, on MariaDB.

use lakekeeper_integration_tests::{
    TestPool, initialize_warehouse, insert_unrelated_task, migrate, test_state,
};
use uuid::Uuid;

/// The table node of the plan of a single-table `query`.
async fn table_plan(pool: &TestPool, query: &str) -> serde_json::Value {
    let plan: String =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("EXPLAIN FORMAT=JSON {query}")))
            .fetch_one(pool)
            .await
            .unwrap();
    let plan: serde_json::Value = serde_json::from_str(&plan).unwrap();
    assert!(
        !plan.to_string().contains("filesort"),
        "the plan sorts: {plan:#}"
    );
    plan["query_block"]["nested_loop"][0]["table"].clone()
}

/// The pick and the oldest due task read the queue's index, `task_queue_name_status_idx`. The
/// pick takes a range of it, and the index checks the demand range itself, so rows outside the
/// range are not read from the table. The oldest due task is answered from the index alone.
#[sqlx::test]
async fn test_resource_demand_ranges_are_read_from_the_queue_index(pool: TestPool) {
    migrate(&pool).await;
    let (_, warehouse_id) = initialize_warehouse(test_state(&pool), None, None, None, true).await;
    for i in 0..300 {
        insert_unrelated_task(
            &pool,
            warehouse_id,
            Uuid::now_v7(),
            &format!("t{i}"),
            "compaction",
        )
        .await;
    }

    let pick = table_plan(
        &pool,
        "SELECT task_id, attempt, scheduled_for FROM task
         WHERE queue_name = 'compaction' AND status = 'scheduled'
         AND scheduled_for <= UTC_TIMESTAMP(6)
         AND COALESCE(resource_demand, 0) > 100 AND COALESCE(resource_demand, 0) <= 200
         ORDER BY scheduled_for, task_id LIMIT 1",
    )
    .await;
    assert_eq!(pick["key"], "task_queue_name_status_idx", "{pick:#}");
    assert_eq!(pick["access_type"], "range", "{pick:#}");
    assert!(
        pick["index_condition"]
            .as_str()
            .is_some_and(|condition| condition.contains("resource_demand")),
        "the demand range is not checked in the index: {pick:#}"
    );

    let oldest = table_plan(
        &pool,
        "SELECT MIN(t.scheduled_for) FROM task t
         WHERE t.queue_name IN ('compaction') AND t.status = 'scheduled'
         AND t.scheduled_for <= UTC_TIMESTAMP(6)
         AND COALESCE(t.resource_demand, 0) > 100 AND COALESCE(t.resource_demand, 0) <= 200",
    )
    .await;
    assert_eq!(oldest["key"], "task_queue_name_status_idx", "{oldest:#}");
    assert_eq!(oldest["using_index"], true, "{oldest:#}");
}

/// Claiming the due schedules reads `task_schedule_due_idx` in order and never sorts, so it
/// locks only the rows it returns, and concurrent materializers do not deadlock on the rest.
#[sqlx::test]
async fn test_claiming_due_schedules_reads_the_due_index_in_order(pool: TestPool) {
    migrate(&pool).await;
    let query = lakekeeper_storage_mariadb::test_utils::DUE_SCHEDULES
        .replacen('?', "1", 1)
        .replacen('?', "10", 1);
    let plan: String =
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!("EXPLAIN FORMAT=JSON {query}")))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(!plan.contains("filesort"), "the claim sorts: {plan}");
    assert!(plan.contains("task_schedule_due_idx"), "{plan}");
}
