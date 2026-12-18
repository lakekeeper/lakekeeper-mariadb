#[path = "integration/bootstrap_store_ops.rs"]
mod bootstrap_store_ops;
#[path = "integration/cache_change_log_store_ops.rs"]
mod cache_change_log_store_ops;
#[path = "integration/generic_table_store_ops.rs"]
mod generic_table_store_ops;
#[path = "integration/grant_edge_ops.rs"]
mod grant_edge_ops;
#[path = "integration/grant_path_ops.rs"]
mod grant_path_ops;
#[path = "integration/grant_schema_ops.rs"]
mod grant_schema_ops;
#[path = "integration/grant_store_ops.rs"]
mod grant_store_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/lock_wait_timeout.rs"]
mod lock_wait_timeout;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_idempotency_ops.rs"]
mod mariadb_idempotency_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_lock_ops.rs"]
mod mariadb_lock_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_migration_ops.rs"]
mod mariadb_migration_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_pool_ops.rs"]
mod mariadb_pool_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_schema_ops.rs"]
mod mariadb_schema_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_secret_ops.rs"]
mod mariadb_secret_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_task_plan_ops.rs"]
mod mariadb_task_plan_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_transaction_ops.rs"]
mod mariadb_transaction_ops;
#[path = "integration/namespace_store_ops.rs"]
mod namespace_store_ops;
#[path = "integration/project_store_ops.rs"]
mod project_store_ops;
#[path = "integration/role_assignment_store_ops.rs"]
mod role_assignment_store_ops;
#[path = "integration/role_store_ops.rs"]
mod role_store_ops;
#[path = "integration/schema_enum_ops.rs"]
mod schema_enum_ops;
#[path = "integration/secrets_store_ops.rs"]
mod secrets_store_ops;
#[path = "integration/table_commit_store_ops.rs"]
mod table_commit_store_ops;
#[path = "integration/table_schema_store_ops.rs"]
mod table_schema_store_ops;
#[path = "integration/table_store_ops.rs"]
mod table_store_ops;
#[path = "integration/tabular_store_ops.rs"]
mod tabular_store_ops;
#[path = "integration/tag_store_ops.rs"]
mod tag_store_ops;
#[path = "integration/task_details_store_ops.rs"]
mod task_details_store_ops;
#[path = "integration/task_entity_ops.rs"]
mod task_entity_ops;
#[path = "integration/task_list_store_ops.rs"]
mod task_list_store_ops;
#[path = "integration/task_log_cleanup_store_ops.rs"]
mod task_log_cleanup_store_ops;
#[path = "integration/task_queue_store_ops.rs"]
mod task_queue_store_ops;
#[path = "integration/task_resolve_store_ops.rs"]
mod task_resolve_store_ops;
#[path = "integration/task_schedule_store_ops.rs"]
mod task_schedule_store_ops;
#[path = "integration/user_store_ops.rs"]
mod user_store_ops;
#[path = "integration/view_store_ops.rs"]
mod view_store_ops;
#[path = "integration/warehouse_store_ops.rs"]
mod warehouse_store_ops;
