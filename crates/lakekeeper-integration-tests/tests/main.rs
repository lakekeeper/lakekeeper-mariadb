#[path = "integration/bootstrap_store_ops.rs"]
mod bootstrap_store_ops;
#[path = "integration/cache_change_log_store_ops.rs"]
mod cache_change_log_store_ops;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/lock_wait_timeout.rs"]
mod lock_wait_timeout;
#[cfg(lakekeeper_test_mariadb)]
#[path = "integration/mariadb_idempotency_ops.rs"]
mod mariadb_idempotency_ops;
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
#[path = "integration/mariadb_transaction_ops.rs"]
mod mariadb_transaction_ops;
#[path = "integration/schema_enum_ops.rs"]
mod schema_enum_ops;
#[path = "integration/secrets_store_ops.rs"]
mod secrets_store_ops;
