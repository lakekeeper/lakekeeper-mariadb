//! Properties of the MariaDB schema that the catalog operations rely on.

use lakekeeper_integration_tests::{TestPool, migrate};

async fn warehouse_version(pool: &TestPool) -> i64 {
    sqlx::query_scalar("SELECT version FROM warehouse")
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn rename_warehouse(pool: &TestPool, name: &str) {
    sqlx::query("UPDATE warehouse SET warehouse_name = ?")
        .bind(name)
        .execute(pool)
        .await
        .unwrap();
}

/// Warehouse names are unique ignoring case, and the stored name is what a cache holds: a rename
/// that only changes the case is a change, a rename to the same bytes is not.
#[sqlx::test]
async fn a_rename_that_only_changes_the_case_increments_the_warehouse_version(pool: TestPool) {
    migrate(&pool).await;
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES ('p', 'p')")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO warehouse (warehouse_name, status, tabular_delete_mode, project_id)
         VALUES ('Sales', 'active', 'hard', 'p')",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(warehouse_version(&pool).await, 0);

    rename_warehouse(&pool, "Sales").await;
    assert_eq!(warehouse_version(&pool).await, 0);

    rename_warehouse(&pool, "sales").await;
    assert_eq!(warehouse_version(&pool).await, 1);
    let stored: String = sqlx::query_scalar("SELECT warehouse_name FROM warehouse")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, "sales");

    rename_warehouse(&pool, "other").await;
    assert_eq!(warehouse_version(&pool).await, 2);
}

/// Tag values that differ in trailing spaces are different values, and a tag name of the
/// longest length the API accepts fits.
#[sqlx::test]
async fn tag_values_keep_trailing_spaces_and_names_may_have_256_characters(pool: TestPool) {
    migrate(&pool).await;
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES ('p', 'p')")
        .execute(&pool)
        .await
        .unwrap();
    let name = "n".repeat(256);
    sqlx::query(
        "INSERT INTO tag_definition (project_id, name, scope, value_kind)
         VALUES ('p', ?, '[\"table\"]', 'enumerated')",
    )
    .bind(&name)
    .execute(&pool)
    .await
    .unwrap();
    let stored: String = sqlx::query_scalar("SELECT name FROM tag_definition")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, name);

    for value in ["public", "public "] {
        sqlx::query(
            "INSERT INTO tag_allowed_value (tag_definition_id, value)
             SELECT tag_definition_id, ? FROM tag_definition",
        )
        .bind(value)
        .execute(&pool)
        .await
        .unwrap();
    }
    let values: Vec<String> =
        sqlx::query_scalar("SELECT value FROM tag_allowed_value ORDER BY value")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(values, vec!["public".to_string(), "public ".to_string()]);
}

#[sqlx::test]
async fn schema_uses_only_no_pad_collations(pool: TestPool) {
    migrate(&pool).await;
    let unexpected: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME
         FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = DATABASE()
           AND COLLATION_NAME IS NOT NULL
           AND DATA_TYPE IN ('varchar', 'text', 'char', 'enum')
           AND TABLE_NAME <> '_sqlx_migrations'
           AND COLLATION_NAME NOT IN ('utf8mb4_nopad_bin', 'utf8mb4_0900_as_ci')
         ORDER BY TABLE_NAME, COLUMN_NAME",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(unexpected, Vec::new());

    let ci_columns: Vec<(String, String)> = sqlx::query_as(
        "SELECT TABLE_NAME, COLUMN_NAME
         FROM information_schema.COLUMNS
         WHERE TABLE_SCHEMA = DATABASE()
           AND TABLE_NAME NOT IN ('_sqlx_migrations', 'active_tabulars', 'active_tables', 'active_views')
           AND COLLATION_NAME = 'utf8mb4_0900_as_ci'
         ORDER BY TABLE_NAME, COLUMN_NAME",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        ci_columns,
        vec![
            ("grant_assignment".to_string(), "namespace_name".to_string()),
            ("namespace".to_string(), "namespace_path".to_string()),
            ("tabular".to_string(), "name".to_string()),
            ("tabular".to_string(), "tabular_namespace_name".to_string()),
            ("warehouse".to_string(), "warehouse_name".to_string()),
        ]
    );
}
