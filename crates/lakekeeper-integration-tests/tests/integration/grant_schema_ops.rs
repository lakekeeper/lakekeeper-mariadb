//! The schema of grants refuses the rows it must, on every backend.

use lakekeeper_integration_tests::{
    GrantColumn::{Literal, Text, Uuid as Id},
    TestPool, migrate, seed_project, seed_role, seed_user, try_insert_grant,
};
use uuid::Uuid;

fn constraint_in(err: &sqlx::Error, constraint: &str) {
    let db_err = err.as_database_error().unwrap();
    assert!(db_err.message().contains(constraint), "{db_err}");
}

#[sqlx::test]
async fn accepts_server_grant(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("user")),
            ("user_id", Text(&user)),
            ("resource_type", Literal("server")),
            ("privilege", Literal("admin")),
        ],
    )
    .await
    .expect("server grant inserts");
}

#[sqlx::test]
async fn rejects_server_grant_to_a_role(pool: TestPool) {
    migrate(&pool).await;
    let role_id = seed_role(&pool).await;
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("role")),
            ("role_id", Id(role_id)),
            ("resource_type", Literal("server")),
            ("privilege", Literal("admin")),
        ],
    )
    .await
    .unwrap_err();
    constraint_in(&err, "grant_server_principal_is_user");
}

#[sqlx::test]
async fn rejects_namespace_grant_without_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("user")),
            ("user_id", Text(&user)),
            ("resource_type", Literal("namespace")),
            ("privilege", Literal("describe")),
            ("namespace_id", Id(Uuid::now_v7())),
        ],
    )
    .await
    .unwrap_err();
    constraint_in(&err, "grant_resource_target");
}

#[sqlx::test]
async fn rejects_two_principals_on_one_grant(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let role_id = seed_role(&pool).await;
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("user")),
            ("user_id", Text(&user)),
            ("role_id", Id(role_id)),
            ("resource_type", Literal("server")),
            ("privilege", Literal("admin")),
        ],
    )
    .await
    .unwrap_err();
    constraint_in(&err, "grant_principal_shape");
}

#[sqlx::test]
async fn rejects_principal_type_mismatch(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let project_id = seed_project(&pool).await;
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("role")),
            ("user_id", Text(&user)),
            ("resource_type", Literal("project")),
            ("privilege", Literal("describe")),
            ("project_id", Text(&project_id)),
        ],
    )
    .await
    .unwrap_err();
    constraint_in(&err, "grant_principal_shape");
}

#[sqlx::test]
async fn unique_rejects_duplicate(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let columns = [
        ("principal_type", Literal("user")),
        ("user_id", Text(&user)),
        ("resource_type", Literal("server")),
        ("privilege", Literal("admin")),
    ];
    try_insert_grant(&pool, &columns)
        .await
        .expect("first insert");
    let err = try_insert_grant(&pool, &columns).await.unwrap_err();
    constraint_in(&err, "grant_unique");
}

#[sqlx::test]
async fn rejects_overlong_privilege(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let privilege = "x".repeat(257);
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("user")),
            ("user_id", Text(&user)),
            ("resource_type", Literal("server")),
            ("privilege", Text(&privilege)),
        ],
    )
    .await
    .unwrap_err();
    // Postgres refuses it with a check constraint, MariaDB with the length of the column.
    #[cfg(not(lakekeeper_test_mariadb))]
    constraint_in(&err, "grant_privilege_length");
    #[cfg(lakekeeper_test_mariadb)]
    constraint_in(&err, "Data too long for column 'privilege'");
}

#[sqlx::test]
async fn rejects_unknown_resource_type(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("user")),
            ("user_id", Text(&user)),
            ("resource_type", Literal("nope")),
            ("privilege", Literal("admin")),
        ],
    )
    .await
    .unwrap_err();
    // The enum refuses the value before any constraint runs.
    #[cfg(not(lakekeeper_test_mariadb))]
    assert_eq!(
        err.as_database_error().unwrap().code().as_deref(),
        Some("22P02")
    );
    #[cfg(lakekeeper_test_mariadb)]
    constraint_in(&err, "Data truncated for column 'resource_type'");
}

#[sqlx::test]
async fn rejects_unknown_principal_type(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let err = try_insert_grant(
        &pool,
        &[
            ("principal_type", Literal("group")),
            ("user_id", Text(&user)),
            ("resource_type", Literal("server")),
            ("privilege", Literal("admin")),
        ],
    )
    .await
    .unwrap_err();
    #[cfg(not(lakekeeper_test_mariadb))]
    assert_eq!(
        err.as_database_error().unwrap().code().as_deref(),
        Some("22P02")
    );
    #[cfg(lakekeeper_test_mariadb)]
    constraint_in(&err, "Data truncated for column 'principal_type'");
}
