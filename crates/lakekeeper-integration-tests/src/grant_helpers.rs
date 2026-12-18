//! Grant operations of the catalog store in the shapes the grant tests use, and the statements
//! that seed the rows grants refer to.

use lakekeeper::{
    ProjectId,
    api::iceberg::v1::PaginationQuery,
    service::{
        ApplyGrantsStoreError, CatalogCreateTagDefinitionRequest, CatalogStore as _,
        CatalogTagOps as _, CreateTagDefinitionError, ListGrantsStoreError, RoleId, TagDefinition,
        UserId,
        authz::{
            AppliedGrants, GrantFilter, GrantResource, GrantSpec, ListGrantsResultPage,
            UserOrRoleId,
        },
    },
};
use uuid::Uuid;

use crate::{Backend, Conn, TestPool, test_state};

/// # Errors
/// If the store fails.
pub async fn apply_grants(
    writes: &[GrantSpec],
    deletes: &[GrantSpec],
    conn: &mut Conn,
) -> Result<AppliedGrants, ApplyGrantsStoreError> {
    let (writes, deletes) = (writes.to_vec(), deletes.to_vec());
    conn.run(|t| {
        Box::pin(
            async move { Backend::apply_grants_impl(&writes, &deletes, t.transaction()).await },
        )
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn insert_grants(
    specs: &[GrantSpec],
    conn: &mut Conn,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let specs = specs.to_vec();
    conn.run(|t| {
        Box::pin(async move { Backend::insert_grants_impl(&specs, t.transaction()).await })
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn delete_grants_for_user(
    user_id: &UserId,
    conn: &mut Conn,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    let user_id = user_id.clone();
    conn.run(|t| {
        Box::pin(
            async move { Backend::delete_grants_for_user_impl(&user_id, t.transaction()).await },
        )
    })
    .await
}

/// # Errors
/// If the store fails.
pub async fn list_grants(
    filter: &GrantFilter,
    pagination: PaginationQuery,
    pool: &TestPool,
) -> Result<ListGrantsResultPage, ListGrantsStoreError> {
    Backend::list_grants_impl(filter, pagination, test_state(pool)).await
}

/// # Errors
/// If the store fails.
pub async fn list_grants_on_resources(
    principals: &[UserOrRoleId],
    resources: &[GrantResource],
    pool: &TestPool,
) -> Result<Vec<GrantSpec>, ListGrantsStoreError> {
    Backend::list_grants_on_resources_impl(principals, resources, test_state(pool)).await
}

/// A user row with the id, as the user catalog would hold it. `users` requires a type and what
/// last updated the row; the name is the id.
pub async fn seed_user(pool: &TestPool, id: &str) -> String {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "INSERT INTO users (id, name, user_type, last_updated_with) \
         VALUES ($1, $1, 'human', 'create-endpoint') ON CONFLICT DO NOTHING",
    )
    .bind(id)
    .execute(pool)
    .await
    .expect("seed user");
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        "INSERT INTO users (id, name, user_type, last_updated_with) \
         VALUES (?, ?, 'human', 'create-endpoint') ON DUPLICATE KEY UPDATE id = id",
    )
    .bind(id)
    .bind(id)
    .execute(pool)
    .await
    .expect("seed user");
    id.to_string()
}

/// A project row with a fresh id.
pub async fn seed_project(pool: &TestPool) -> String {
    let project_id = format!("proj-{}", Uuid::now_v7());
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES ($1, $1)")
        .bind(&project_id)
        .execute(pool)
        .await
        .expect("seed project");
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query("INSERT INTO project (project_id, project_name) VALUES (?, ?)")
        .bind(&project_id)
        .bind(&project_id)
        .execute(pool)
        .await
        .expect("seed project");
    project_id
}

/// A role row in an existing project.
pub async fn seed_role_in(pool: &TestPool, project_id: &ProjectId, name: &str) -> RoleId {
    let role_id = Uuid::now_v7();
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query("INSERT INTO role (id, name, project_id, source_id) VALUES ($1, $2, $3, $1::text)")
        .bind(role_id)
        .bind(name)
        .bind(project_id.to_string())
        .execute(pool)
        .await
        .expect("seed role in project");
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query("INSERT INTO role (id, name, project_id, source_id) VALUES (?, ?, ?, ?)")
        .bind(role_id)
        .bind(name)
        .bind(project_id.to_string())
        .bind(role_id.to_string())
        .execute(pool)
        .await
        .expect("seed role in project");
    role_id.into()
}

/// A role row in a project of its own.
pub async fn seed_role(pool: &TestPool) -> Uuid {
    let project_id = seed_project(pool).await;
    let project_id = ProjectId::from_db_unchecked(project_id);
    *seed_role_in(pool, &project_id, "grant-test").await
}

/// Marks the tabular as dropped, keeping its row.
pub async fn soft_delete_tabular(pool: &TestPool, tabular_id: Uuid) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "UPDATE tabular SET deleted_at = now() WHERE tabular_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "UPDATE tabular SET deleted_at = UTC_TIMESTAMP(6) WHERE tabular_id = ?";
    sqlx::query(statement)
        .bind(tabular_id)
        .execute(pool)
        .await
        .unwrap();
}

/// The namespace the tabular sits in.
pub async fn tabular_namespace_id(pool: &TestPool, tabular_id: Uuid) -> Uuid {
    #[cfg(not(lakekeeper_test_mariadb))]
    return sqlx::query_scalar("SELECT namespace_id FROM tabular WHERE tabular_id = $1")
        .bind(tabular_id)
        .fetch_one(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    {
        let id: String = sqlx::query_scalar(
            "SELECT CAST(namespace_id AS CHAR) FROM tabular WHERE tabular_id = ?",
        )
        .bind(tabular_id)
        .fetch_one(pool)
        .await
        .unwrap();
        Uuid::parse_str(&id).unwrap()
    }
}

/// # Errors
/// If the store fails.
pub async fn delete_grants(
    specs: &[GrantSpec],
    conn: &mut Conn,
) -> Result<Vec<GrantSpec>, ApplyGrantsStoreError> {
    Ok(apply_grants(&[], specs, conn).await?.removed)
}

/// Creates the tag definition in the transaction of the connection, or in one of its own that
/// commits when the definition is created.
///
/// # Errors
/// If the definition is refused or the store fails.
pub async fn create_tag_definition(
    project_id: &ProjectId,
    request: CatalogCreateTagDefinitionRequest<'_>,
    conn: &mut Conn,
) -> Result<TagDefinition, CreateTagDefinitionError> {
    let (transaction, opened) = conn.transaction_or_new().await;
    let created =
        Backend::create_tag_definition(project_id, request, transaction.transaction()).await;
    conn.finish_new(opened, created.is_ok()).await;
    created
}

/// A value of a column in [`try_insert_grant`].
pub enum GrantColumn<'a> {
    /// A constant written into the statement, such as an enum value.
    Literal(&'a str),
    Text(&'a str),
    Uuid(Uuid),
    /// A namespace path, as the column stores it.
    Path(&'a [&'a str]),
}

/// Inserts a grant row with exactly the given columns, as no store function would: the schema
/// alone decides whether the row is allowed.
///
/// # Errors
/// The database's refusal.
pub async fn try_insert_grant(
    pool: &TestPool,
    columns: &[(&str, GrantColumn<'_>)],
) -> Result<(), sqlx::Error> {
    let names = columns
        .iter()
        .map(|(name, _)| *name)
        .collect::<Vec<_>>()
        .join(", ");
    let mut number = 0;
    let values = columns
        .iter()
        .map(|(_, value)| match value {
            GrantColumn::Literal(literal) => format!("'{literal}'"),
            _ => {
                number += 1;
                #[cfg(not(lakekeeper_test_mariadb))]
                return format!("${number}");
                #[cfg(lakekeeper_test_mariadb)]
                return "?".to_string();
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    // `AssertSqlSafe`: the names and literals are constants of the tests.
    let mut query = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO grant_assignment ({names}) VALUES ({values})"
    )));
    for (_, value) in columns {
        match value {
            GrantColumn::Literal(_) => {}
            GrantColumn::Text(text) => query = query.bind(*text),
            GrantColumn::Uuid(id) => query = query.bind(*id),
            #[cfg(not(lakekeeper_test_mariadb))]
            GrantColumn::Path(path) => {
                query = query.bind(path.iter().map(ToString::to_string).collect::<Vec<_>>());
            }
            #[cfg(lakekeeper_test_mariadb)]
            GrantColumn::Path(path) => query = query.bind(serde_json::to_string(path).unwrap()),
        }
    }
    query.execute(pool).await.map(|_| ())
}
