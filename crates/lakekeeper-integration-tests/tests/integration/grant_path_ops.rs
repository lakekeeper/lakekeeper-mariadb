//! Grants on namespaces and tabulars resolve to the namespace path, on every backend.

use iceberg::{NamespaceIdent, TableIdent};
use lakekeeper::{
    api::iceberg::v1::namespace::NamespaceDropFlags,
    service::{
        ApplyGrantsStoreError, CatalogNamespaceOps as _, NamespaceId, ProjectId, RoleId, TableId,
        WarehouseId, WriteTransaction, authz::GrantResource,
    },
};
use lakekeeper_integration_tests::{
    Backend, Conn,
    GrantColumn::{Literal, Path, Uuid as Id},
    TestPool, drop_namespace_in, drop_tabular, initialize_namespace, initialize_table,
    initialize_warehouse, insert_grants, migrate, rename_tabular, seed_role_in, seed_user,
    test_state, try_insert_grant,
};
use uuid::Uuid;

use crate::grant_store_ops::{role_spec, user_spec};

/// Warehouse W with the namespaces `HR`, `HR.salary` and `Other` and the table `t` in
/// `HR.salary`; a user and a role in W's project. No grants.
struct PathWorld {
    warehouse_id: WarehouseId,
    hr_salary: NamespaceId,
    other: NamespaceId,
    t: TableId,
    user: String,
    role: RoleId,
}

async fn seed_path_world(pool: &TestPool) -> PathWorld {
    let state = test_state(pool);
    let project = ProjectId::new_random();
    let (_, warehouse_id) =
        initialize_warehouse(state.clone(), None, Some(&project), None, true).await;
    let namespace = async |path: &[&str]| {
        let ident = NamespaceIdent::from_strs(path).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &ident, None)
            .await
            .namespace_id()
    };
    namespace(&["HR"]).await;
    let hr_salary = namespace(&["HR", "salary"]).await;
    let other = namespace(&["Other"]).await;
    let t = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(NamespaceIdent::from_strs(["HR", "salary"]).unwrap()),
        None,
        Some("t".to_string()),
    )
    .await;
    PathWorld {
        warehouse_id,
        hr_salary,
        other,
        t: t.table_id,
        user: seed_user(pool, "oidc~u").await,
        role: seed_role_in(pool, &project, "r").await,
    }
}

impl PathWorld {
    fn namespace(&self, namespace_id: NamespaceId) -> GrantResource {
        GrantResource::Namespace {
            warehouse_id: self.warehouse_id,
            namespace_id,
        }
    }

    fn table(&self) -> GrantResource {
        GrantResource::Table {
            warehouse_id: self.warehouse_id,
            table_id: self.t,
        }
    }

    /// `describe` on `HR.salary` and `select` on `t` for the user, `select` on `t` and `create`
    /// on W for the role.
    async fn grant(&self, pool: &TestPool) {
        let mut transaction = Conn::begin(pool).await;
        insert_grants(
            &[
                user_spec(&self.user, self.namespace(self.hr_salary), "describe"),
                user_spec(&self.user, self.table(), "select"),
                role_spec(self.role, self.table(), "select"),
                role_spec(
                    self.role,
                    GrantResource::Warehouse(self.warehouse_id),
                    "create",
                ),
            ],
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
    }
}

/// The id and the resolved path of every grant on a namespace or a tabular, sorted.
async fn stored_paths(pool: &TestPool) -> Vec<(Uuid, Option<Vec<String>>)> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let mut rows: Vec<(Uuid, Option<Vec<String>>)> = sqlx::query_as(
        "SELECT COALESCE(ga.namespace_id, ga.tabular_id), \
         COALESCE(n.namespace_name, t.tabular_namespace_name) FROM grant_assignment ga \
         LEFT JOIN namespace n ON n.namespace_id = ga.namespace_id \
         LEFT JOIN tabular t ON t.tabular_id = ga.tabular_id \
         WHERE ga.resource_type IN ('namespace', 'tabular')",
    )
    .fetch_all(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let mut rows: Vec<(Uuid, Option<Vec<String>>)> = {
        let rows: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT CAST(COALESCE(namespace_id, tabular_id) AS CHAR), \
             CAST(namespace_name AS CHAR) FROM grant_assignment \
             WHERE resource_type IN ('namespace', 'tabular')",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        rows.into_iter()
            .map(|(id, path)| {
                (
                    id.parse().unwrap(),
                    path.map(|path| serde_json::from_str(&path).unwrap()),
                )
            })
            .collect()
    };
    rows.sort();
    rows
}

fn paths(rows: &[(Uuid, &[&str])]) -> Vec<(Uuid, Option<Vec<String>>)> {
    let mut rows: Vec<_> = rows
        .iter()
        .map(|(id, path)| (*id, Some(path.iter().map(ToString::to_string).collect())))
        .collect();
    rows.sort();
    rows
}

/// A grant on a namespace that does not exist fails in the trigger and reports the target as
/// not found.
#[sqlx::test]
async fn a_grant_on_a_missing_target_is_reported_as_not_found(pool: TestPool) {
    migrate(&pool).await;
    let w = seed_path_world(&pool).await;
    let mut transaction = Conn::begin(&pool).await;
    let missing = user_spec(&w.user, w.namespace(NamespaceId::new_random()), "describe");
    let err = insert_grants(&[missing], &mut transaction)
        .await
        .unwrap_err();
    assert!(
        matches!(err, ApplyGrantsStoreError::GrantTargetNotFound(_)),
        "{err:?}"
    );
}

/// Grants resolve to the object's path, byte for byte as the object stores it. MariaDB's trigger
/// overwrites a supplied path. Other grants get none.
#[sqlx::test]
async fn the_trigger_copies_the_path_of_the_granted_object(pool: TestPool) {
    migrate(&pool).await;
    let w = seed_path_world(&pool).await;
    w.grant(&pool).await;
    // On MariaDB, another namespace's path, and the right path in other letter case.
    let mut namespace_columns = vec![
        ("principal_type", Literal("role")),
        ("role_id", Id(*w.role)),
        ("resource_type", Literal("namespace")),
        ("privilege", Literal("describe")),
        ("warehouse_id", Id(*w.warehouse_id)),
        ("namespace_id", Id(*w.other)),
    ];
    if cfg!(lakekeeper_test_mariadb) {
        namespace_columns.push(("namespace_name", Path(&["HR", "salary"])));
    }
    try_insert_grant(&pool, &namespace_columns).await.unwrap();
    let mut tabular_columns = vec![
        ("principal_type", Literal("role")),
        ("role_id", Id(*w.role)),
        ("resource_type", Literal("tabular")),
        ("privilege", Literal("write")),
        ("warehouse_id", Id(*w.warehouse_id)),
        ("tabular_id", Id(*w.t)),
    ];
    if cfg!(lakekeeper_test_mariadb) {
        tabular_columns.push(("namespace_name", Path(&["hr", "SALARY"])));
    }
    try_insert_grant(&pool, &tabular_columns).await.unwrap();

    let hr_salary: &[&str] = &["HR", "salary"];
    assert_eq!(
        stored_paths(&pool).await,
        paths(&[
            (*w.hr_salary, hr_salary),
            (*w.t, hr_salary),
            (*w.t, hr_salary),
            (*w.t, hr_salary),
            (*w.other, &["Other"]),
        ])
    );

    let warehouse_grants: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM grant_assignment WHERE resource_type = 'warehouse'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(warehouse_grants, 1);
    #[cfg(not(lakekeeper_test_mariadb))]
    let with_path_query = "SELECT COUNT(*) FROM grant_assignment \
         WHERE resource_type = 'warehouse' AND (namespace_id IS NOT NULL OR tabular_id IS NOT NULL)";
    #[cfg(lakekeeper_test_mariadb)]
    let with_path_query = "SELECT COUNT(*) FROM grant_assignment \
         WHERE resource_type = 'warehouse' AND namespace_name IS NOT NULL";
    let with_path: i64 = sqlx::query_scalar(with_path_query)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(with_path, 0, "a warehouse grant carries no path");
}

/// Renames, also of the letter case alone, and table moves update the resolved path; deletes
/// remove the grants.
#[sqlx::test]
async fn the_copied_path_follows_renames_moves_and_deletes(pool: TestPool) {
    migrate(&pool).await;
    let w = seed_path_world(&pool).await;
    w.grant(&pool).await;
    let rename = async |path: &[&str]| {
        let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
            .await
            .unwrap();
        let destination = NamespaceIdent::from_strs(path).unwrap();
        Backend::move_namespace(
            w.warehouse_id,
            w.hr_salary,
            &destination,
            false,
            &mut transaction,
        )
        .await
        .unwrap();
        transaction.commit().await.unwrap();
    };

    rename(&["HR", "pay"]).await;
    let pay: &[&str] = &["HR", "pay"];
    let expected = paths(&[(*w.hr_salary, pay), (*w.t, pay), (*w.t, pay)]);
    assert_eq!(stored_paths(&pool).await, expected);

    rename(&["HR", "PAY"]).await;
    let upper: &[&str] = &["HR", "PAY"];
    let expected = paths(&[(*w.hr_salary, upper), (*w.t, upper), (*w.t, upper)]);
    assert_eq!(stored_paths(&pool).await, expected);

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let source = TableIdent::new(NamespaceIdent::from_strs(upper).unwrap(), "t".to_string());
    let destination = TableIdent::new(
        NamespaceIdent::from_strs(["Other"]).unwrap(),
        "t".to_string(),
    );
    rename_tabular(
        w.warehouse_id,
        w.t.into(),
        w.hr_salary,
        w.other,
        &source,
        &destination,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    let other: &[&str] = &["Other"];
    let expected = paths(&[(*w.hr_salary, upper), (*w.t, other), (*w.t, other)]);
    assert_eq!(stored_paths(&pool).await, expected);

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    drop_tabular(w.warehouse_id, w.t.into(), false, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(stored_paths(&pool).await, paths(&[(*w.hr_salary, upper)]));

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let flags = NamespaceDropFlags {
        force: false,
        purge: false,
        recursive: false,
    };
    drop_namespace_in(w.warehouse_id, w.hr_salary, flags, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(stored_paths(&pool).await, Vec::new());
}
