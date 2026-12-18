//! Grants through the catalog store, on every backend.

use iceberg::spec::{NestedField, PrimitiveType, Schema, Type};
use lakekeeper::{
    api::iceberg::v1::{PageToken, PaginationQuery},
    service::{
        ApplyGrantsStoreError, CatalogCreateRoleRequest, CatalogCreateTagDefinitionRequest,
        CatalogStore as _, OnRoleConflict, ProjectId, RoleId, RoleProviderId, RoleSourceId,
        TableId, TagDefinitionId, TagScope, TagValueSpec, ViewId, WriteTransaction,
        authn::UserId,
        authz::{GrantFilter, GrantResource, GrantSpec, UserOrRoleId},
    },
};
use lakekeeper_integration_tests::{
    Backend, Conn, TestPool, apply_grants, create_table_with_schema, create_tag_definition,
    delete_grants, delete_grants_for_user, initialize_warehouse, insert_grants, list_grants,
    list_grants_on_resources, migrate, seed_role_in, seed_user, soft_delete_tabular,
    tabular_namespace_id, test_state,
};
use uuid::Uuid;

pub(crate) fn role_spec(role_id: RoleId, resource: GrantResource, privilege: &str) -> GrantSpec {
    GrantSpec {
        principal: UserOrRoleId::Role(role_id),
        resource,
        privilege: privilege.to_string(),
    }
}

pub(crate) fn user_spec(user: &str, resource: GrantResource, privilege: &str) -> GrantSpec {
    GrantSpec {
        principal: UserOrRoleId::User(UserId::try_from(user).expect("valid user id")),
        resource,
        privilege: privilege.to_string(),
    }
}

fn simple_schema() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .expect("valid schema")
}

fn no_pagination() -> PaginationQuery {
    PaginationQuery::new(lakekeeper::api::iceberg::v1::PageToken::Empty, None)
}

// ─── schema constraints ───────────────────────────────────────────────────

// ─── apply / list ─────────────────────────────────────────────────────────

#[sqlx::test]
async fn exact_identity_grants_do_not_cross_trailing_space_users(pool: TestPool) {
    migrate(&pool).await;
    let alice = seed_user(&pool, "oidc~alice").await;
    let first = user_spec(&alice, GrantResource::Server, "admin");
    let second = user_spec("oidc~alice ", GrantResource::Server, "operator");
    let mut txn = Conn::begin(&pool).await;
    insert_grants(std::slice::from_ref(&first), &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let missing = list_grants(
        &GrantFilter::on(GrantResource::Server, Some(second.principal.clone())),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(missing.grants.len(), 0);
    assert_eq!(
        list_grants_on_resources(
            std::slice::from_ref(&second.principal),
            &[GrantResource::Server],
            &pool,
        )
        .await
        .unwrap(),
        Vec::new()
    );

    seed_user(&pool, "oidc~alice ").await;
    let mut txn = Conn::begin(&pool).await;
    insert_grants(std::slice::from_ref(&second), &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    for spec in [&first, &second] {
        assert_eq!(
            list_grants_on_resources(
                std::slice::from_ref(&spec.principal),
                &[GrantResource::Server],
                &pool,
            )
            .await
            .unwrap(),
            vec![spec.clone()]
        );
    }

    let mut txn = Conn::begin(&pool).await;
    let removed = delete_grants_for_user(&UserId::try_from("oidc~alice ").unwrap(), &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(removed, vec![second]);
    assert_eq!(
        list_grants_on_resources(
            std::slice::from_ref(&first.principal),
            &[GrantResource::Server],
            &pool,
        )
        .await
        .unwrap(),
        vec![first]
    );
}

#[sqlx::test]
async fn apply_reports_the_exact_delta_and_is_idempotent(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let spec = user_spec(&user, GrantResource::Server, "admin");

    let mut txn = Conn::begin(&pool).await;
    let applied = apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(applied.created, vec![spec.clone()]);
    assert_eq!(applied.removed, Vec::new());

    // Re-applying creates nothing.
    let mut txn = Conn::begin(&pool).await;
    let applied = apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(applied.created, Vec::new());

    // Revoking reports exactly what went away; revoking again reports nothing.
    let mut txn = Conn::begin(&pool).await;
    let applied = apply_grants(&[], std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap();
    assert_eq!(applied.removed, vec![spec.clone()]);
    let applied = apply_grants(&[], std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap();
    assert_eq!(applied.removed, Vec::new());
    txn.commit().await.unwrap();

    let grants = list_grants(
        &GrantFilter::on(GrantResource::Server, None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    assert_eq!(grants, Vec::new());
}

/// A server grant is the one level that populates no resource column, so its
/// round trip exercises a distinct read path from every other level.
#[sqlx::test]
async fn a_server_grant_round_trips_through_apply_and_list(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let spec = user_spec(&user, GrantResource::Server, "admin");

    let mut txn = Conn::begin(&pool).await;
    apply_grants(std::slice::from_ref(&spec), &[], &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let grants = list_grants(
        &GrantFilter::on(GrantResource::Server, None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].privilege, "admin");
    assert_eq!(grants[0].principal, spec.principal);
    assert_eq!(grants[0].resource, GrantResource::Server);
    assert!(grants[0].created_at.is_some());
}

#[sqlx::test]
async fn a_missing_user_is_named(pool: TestPool) {
    migrate(&pool).await;
    let spec = user_spec("oidc~ghost", GrantResource::Server, "admin");
    let mut txn = Conn::begin(&pool).await;
    let err = insert_grants(std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap_err();
    let ApplyGrantsStoreError::GrantUserNotFound(err) = err else {
        panic!("expected a missing-user error, got {err:?}");
    };
    assert_eq!(err.to_string(), "User `oidc~ghost` does not exist");
}

/// A grant row records only that its resource is *a* tabular; which kind it is
/// comes from the tabular itself. So a grant cannot disagree with the catalog about
/// a tabular's kind — the disagreement is inexpressible rather than rejected. The
/// same privilege on the same tabular is one row however it was addressed, and it
/// always reads back as the kind the tabular actually is.
#[sqlx::test]
async fn a_grant_on_a_tabular_takes_the_tabulars_own_kind(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

    let as_table = GrantResource::Table {
        warehouse_id,
        table_id,
    };
    // The same tabular, addressed as though it were a view.
    let as_view = GrantResource::View {
        warehouse_id,
        view_id: ViewId::from(*table_id),
    };

    // Granting on it as though it were a view is refused, not quietly retargeted.
    let mut txn = Conn::begin(&pool).await;
    let err = insert_grants(
        std::slice::from_ref(&user_spec(&user, as_view.clone(), "select")),
        &mut txn,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(err, ApplyGrantsStoreError::GrantTargetNotFound(_)),
        "expected a missing-target error, got {err:?}"
    );
    txn.rollback().await;

    let mut txn = Conn::begin(&pool).await;
    let created = insert_grants(
        std::slice::from_ref(&user_spec(&user, as_table.clone(), "select")),
        &mut txn,
    )
    .await
    .expect("granting on it as a table is accepted");
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].resource, as_table);
    txn.commit().await.unwrap();

    // Listed under the kind the tabular actually is.
    let page = list_grants(
        &GrantFilter::on(as_table.clone(), None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].resource, as_table);

    // And not under any other kind: asking for a view's grants must not return a
    // table's, even when the id matches.
    let page = list_grants(
        &GrantFilter::on(as_view.clone(), None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(page.grants, Vec::new());

    // Nor may revoking a view's grants remove a table's.
    let mut txn = Conn::begin(&pool).await;
    let removed = delete_grants(&[user_spec(&user, as_view, "select")], &mut txn)
        .await
        .unwrap();
    assert_eq!(removed, Vec::new());
    txn.commit().await.unwrap();

    let page = list_grants(
        &GrantFilter::on(as_table.clone(), None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
}

/// Revokes are issued one statement per distinct resource. A diff spanning two
/// resources must still remove exactly the grants it names.
#[sqlx::test]
async fn a_revoke_spanning_two_resources_removes_both(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

    let on_warehouse = user_spec(&user, GrantResource::Warehouse(warehouse_id), "modify");
    let on_table = user_spec(
        &user,
        GrantResource::Table {
            warehouse_id,
            table_id,
        },
        "select",
    );
    let on_server = user_spec(&user, GrantResource::Server, "admin");
    let all = vec![on_warehouse.clone(), on_table.clone(), on_server.clone()];

    let mut txn = Conn::begin(&pool).await;
    let created = insert_grants(&all, &mut txn).await.unwrap();
    assert_eq!(created.len(), 3);

    // Revoke two of the three in one call, across two different resources.
    let removed = delete_grants(&[on_warehouse.clone(), on_table.clone()], &mut txn)
        .await
        .unwrap();
    assert_eq!(removed.len(), 2);
    txn.commit().await.unwrap();

    let page = list_grants(
        &GrantFilter::on(GrantResource::Server, None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
    assert_eq!(page.grants[0].resource, GrantResource::Server);

    for resource in [
        GrantResource::Warehouse(warehouse_id),
        GrantResource::Table {
            warehouse_id,
            table_id,
        },
    ] {
        let page = list_grants(&GrantFilter::on(resource, None), no_pagination(), &pool)
            .await
            .unwrap();
        assert_eq!(page.grants, Vec::new());
    }
}

#[sqlx::test]
async fn a_diff_that_revokes_and_regrants_ends_granted(pool: TestPool) {
    migrate(&pool).await;
    // Deletes run before inserts, so the same privilege appearing on both sides
    // resolves to granted rather than revoked.
    let user = seed_user(&pool, "oidc~alice").await;
    let spec = user_spec(&user, GrantResource::Server, "admin");

    let mut txn = Conn::begin(&pool).await;
    insert_grants(std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap();
    let applied = apply_grants(
        std::slice::from_ref(&spec),
        std::slice::from_ref(&spec),
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(applied.removed, vec![spec.clone()]);
    assert_eq!(applied.created, vec![spec.clone()]);

    let grants = list_grants(
        &GrantFilter::on(GrantResource::Server, None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    assert_eq!(grants.len(), 1);
}

/// The evaluation-path fetch returns every grant the named principals hold on the
/// requested chain — one resource per level, server included explicitly — and
/// nothing else. Each level matches through its own OR-arm, so a decoy per level
/// is what proves none of them leaks: a mis-bound parameter surfaces as a
/// neighbour's grant rather than as an error. A second user and an ungranted role
/// pin the principal narrowing; the decoy resources pin the chain narrowing.
#[sqlx::test]
async fn the_evaluation_fetch_returns_exactly_the_requested_chain(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let decoy_project_id = ProjectId::new_random();
    let (decoy_project, decoy_warehouse) =
        initialize_warehouse(state.clone(), None, Some(&decoy_project_id), None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let other_user = seed_user(&pool, "oidc~bob").await;

    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;
    let (decoy_table, _) =
        create_table_with_schema(state.clone(), decoy_warehouse, simple_schema()).await;
    let namespace_id: Uuid = tabular_namespace_id(&pool, *table_id).await;
    let decoy_namespace: Uuid = tabular_namespace_id(&pool, *decoy_table).await;
    let tag = TagDefinitionId::new_random();
    let mut tag_txn = Conn::begin(&pool).await;
    create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(tag)
            .name("pii")
            .description(None)
            .scope(&[TagScope::Table])
            .value_spec(TagValueSpec::Marker)
            .build(),
        &mut tag_txn,
    )
    .await
    .expect("create tag definition");
    tag_txn.commit().await.unwrap();

    // Every level that can carry a grant inside this project, plus the server, which
    // belongs to no project but applies inside this one.
    let in_scope = vec![
        GrantResource::Server,
        GrantResource::Project((*project_id).clone()),
        GrantResource::Warehouse(warehouse_id),
        GrantResource::Namespace {
            warehouse_id,
            namespace_id: namespace_id.into(),
        },
        GrantResource::Table {
            warehouse_id,
            table_id,
        },
        GrantResource::Tag(tag),
    ];
    // The same shapes elsewhere: reachable only by an arm that ignores the
    // requested resource list.
    let out_of_scope = [
        GrantResource::Project((*decoy_project).clone()),
        GrantResource::Warehouse(decoy_warehouse),
        GrantResource::Namespace {
            warehouse_id: decoy_warehouse,
            namespace_id: decoy_namespace.into(),
        },
        GrantResource::Table {
            warehouse_id: decoy_warehouse,
            table_id: decoy_table,
        },
    ];

    let mut txn = Conn::begin(&pool).await;
    let specs: Vec<GrantSpec> = in_scope
        .iter()
        .chain(out_of_scope.iter())
        .map(|resource| user_spec(&user, resource.clone(), "select"))
        // Another principal holds the same grants; none may come back.
        .chain(
            in_scope
                .iter()
                .map(|resource| user_spec(&other_user, resource.clone(), "select")),
        )
        .collect();
    insert_grants(&specs, &mut txn).await.unwrap();
    txn.commit().await.unwrap();

    let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
    let mut fetched = list_grants_on_resources(&principals, &in_scope, &pool)
        .await
        .unwrap()
        .into_iter()
        .map(|spec| spec.resource)
        .collect::<Vec<_>>();
    fetched.sort_by_key(|resource| format!("{resource:?}"));
    let mut expected = in_scope.clone();
    expected.sort_by_key(|resource| format!("{resource:?}"));
    assert_eq!(fetched, expected);

    // A role the user does not hold contributes nothing; no principals or no
    // resources ask about nothing.
    let unheld = [UserOrRoleId::Role(RoleId::new_random())];
    assert_eq!(
        list_grants_on_resources(&unheld, &in_scope, &pool)
            .await
            .unwrap(),
        Vec::new()
    );
    assert_eq!(
        list_grants_on_resources(&[], &in_scope, &pool)
            .await
            .unwrap(),
        Vec::new()
    );
    assert_eq!(
        list_grants_on_resources(&principals, &[], &pool)
            .await
            .unwrap(),
        Vec::new()
    );
}

/// One read for several principals returns each grant under the principal that holds
/// it, so a caller may split the result by grantee.
#[sqlx::test]
async fn the_evaluation_fetch_attributes_each_grant_to_its_grantee(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, _warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~test-user-one").await;
    let role = RoleId::new_random();
    let mut role_txn = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_roles_impl(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role)
                .role_name("test-role-one")
                .description(None)
                .source_id(&RoleSourceId::new_from_role_id(role))
                .provider_id(&RoleProviderId::lakekeeper())
                .build(),
        ],
        OnRoleConflict::Fail,
        role_txn.transaction(),
    )
    .await
    .unwrap();
    role_txn.commit().await.unwrap();

    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        &[
            user_spec(&user, GrantResource::Server, "describe"),
            role_spec(
                role,
                GrantResource::Project((*project_id).clone()),
                "manage",
            ),
            role_spec(
                role,
                GrantResource::Project((*project_id).clone()),
                "describe",
            ),
        ],
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let user_id = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
    let role_id = UserOrRoleId::Role(role);
    let mut fetched: Vec<(String, String)> = list_grants_on_resources(
        &[user_id.clone(), role_id.clone()],
        &[
            GrantResource::Server,
            GrantResource::Project((*project_id).clone()),
        ],
        &pool,
    )
    .await
    .unwrap()
    .into_iter()
    .map(|spec| (format!("{:?}", spec.principal), spec.privilege))
    .collect();
    fetched.sort();
    let mut expected = vec![
        (format!("{user_id:?}"), "describe".to_string()),
        (format!("{role_id:?}"), "manage".to_string()),
        (format!("{role_id:?}"), "describe".to_string()),
    ];
    expected.sort();
    assert_eq!(fetched, expected);
}

/// The statement matches the warehouse-scoped arrays as a cross product, so a grant
/// on `(warehouse B, table X)` also matches a request naming `(A, X)` and `(B, Y)`.
/// `tabular`'s primary key is composite — the same id can exist in two warehouses —
/// so the echo must key on the full pair and drop the cross-match; a bare-id echo
/// would report the grant on a resource nobody holds it on.
/// The bound arrays are deduplicated one by one, so a warehouse array ends up shorter
/// than the id array beside it. They must stay independent `= ANY` sets: zipping them
/// positionally would drop every object after the first. Two namespaces and two tables
/// in one warehouse is the shape that shows it.
#[sqlx::test]
async fn the_evaluation_fetch_matches_every_object_in_one_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;

    let mut resources = Vec::new();
    for _ in 0..2 {
        let (table_id, _) =
            create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;
        let namespace_id: Uuid = tabular_namespace_id(&pool, *table_id).await;
        resources.push(GrantResource::Namespace {
            warehouse_id,
            namespace_id: namespace_id.into(),
        });
        resources.push(GrantResource::Table {
            warehouse_id,
            table_id,
        });
    }

    let mut txn = Conn::begin(&pool).await;
    let specs: Vec<GrantSpec> = resources
        .iter()
        .map(|resource| user_spec(&user, resource.clone(), "select"))
        .collect();
    insert_grants(&specs, &mut txn).await.unwrap();
    txn.commit().await.unwrap();

    let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
    let mut fetched: Vec<GrantResource> = list_grants_on_resources(&principals, &resources, &pool)
        .await
        .unwrap()
        .into_iter()
        .map(|grant| grant.resource)
        .collect();
    fetched.sort_by_key(|resource| format!("{resource:?}"));
    resources.sort_by_key(|resource| format!("{resource:?}"));
    assert_eq!(fetched, resources);
}

#[sqlx::test]
async fn a_cross_warehouse_id_match_is_dropped_not_echoed(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_a) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let other_project = ProjectId::new_random();
    let (_, warehouse_b) =
        initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_x, _) = create_table_with_schema(state.clone(), warehouse_b, simple_schema()).await;

    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        &[user_spec(
            &user,
            GrantResource::Table {
                warehouse_id: warehouse_b,
                table_id: table_x,
            },
            "select",
        )],
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // Neither requested resource carries the grant: `(A, X)` shares only the id,
    // `(B, Y)` only the warehouse — yet together they cross-match `(B, X)`.
    let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
    let resources = [
        GrantResource::Table {
            warehouse_id: warehouse_a,
            table_id: table_x,
        },
        GrantResource::Table {
            warehouse_id: warehouse_b,
            table_id: TableId::from(Uuid::now_v7()),
        },
    ];
    assert_eq!(
        list_grants_on_resources(&principals, &resources, &pool)
            .await
            .unwrap(),
        Vec::new()
    );
}

/// The namespace arm cross-matches the same way, and its echo map is separately
/// keyed code. `namespace_id` is globally unique today, so the cross-request can
/// only name a pair that does not exist — but the contract accepts arbitrary
/// resource lists, and the map keying is the only thing enforcing the tightening.
#[sqlx::test]
async fn a_cross_warehouse_namespace_match_is_dropped_not_echoed(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_a) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let other_project = ProjectId::new_random();
    let (_, warehouse_b) =
        initialize_warehouse(state.clone(), None, Some(&other_project), None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_in_b, _) =
        create_table_with_schema(state.clone(), warehouse_b, simple_schema()).await;
    let namespace_n: Uuid = tabular_namespace_id(&pool, *table_in_b).await;

    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        &[user_spec(
            &user,
            GrantResource::Namespace {
                warehouse_id: warehouse_b,
                namespace_id: namespace_n.into(),
            },
            "select",
        )],
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    // `(A, N)` shares only the id with the granted `(B, N)`, `(B, M)` only the
    // warehouse — yet together they cross-match it.
    let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
    let resources = [
        GrantResource::Namespace {
            warehouse_id: warehouse_a,
            namespace_id: namespace_n.into(),
        },
        GrantResource::Namespace {
            warehouse_id: warehouse_b,
            namespace_id: Uuid::now_v7().into(),
        },
    ];
    assert_eq!(
        list_grants_on_resources(&principals, &resources, &pool)
            .await
            .unwrap(),
        Vec::new()
    );
}

/// The evaluation fetch includes grants on soft-deleted tabulars — undrop needs its
/// authorization intact. A hygiene `deleted_at` filter added here would break that
/// silently, so the documented contract is pinned.
#[sqlx::test]
async fn the_evaluation_fetch_includes_grants_on_soft_deleted_tabulars(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

    let resource = GrantResource::Table {
        warehouse_id,
        table_id,
    };
    let spec = user_spec(&user, resource.clone(), "select");
    let mut txn = Conn::begin(&pool).await;
    insert_grants(std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();

    soft_delete_tabular(&pool, *table_id).await;

    let principals = [UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap())];
    assert_eq!(
        list_grants_on_resources(&principals, &[resource], &pool)
            .await
            .unwrap(),
        vec![spec]
    );
}

/// A principal's own grants and their roles' grants arrive in one fetch: the caller
/// passes the effective set and the two arms of the principal predicate — which read
/// different columns — must both contribute.
#[sqlx::test]
async fn the_evaluation_fetch_unions_a_users_grants_with_their_roles(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let role_id = seed_role_in(&pool, &project_id, "analysts").await;
    let unheld_role = seed_role_in(&pool, &project_id, "auditors").await;

    let user_grant = GrantResource::Warehouse(warehouse_id);
    let role_grant = GrantResource::Project((*project_id).clone());
    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        &[
            user_spec(&user, user_grant.clone(), "select"),
            role_spec(role_id, role_grant.clone(), "select"),
            // Held by a role outside the effective set, on a requested resource.
            role_spec(unheld_role, role_grant.clone(), "manage"),
        ],
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let principals = [
        UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap()),
        UserOrRoleId::Role(role_id),
    ];
    // The unheld role's grant is on a requested resource, so its exclusion is
    // attributable to the principal narrowing alone.
    let resources = [
        GrantResource::Server,
        user_grant.clone(),
        role_grant.clone(),
    ];
    let mut fetched = list_grants_on_resources(&principals, &resources, &pool)
        .await
        .unwrap()
        .into_iter()
        .map(|spec| spec.resource)
        .collect::<Vec<_>>();
    fetched.sort_by_key(|resource| format!("{resource:?}"));
    let mut expected = vec![user_grant, role_grant];
    expected.sort_by_key(|resource| format!("{resource:?}"));
    assert_eq!(fetched, expected);
}

/// A resource listing narrowed to one principal must return that principal's rows
/// and nothing else — including for a role, whose id lives in a different column.
/// The two narrowing parameters sit between the resource columns and the keyset in
/// the statement, so a mis-numbered bind would show up here as rows from the wrong
/// principal rather than as an error.
#[sqlx::test]
async fn resource_listing_narrows_to_one_principal(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, _) = initialize_warehouse(state, None, None, None, true).await;
    let project = GrantResource::Project((*project_id).clone());
    let alice = seed_user(&pool, "oidc~alice").await;
    let bob = seed_user(&pool, "oidc~bob").await;
    let role_id = seed_role_in(&pool, &project_id, "narrowed").await;

    let mut txn = Conn::begin(&pool).await;
    let specs = vec![
        user_spec(&alice, project.clone(), "admin"),
        user_spec(&bob, project.clone(), "operator"),
        role_spec(role_id, project.clone(), "operator"),
    ];
    insert_grants(&specs, &mut txn).await.unwrap();
    txn.commit().await.unwrap();

    let listed = |principal: Option<UserOrRoleId>| {
        let pool = pool.clone();
        let project = project.clone();
        async move {
            let page = list_grants(&GrantFilter::on(project, principal), no_pagination(), &pool)
                .await
                .unwrap();
            page.grants
                .into_iter()
                .map(|g| (g.principal, g.privilege))
                .collect::<Vec<_>>()
        }
    };

    let alice_principal = UserOrRoleId::User(UserId::try_from(alice.as_str()).unwrap());
    assert_eq!(
        listed(Some(alice_principal.clone())).await,
        vec![(alice_principal, "admin".to_string())]
    );
    let role_principal = UserOrRoleId::Role(role_id);
    assert_eq!(
        listed(Some(role_principal.clone())).await,
        vec![(role_principal, "operator".to_string())]
    );
    assert_eq!(listed(None).await.len(), 3);
}

/// A principal-scoped listing must resolve each grant's project through the
/// resource it names. Grants on warehouses, projects and tag definitions each
/// take a different join, so a listing that only joined warehouses would
/// silently drop the other two.
#[sqlx::test]
async fn principal_listing_covers_every_project_scoped_resource(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;

    let tag_definition_id = TagDefinitionId::new_random();
    let mut txn = Conn::begin(&pool).await;
    create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(tag_definition_id)
            .name("pii")
            .description(None)
            .scope(&[TagScope::Table])
            .value_spec(TagValueSpec::Marker)
            .build(),
        &mut txn,
    )
    .await
    .expect("create tag definition");

    // A second principal, so the project-wide filter cannot pass by returning the
    // same set as the principal-scoped one — the only variant that distinguishes
    // them has no endpoint, so this test is its whole coverage.
    let other = seed_user(&pool, "oidc~bob").await;

    let specs = vec![
        user_spec(&user, GrantResource::Warehouse(warehouse_id), "select"),
        user_spec(
            &user,
            GrantResource::Project((*project_id).clone()),
            "create_warehouse",
        ),
        user_spec(&user, GrantResource::Tag(tag_definition_id), "apply"),
        // Server grants have no project, so they are out of scope by design.
        user_spec(&user, GrantResource::Server, "admin"),
        user_spec(&other, GrantResource::Warehouse(warehouse_id), "modify"),
    ];
    insert_grants(&specs, &mut txn).await.unwrap();
    txn.commit().await.unwrap();

    let principal = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
    let page = list_grants(
        &GrantFilter::ByPrincipal {
            principal: principal.clone(),
            project_id: (*project_id).clone(),
        },
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();

    let mut listed: Vec<_> = page.grants.iter().map(|g| g.privilege.clone()).collect();
    listed.sort();
    assert_eq!(listed, vec!["apply", "create_warehouse", "select"]);

    // Every grant in the project, regardless of principal: alice's three plus
    // bob's one, and still no server grant.
    let page = list_grants(
        &GrantFilter::ByProject((*project_id).clone()),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    let mut listed: Vec<_> = page.grants.iter().map(|g| g.privilege.clone()).collect();
    listed.sort();
    assert_eq!(
        listed,
        vec!["apply", "create_warehouse", "modify", "select"]
    );
}

/// A soft-deleted table still has its row, so its grants survive for undrop.
/// They must not surface in a principal's access list while the table is in the
/// trash.
#[sqlx::test]
async fn principal_listing_hides_grants_on_soft_deleted_tables(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

    let spec = user_spec(
        &user,
        GrantResource::Table {
            warehouse_id,
            table_id,
        },
        "select",
    );
    let mut txn = Conn::begin(&pool).await;
    insert_grants(std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();

    let principal = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
    let filter = GrantFilter::ByPrincipal {
        principal,
        project_id: (*project_id).clone(),
    };
    let page = list_grants(&filter, no_pagination(), &pool).await.unwrap();
    assert_eq!(page.grants.len(), 1);

    // Soft-delete the table; the grant row stays but must drop out of the listing.
    soft_delete_tabular(&pool, *table_id).await;

    let page = list_grants(&filter, no_pagination(), &pool).await.unwrap();
    assert_eq!(page.grants, Vec::new());

    // The resource-scoped listing still shows it: the grant is intact and undrop
    // must be able to restore a table with its grants.
    let page = list_grants(
        &GrantFilter::on(
            GrantResource::Table {
                warehouse_id,
                table_id,
            },
            None,
        ),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(page.grants.len(), 1);
}

#[sqlx::test]
async fn listing_paginates_on_a_stable_keyset(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let specs: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|privilege| user_spec(&user, GrantResource::Server, privilege))
        .collect();
    let mut txn = Conn::begin(&pool).await;
    insert_grants(&specs, &mut txn).await.unwrap();
    txn.commit().await.unwrap();

    let mut seen = Vec::new();
    let mut token = PageToken::Empty;
    for _ in 0..5 {
        let page = list_grants(
            &GrantFilter::on(GrantResource::Server, None),
            PaginationQuery::new(token, Some(2)),
            &pool,
        )
        .await
        .unwrap();
        seen.extend(page.grants.iter().map(|g| g.privilege.clone()));
        match page.next_page_token {
            Some(t) if page.grants.len() == 2 => token = PageToken::Present(t),
            _ => break,
        }
    }
    // Exactly the three rows, each once: a keyset that fails to advance would
    // repeat a page instead.
    seen.sort();
    assert_eq!(seen, vec!["a", "b", "c"]);
}

#[sqlx::test]
async fn deleting_a_user_removes_their_grants(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let other = seed_user(&pool, "oidc~bob").await;
    let user_id = UserId::try_from(user.as_str()).unwrap();
    let specs = vec![
        user_spec(&user, GrantResource::Server, "admin"),
        user_spec(&other, GrantResource::Server, "admin"),
    ];

    let mut txn = Conn::begin(&pool).await;
    insert_grants(&specs, &mut txn).await.unwrap();
    let removed = delete_grants_for_user(&user_id, &mut txn).await.unwrap();
    txn.commit().await.unwrap();
    assert_eq!(removed, vec![specs[0].clone()]);

    let grants = list_grants(
        &GrantFilter::on(GrantResource::Server, None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].principal, specs[1].principal);
}

/// Revoking one privilege of a principal keeps its other privileges and another principal's
/// same privilege on the resource.
#[sqlx::test]
async fn a_revoke_of_one_privilege_keeps_the_rest(pool: TestPool) {
    migrate(&pool).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let other = seed_user(&pool, "oidc~bob").await;
    let resource = GrantResource::Server;

    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        &[
            user_spec(&user, resource.clone(), "select"),
            user_spec(&user, resource.clone(), "update"),
            user_spec(&other, resource.clone(), "select"),
        ],
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let mut txn = Conn::begin(&pool).await;
    let removed = delete_grants(&[user_spec(&user, resource.clone(), "select")], &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(removed, vec![user_spec(&user, resource.clone(), "select")]);

    let grants = list_grants(
        &GrantFilter::on(resource.clone(), None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    let alice = UserId::try_from(user.as_str()).unwrap();
    let bob = UserId::try_from(other.as_str()).unwrap();
    let expected = [
        (
            UserOrRoleId::User(alice),
            resource.clone(),
            "update".to_string(),
        ),
        (
            UserOrRoleId::User(bob),
            resource.clone(),
            "select".to_string(),
        ),
    ];
    let remaining: Vec<(UserOrRoleId, GrantResource, String)> = grants
        .iter()
        .map(|grant| {
            (
                grant.principal.clone(),
                grant.resource.clone(),
                grant.privilege.clone(),
            )
        })
        .collect();
    assert_eq!(remaining.len(), expected.len());
    for want in expected {
        assert!(remaining.contains(&want), "missing {want:?}");
    }
}

/// Naming a tabular lists exactly its grants even when the warehouse holds other tabulars.
#[sqlx::test]
async fn listing_a_tabulars_grants_stays_on_that_tabular(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;
    create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

    let resource = GrantResource::Table {
        warehouse_id,
        table_id,
    };
    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        std::slice::from_ref(&user_spec(&user, resource.clone(), "select")),
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let grants = list_grants(
        &GrantFilter::on(resource.clone(), None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].resource, resource);
}

/// Deleting a user returns each of their grants once, on the tabular it names.
#[sqlx::test]
async fn deleting_a_user_with_a_tabular_grant_reports_it_once(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let (table_id, _) =
        create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;
    create_table_with_schema(state.clone(), warehouse_id, simple_schema()).await;

    let spec = user_spec(
        &user,
        GrantResource::Table {
            warehouse_id,
            table_id,
        },
        "select",
    );
    let mut txn = Conn::begin(&pool).await;
    insert_grants(std::slice::from_ref(&spec), &mut txn)
        .await
        .unwrap();
    let removed = delete_grants_for_user(&UserId::try_from(user.as_str()).unwrap(), &mut txn)
        .await
        .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(removed, vec![spec]);
}

/// Naming a tag lists exactly its grants even when the project holds other tag grants.
#[sqlx::test]
async fn listing_a_tags_grants_stays_on_that_tag(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, _) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let user = seed_user(&pool, "oidc~alice").await;
    let first = TagDefinitionId::new_random();
    let second = TagDefinitionId::new_random();
    for (tag, name) in [(first, "pii"), (second, "internal")] {
        let mut txn = Conn::begin(&pool).await;
        create_tag_definition(
            &project_id,
            CatalogCreateTagDefinitionRequest::builder()
                .tag_definition_id(tag)
                .name(name)
                .description(None)
                .scope(&[TagScope::Table])
                .value_spec(TagValueSpec::Marker)
                .build(),
            &mut txn,
        )
        .await
        .unwrap();
        txn.commit().await.unwrap();
    }

    let mut txn = Conn::begin(&pool).await;
    insert_grants(
        &[
            user_spec(&user, GrantResource::Tag(first), "select"),
            user_spec(&user, GrantResource::Tag(second), "select"),
        ],
        &mut txn,
    )
    .await
    .unwrap();
    txn.commit().await.unwrap();

    let grants = list_grants(
        &GrantFilter::on(GrantResource::Tag(first), None),
        no_pagination(),
        &pool,
    )
    .await
    .unwrap()
    .grants;
    assert_eq!(grants.len(), 1);
    assert_eq!(grants[0].resource, GrantResource::Tag(first));
}
