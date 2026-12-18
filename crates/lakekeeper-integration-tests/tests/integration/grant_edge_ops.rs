//! Grants on every kind of tabular, subtrees of missing roots and page tokens of the other
//! listing, on every backend.

use std::collections::HashMap;

use iceberg::NamespaceIdent;
use lakekeeper::{
    api::iceberg::v1::{PageToken, PaginationQuery},
    service::{
        CatalogStore as _, GenericTableCreation, GenericTableFormat, GenericTableId, NamespaceId,
        ViewId, WriteTransaction,
        authn::UserId,
        authz::{GrantFilter, GrantResource, SubtreeGrantFilter, SubtreeGrantRoot, UserOrRoleId},
    },
};
use lakekeeper_integration_tests::{
    Backend, Conn, TestPool, create_generic_table_in, create_view_in, initialize_namespace,
    initialize_table, initialize_warehouse, insert_grants, list_grants, list_grants_on_resources,
    migrate, seed_user, test_state, view_request,
};
use lakekeeper_io::Location;
use uuid::Uuid;

use crate::grant_store_ops::user_spec;

/// A grant on a table, a view and a generic table comes back as a grant on that kind.
#[sqlx::test]
async fn grants_on_every_kind_of_tabular_come_back_as_that_kind(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("t".to_string()),
    )
    .await;

    let view_id = Uuid::now_v7();
    let location: Location = "s3://bkt/view".parse().unwrap();
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    create_view_in(
        warehouse_id,
        namespace_id,
        &"s3://bkt/view/metadata/v1.json".parse().unwrap(),
        &mut transaction,
        "v",
        &view_request(Some(view_id), &location),
    )
    .await
    .unwrap();
    let generic_table_id = GenericTableId::from(Uuid::now_v7());
    create_generic_table_in(
        GenericTableCreation {
            generic_table_id,
            namespace_id,
            warehouse_id,
            name: "g".to_string(),
            format: GenericTableFormat::Unknown("lance".to_string()),
            location: "s3://bkt/generic".parse().unwrap(),
            doc: None,
            schema: None,
            statistics: None,
            properties: HashMap::new(),
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let user = seed_user(&pool, "oidc~u").await;
    let resources = [
        GrantResource::Table {
            warehouse_id,
            table_id: table.table_id,
        },
        GrantResource::View {
            warehouse_id,
            view_id: ViewId::from(view_id),
        },
        GrantResource::GenericTable {
            warehouse_id,
            generic_table_id,
        },
    ];
    let mut conn = Conn::begin(&pool).await;
    let specs: Vec<_> = resources
        .iter()
        .map(|resource| user_spec(&user, resource.clone(), "describe"))
        .collect();
    insert_grants(&specs, &mut conn).await.unwrap();
    conn.commit().await.unwrap();

    let principal = UserOrRoleId::User(UserId::try_from(user.as_str()).unwrap());
    let mut listed: Vec<String> =
        list_grants_on_resources(std::slice::from_ref(&principal), &resources, &pool)
            .await
            .unwrap()
            .into_iter()
            .map(|spec| format!("{:?}", spec.resource))
            .collect();
    let mut expected: Vec<String> = resources.iter().map(|r| format!("{r:?}")).collect();
    listed.sort();
    expected.sort();
    assert_eq!(listed, expected);
}

/// A subtree under a namespace that does not exist is empty and counts no namespaces.
#[sqlx::test]
async fn the_subtree_of_a_missing_namespace_is_empty(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let missing = NamespaceId::new_random();

    let count = Backend::count_subtree_namespaces_impl(warehouse_id, missing, state.clone())
        .await
        .unwrap();
    let page = Backend::list_grants_in_subtree_impl(
        SubtreeGrantRoot::Namespace {
            warehouse_id,
            namespace_id: missing,
        },
        &SubtreeGrantFilter::default(),
        PaginationQuery::empty(),
        state,
    )
    .await
    .unwrap();

    assert_eq!(count, 0);
    assert!(page.grants.is_empty());
}

/// A page token of the plain listing is refused by the subtree listing, and the other way
/// round.
#[sqlx::test]
async fn page_tokens_of_the_other_listing_are_refused(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let user = seed_user(&pool, "oidc~u").await;
    let resource = GrantResource::Namespace {
        warehouse_id,
        namespace_id,
    };
    let mut conn = Conn::begin(&pool).await;
    insert_grants(
        &[
            user_spec(&user, resource.clone(), "describe"),
            user_spec(&user, resource.clone(), "create"),
        ],
        &mut conn,
    )
    .await
    .unwrap();
    conn.commit().await.unwrap();

    let one = || PaginationQuery::new(PageToken::Empty, Some(1));
    let plain = list_grants(&GrantFilter::on(resource, None), one(), &pool)
        .await
        .unwrap();
    let plain_token = plain.next_page_token.expect("a second page");
    let root = SubtreeGrantRoot::Namespace {
        warehouse_id,
        namespace_id,
    };
    let subtree = Backend::list_grants_in_subtree_impl(
        root,
        &SubtreeGrantFilter::default(),
        one(),
        state.clone(),
    )
    .await
    .unwrap();
    let subtree_token = subtree.next_page_token.expect("a second page");

    let err = Backend::list_grants_in_subtree_impl(
        root,
        &SubtreeGrantFilter::default(),
        PaginationQuery::new(PageToken::Present(plain_token), Some(1)),
        state.clone(),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            lakekeeper::service::ListGrantsStoreError::InvalidPaginationToken(_)
        ),
        "{err:?}"
    );

    let resource = GrantResource::Namespace {
        warehouse_id,
        namespace_id,
    };
    let err = list_grants(
        &GrantFilter::on(resource, None),
        PaginationQuery::new(PageToken::Present(subtree_token), Some(1)),
        &pool,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(
            err,
            lakekeeper::service::ListGrantsStoreError::InvalidPaginationToken(_)
        ),
        "{err:?}"
    );
}
