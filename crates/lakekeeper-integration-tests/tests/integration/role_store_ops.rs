//! Role store behavior, on every backend.

use std::sync::Arc;

use lakekeeper::{
    ProjectId,
    api::{
        iceberg::v1::{PageToken, PaginationQuery},
        management::v1::role::UpdateRoleSourceSystemRequest,
    },
    service::{
        CatalogCreateRoleRequest, CatalogListRolesByIdFilter, CatalogRoleOps, CatalogStore as _,
        CreateRoleError, OnRoleConflict, Role, RoleId, RoleIdent, RoleProviderId, RoleSourceId,
        SYSTEM_ROLE_PROVIDER_ID, UpdateRoleError, WriteTransaction, role_cache::ROLE_CACHE,
    },
};
use lakekeeper_integration_tests::{
    Backend, TestPool, create_roles, delete_roles, list_roles, list_roles_by_idents_in_projects,
    migrate, search_role, test_state, update_role, update_role_source_system,
};

#[sqlx::test]
async fn exact_identity_role_sources_create_and_resolve_distinct_roles(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = super::role_assignment_store_ops::make_project(&state).await;
    let provider: RoleProviderId = "ldap".parse().unwrap();
    let admin: RoleSourceId = "admin".parse().unwrap();
    let spaced_admin: RoleSourceId = "admin ".parse().unwrap();
    assert_ne!(admin, spaced_admin);
    assert_eq!(spaced_admin.as_str(), "admin ");
    let admin_ident = RoleIdent::new_unchecked("ldap", "admin");
    let spaced_ident = RoleIdent::new_unchecked("ldap", "admin ");
    let admin_id = RoleId::new_random();
    let spaced_id = RoleId::new_random();
    assert_ne!(admin_id, spaced_id);
    let created = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(admin_id)
                .role_name("Privileged Administrators")
                .source_id(&admin)
                .provider_id(&provider)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].id(), admin_id);
    assert_eq!(created[0].ident(), &admin_ident);
    assert!(
        list_roles_by_idents_in_projects(&[&project_id], &[&spaced_ident], &pool)
            .await
            .unwrap()
            .is_empty()
    );
    let created = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(spaced_id)
                .role_name("Unprivileged External Group")
                .source_id(&spaced_admin)
                .provider_id(&provider)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].id(), spaced_id);
    assert_eq!(created[0].ident(), &spaced_ident);
    for (ident, expected_id, expected_name) in [
        (&admin_ident, admin_id, "Privileged Administrators"),
        (&spaced_ident, spaced_id, "Unprivileged External Group"),
    ] {
        let found = list_roles_by_idents_in_projects(&[&project_id], &[ident], &pool)
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id(), expected_id);
        assert_eq!(found[0].ident(), ident);
        assert_eq!(found[0].name, expected_name);
    }
    let both =
        list_roles_by_idents_in_projects(&[&project_id], &[&admin_ident, &spaced_ident], &pool)
            .await
            .unwrap();
    assert_eq!(both.len(), 2);
    let renamed = update_role(
        &project_id,
        spaced_id,
        "Renamed External Group",
        None,
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(renamed.id(), spaced_id);
    assert_eq!(renamed.ident(), &spaced_ident);
    let deleted = delete_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[spaced_id]))
            .build(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(deleted, vec![spaced_id]);
    let survivor =
        list_roles_by_idents_in_projects(&[&project_id], &[&admin_ident, &spaced_ident], &pool)
            .await
            .unwrap();
    assert_eq!(survivor.len(), 1);
    assert_eq!(survivor[0].id(), admin_id);
    assert_eq!(survivor[0].ident(), &admin_ident);
    assert_eq!(survivor[0].name, "Privileged Administrators");
}

#[sqlx::test]
async fn test_create_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role_id = RoleId::new_random();
    let role_name = "Role 1";

    let source_id = RoleSourceId::new_from_role_id(role_id);
    let provider_id = RoleProviderId::lakekeeper();
    let err = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CreateRoleError::ProjectIdNotFoundError(_)));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let source_id: RoleSourceId = "source-id".parse().unwrap();
    let provider_id = RoleProviderId::lakekeeper();
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    let role = &roles[0];

    assert_eq!(role.name, "Role 1");
    assert_eq!(role.description, Some("Role 1 description".to_string()));
    assert_eq!(&*role.project_id, &project_id);
    assert_eq!(role.source_id(), &source_id);

    // Duplicate name yields conflict (case-insensitive) (409)
    let new_role_id = RoleId::new_random();
    let new_source_id = RoleSourceId::new_from_role_id(new_role_id);
    let err = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(new_role_id)
                .role_name(&role_name.to_lowercase())
                .description(Some("Role 1 description"))
                .source_id(&new_source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CreateRoleError::RoleNameAlreadyExists(_)));
}

#[sqlx::test]
async fn test_rename_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role_id = RoleId::new_random();
    let role_name = "Role 1";

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let source_id = RoleSourceId::new_from_role_id(role_id);
    let provider_id = RoleProviderId::lakekeeper();
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    let role = &roles[0];

    assert_eq!(role.name, "Role 1");
    assert_eq!(role.description, Some("Role 1 description".to_string()));
    assert_eq!(&*role.project_id, &project_id);
    assert_eq!(role.source_id().as_str(), role_id.to_string());

    let updated_role = update_role(
        &project_id,
        role_id,
        "Role 2",
        Some("Role 2 description"),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(updated_role.name, "Role 2");
    assert_eq!(
        updated_role.description,
        Some("Role 2 description".to_string())
    );
    assert_eq!(&*updated_role.project_id, &project_id);
}

#[sqlx::test]
async fn test_rename_role_conflicts(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role_id = RoleId::new_random();
    let role_name = "Role 1";
    let role_name_2 = "Role 2";

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let source_id: RoleSourceId = "source-id".parse().unwrap();
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    let source_id_2: RoleSourceId = "source-id-2".parse().unwrap();
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name(role_name_2)
                .description(Some("Role 2 description"))
                .source_id(&source_id_2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    let role = &roles[0];

    assert_eq!(role.name, "Role 2");
    assert_eq!(role.description, Some("Role 2 description".to_string()));
    assert_eq!(&*role.project_id, &project_id);

    let err = update_role(
        &project_id,
        role_id,
        role_name_2,
        Some("Role 2 description"),
        &pool,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, UpdateRoleError::RoleNameAlreadyExists(_)));
}

#[sqlx::test]
async fn test_set_role_source_system(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role_id = RoleId::new_random();
    let role_name = "Role 1";

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let source_id = RoleSourceId::new_from_role_id(role_id);
    let provider_id = RoleProviderId::lakekeeper();
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    let role = &roles[0];

    assert_eq!(role.name, "Role 1");
    assert_eq!(role.description, Some("Role 1 description".to_string()));
    assert_eq!(&*role.project_id, &project_id);
    assert_eq!(role.source_id().as_str(), role_id.to_string());

    let external_source_id: RoleSourceId = "external-2".parse().unwrap();
    let external_provider_id: RoleProviderId = "external".parse().unwrap();
    let updated_role = update_role_source_system(
        &project_id,
        role_id,
        &UpdateRoleSourceSystemRequest {
            source_id: external_source_id.clone(),
            provider_id: external_provider_id.clone(),
        },
        &pool,
    )
    .await
    .unwrap();
    let updated_role = updated_role.role;
    assert_eq!(updated_role.name, "Role 1");
    assert_eq!(
        updated_role.description,
        Some("Role 1 description".to_string())
    );
    assert_eq!(&*updated_role.project_id, &project_id);
    assert_eq!(updated_role.source_id(), &external_source_id);

    // Create new role with same external id yields conflict
    let new_role_id = RoleId::new_random();
    let err = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(new_role_id)
                .role_name("Role 2")
                .description(Some("Role 2 description"))
                .source_id(&external_source_id)
                .provider_id(&external_provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CreateRoleError::RoleSourceIdConflict(_)));

    // Create a new role with different external id and set to existing external id yields conflict
    let another_role_id = RoleId::new_random();
    let another_source_id: RoleSourceId = "external-3".parse().unwrap();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(another_role_id)
                .role_name("Role 3")
                .description(Some("Role 3 description"))
                .source_id(&another_source_id)
                .provider_id(&external_provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    let err = update_role_source_system(
        &project_id,
        another_role_id,
        &UpdateRoleSourceSystemRequest {
            source_id: external_source_id.clone(),
            provider_id: external_provider_id.clone(),
        },
        &pool,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, UpdateRoleError::RoleSourceIdConflict(_)));
}

#[sqlx::test]
async fn test_list_roles(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project1_id = ProjectId::new_random();
    let project2_id = ProjectId::new_random();

    let role1_id = RoleId::new_random();
    let role2_id = RoleId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    Backend::create_project(
        &project1_id,
        format!("Project {project1_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    Backend::create_project(
        &project2_id,
        format!("Project {project2_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let source1 = RoleSourceId::new_from_role_id(role1_id);
    let source2 = RoleSourceId::new_from_role_id(role2_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project1_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role1_id)
                .role_name("Role 1")
                .description(None)
                .source_id(&source1)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    create_roles(
        &project2_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role2_id)
                .role_name("Role 2")
                .description(Some("Role 2 description"))
                .source_id(&source2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // Exclude catalog-managed system roles seeded by create_project.
    let lakekeeper = RoleProviderId::lakekeeper();

    let roles = list_roles(
        Some(&project1_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&lakekeeper]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(roles.roles.len(), 1);

    let roles = list_roles(
        Some(&project2_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&lakekeeper]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].id, role2_id);
}

#[sqlx::test]
async fn test_list_roles_across_all_projects(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project1_id = ProjectId::new_random();
    let project2_id = ProjectId::new_random();
    let project3_id = ProjectId::new_random();

    let role1_id = RoleId::new_random();
    let role2_id = RoleId::new_random();
    let role3_id = RoleId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    Backend::create_project(
        &project1_id,
        format!("Project {project1_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    Backend::create_project(
        &project2_id,
        format!("Project {project2_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    Backend::create_project(
        &project3_id,
        format!("Project {project3_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    // Create roles in multiple projects
    let source1 = RoleSourceId::new_from_role_id(role1_id);
    let source2 = RoleSourceId::new_from_role_id(role2_id);
    let source3 = RoleSourceId::new_from_role_id(role3_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project1_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role1_id)
                .role_name("Role 1")
                .description(Some("Role in project 1"))
                .source_id(&source1)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    create_roles(
        &project2_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role2_id)
                .role_name("Role 2")
                .description(Some("Role in project 2"))
                .source_id(&source2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    create_roles(
        &project3_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role3_id)
                .role_name("Role 3")
                .description(Some("Role in project 3"))
                .source_id(&source3)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // List all customer roles across all projects with project_id = None.
    // Filter to lakekeeper provider to exclude the system roles seeded
    // by create_project.
    let lakekeeper = RoleProviderId::lakekeeper();
    let roles = list_roles(
        None,
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&lakekeeper]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    // Should return all 3 customer roles
    assert_eq!(roles.roles.len(), 3);
    let role_ids: Vec<RoleId> = roles.roles.iter().map(|r| r.id).collect();
    assert!(role_ids.contains(&role1_id));
    assert!(role_ids.contains(&role2_id));
    assert!(role_ids.contains(&role3_id));

    // Verify that filtering by role_ids works across projects
    let roles = list_roles(
        None,
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[role1_id, role3_id]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 2);
    let role_ids: Vec<RoleId> = roles.roles.iter().map(|r| r.id).collect();
    assert!(role_ids.contains(&role1_id));
    assert!(role_ids.contains(&role3_id));
    assert!(!role_ids.contains(&role2_id));
}

#[sqlx::test]
async fn test_paginate_roles(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project1_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();

    Backend::create_project(
        &project1_id,
        format!("Project {project1_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let provider_id = RoleProviderId::lakekeeper();
    for i in 0..10 {
        let role_id_i = RoleId::new_random();
        let source_id_i = RoleSourceId::new_from_role_id(role_id_i);
        create_roles(
            &project1_id,
            vec![
                CatalogCreateRoleRequest::builder()
                    .role_id(role_id_i)
                    .role_name(&format!("Role-{i}"))
                    .description(Some(&format!("Role-{i} description")))
                    .source_id(&source_id_i)
                    .provider_id(&provider_id)
                    .build(),
            ],
            OnRoleConflict::Fail,
            &pool,
        )
        .await
        .unwrap();
    }

    // Pagination order-dependent: filter to lakekeeper provider so the
    // system roles seeded by create_project don't pollute the page order.
    let lakekeeper = RoleProviderId::lakekeeper();
    let lakekeeper_ref = &lakekeeper;
    let provider_ids: [&RoleProviderId; 1] = [lakekeeper_ref];

    let roles = list_roles(
        Some(&project1_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&provider_ids))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(roles.roles.len(), 10);

    let roles = list_roles(
        Some(&project1_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&provider_ids))
            .build(),
        PaginationQuery {
            page_size: Some(5),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 5);

    for (idx, r) in roles.roles.iter().enumerate() {
        assert_eq!(r.name, format!("Role-{idx}"));
    }

    let roles = list_roles(
        Some(&project1_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&provider_ids))
            .build(),
        PaginationQuery {
            page_size: Some(5),
            page_token: roles.next_page_token.into(),
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 5);
    for (idx, r) in roles.roles.iter().enumerate() {
        assert_eq!(r.name, format!("Role-{}", idx + 5));
    }

    let roles = list_roles(
        Some(&project1_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&provider_ids))
            .build(),
        PaginationQuery {
            page_size: Some(5),
            page_token: roles.next_page_token.into(),
        },
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(roles.roles.len(), 0);
    assert!(roles.next_page_token.is_none());
}

#[sqlx::test]
async fn test_delete_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role_id = RoleId::new_random();
    let role_name = "Role 1";

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let source_id = RoleSourceId::new_from_role_id(role_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    delete_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[role_id]))
            .build(),
        &pool,
    )
    .await
    .unwrap();

    let lakekeeper = RoleProviderId::lakekeeper();
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&lakekeeper]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 0);
}
#[sqlx::test]
async fn test_delete_roles_by_id(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Create roles with different IDs
    let role1_id = RoleId::new_random();
    let role2_id = RoleId::new_random();
    let source_id_1 = RoleSourceId::new_from_role_id(role1_id);
    let source_id_2 = RoleSourceId::new_from_role_id(role2_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role1_id)
                .role_name("Role 1")
                .source_id(&source_id_1)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role2_id)
                .role_name("Role 2")
                .source_id(&source_id_2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // Delete role 1 by ID
    let deleted = delete_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[role1_id]))
            .build(),
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0], role1_id);

    // Verify only role 2 remains among customer (lakekeeper) roles
    let lakekeeper = RoleProviderId::lakekeeper();
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&lakekeeper]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].id, role2_id);
}

#[sqlx::test]
async fn test_delete_all_roles_in_project(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role_id_1 = RoleId::new_random();
    let role_id_2 = RoleId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Create roles
    let source_id_1 = RoleSourceId::new_from_role_id(role_id_1);
    let source_id_2 = RoleSourceId::new_from_role_id(role_id_2);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_1)
                .role_name("Role 1")
                .source_id(&source_id_1)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_2)
                .role_name("Role 2")
                .source_id(&source_id_2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // Delete role 1 by ID
    let deleted = delete_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[role_id_1]))
            .build(),
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(deleted.len(), 1);
    assert_eq!(deleted[0], role_id_1);

    // Verify role 2 remains among customer (lakekeeper) roles
    let lakekeeper = RoleProviderId::lakekeeper();
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&lakekeeper]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].id, role_id_2);
}

#[sqlx::test]
async fn test_delete_roles_respects_project_boundary(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project1_id = ProjectId::new_random();
    let project2_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project1_id,
        format!("Project {project1_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    Backend::create_project(
        &project2_id,
        format!("Project {project2_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Create roles in both projects with same source system
    let role1_id = RoleId::new_random();
    let role2_id = RoleId::new_random();
    let source_id_1 = RoleSourceId::new_from_role_id(role1_id);
    let source_id_2 = RoleSourceId::new_from_role_id(role2_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project1_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role1_id)
                .role_name("Role 1")
                .source_id(&source_id_1)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    create_roles(
        &project2_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role2_id)
                .role_name("Role 2")
                .source_id(&source_id_2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // Delete from project 1 (only role: 1 customer). The DB layer
    // doesn't distinguish system from customer — that protection lives
    // in the management API.
    let deleted = delete_roles(
        Some(&project1_id),
        CatalogListRolesByIdFilter::builder().build(),
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(deleted.len(), 1);

    // Verify project 2's customer role still exists (boundary respected)
    let roles = list_roles(
        Some(&project2_id),
        CatalogListRolesByIdFilter::builder().build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].name, "Role 2");
}

#[sqlx::test]
async fn test_list_roles_filter_by_source_ids(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Create roles with different source IDs
    let ext_source_1: RoleSourceId = "external-1".parse().unwrap();
    let ext_source_2: RoleSourceId = "external-2".parse().unwrap();
    let ext_source_3: RoleSourceId = "external-3".parse().unwrap();
    let ext_provider: RoleProviderId = "external".parse().unwrap();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role 1")
                .source_id(&ext_source_1)
                .provider_id(&ext_provider)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role 2")
                .source_id(&ext_source_2)
                .provider_id(&ext_provider)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role 3")
                .source_id(&ext_source_3)
                .provider_id(&ext_provider)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // Filter by specific source IDs
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .source_ids(Some(&[&ext_source_1, &ext_source_3]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 2);
    assert!(
        roles
            .roles
            .iter()
            .any(|r| r.name == "Role 1" && r.source_id() == &ext_source_1)
    );
    assert!(
        roles
            .roles
            .iter()
            .any(|r| r.name == "Role 3" && r.source_id() == &ext_source_3)
    );

    // Filter by single source ID
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .source_ids(Some(&[&ext_source_2]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].name, "Role 2");
    assert_eq!(roles.roles[0].source_id(), &ext_source_2);
}

#[sqlx::test]
async fn test_list_roles_filter_by_role_ids_and_source_filters(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();
    let role1_id = RoleId::new_random();
    let role2_id = RoleId::new_random();
    let role3_id = RoleId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Create roles
    let source_1 = RoleSourceId::new_from_role_id(role1_id);
    let source_2 = RoleSourceId::new_from_role_id(role2_id);
    let source_3 = RoleSourceId::new_from_role_id(role3_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role1_id)
                .role_name("Role 1")
                .source_id(&source_1)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role2_id)
                .role_name("Role 2")
                .source_id(&source_2)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role3_id)
                .role_name("Role 3")
                .source_id(&source_3)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    // Filter by role_ids and source_system (both must match)
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .source_ids(Some(&[&source_1, &source_2]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 2);
    assert!(roles.roles.iter().any(|r| r.id == role1_id));
    assert!(roles.roles.iter().any(|r| r.id == role2_id));

    // Filter by role_ids and source_ids
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[role1_id, role3_id]))
            .source_ids(Some(&[&source_1]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].id, role1_id);

    // Filter with all three filters
    let roles = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .role_ids(Some(&[role1_id, role2_id, role3_id]))
            .source_ids(Some(&[&source_2]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.roles.len(), 1);
    assert_eq!(roles.roles[0].id, role2_id);
}

#[sqlx::test]
async fn test_search_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();

    t.commit().await.unwrap();

    let role_id = RoleId::new_random();
    let role_name = "Role 1";
    let source_id = RoleSourceId::new_from_role_id(role_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name(role_name)
                .description(Some("Role 1 description"))
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    let search_result = search_role(&project_id, "ro 1", &pool).await.unwrap();
    // search_role returns up to 10 rows sorted by relevance and does not
    // filter by provider — system roles seeded by create_project also
    // appear in the result. Assert against the customer subset.
    let customer_hits: Vec<_> = search_result
        .roles
        .iter()
        .filter(|r| !r.ident.is_system())
        .collect();
    assert_eq!(customer_hits.len(), 1);
    assert_eq!(customer_hits[0].name, role_name);
}

#[sqlx::test]
async fn test_batch_create_roles_with_mixed_optional_fields(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let provider_id = RoleProviderId::lakekeeper();
    let ext_source_1 = "external-1".parse::<RoleSourceId>().unwrap();
    let ext_source_2 = "external-2".parse::<RoleSourceId>().unwrap();
    let role3_id = RoleId::new_random();
    let source_id_3 = RoleSourceId::new_from_role_id(role3_id);
    let role4_id = RoleId::new_random();
    let source_id_4 = RoleSourceId::new_from_role_id(role4_id);

    // Create multiple roles with different combinations of optional fields
    let roles = create_roles(
        &project_id,
        vec![
            // All fields present
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role 1")
                .description(Some("Description 1"))
                .source_id(&ext_source_1)
                .provider_id(&provider_id)
                .build(),
            // No description
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role 2")
                .source_id(&ext_source_2)
                .provider_id(&provider_id)
                .build(),
            // Has description
            CatalogCreateRoleRequest::builder()
                .role_id(role3_id)
                .role_name("Role 3")
                .description(Some("Description 3"))
                .source_id(&source_id_3)
                .provider_id(&provider_id)
                .build(),
            // No description (all optional fields None)
            CatalogCreateRoleRequest::builder()
                .role_id(role4_id)
                .role_name("Role 4")
                .source_id(&source_id_4)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.len(), 4);

    // Verify first role (all fields present)
    assert_eq!(roles[0].name, "Role 1");
    assert_eq!(roles[0].description, Some("Description 1".to_string()));
    assert_eq!(roles[0].source_id(), &ext_source_1);

    // Verify second role (no description)
    assert_eq!(roles[1].name, "Role 2");
    assert_eq!(roles[1].description, None);
    assert_eq!(roles[1].source_id(), &ext_source_2);

    // Verify third role (has description)
    assert_eq!(roles[2].name, "Role 3");
    assert_eq!(roles[2].description, Some("Description 3".to_string()));
    assert_eq!(roles[2].source_id().as_str(), role3_id.to_string());

    // Verify fourth role (lakekeeper-managed)
    assert_eq!(roles[3].name, "Role 4");
    assert_eq!(roles[3].description, None);
    assert_eq!(roles[3].source_id().as_str(), role4_id.to_string());
}

#[sqlx::test]
async fn test_batch_create_roles_all_none_fields(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let provider_id = RoleProviderId::lakekeeper();
    let role_id_1 = RoleId::new_random();
    let role_id_2 = RoleId::new_random();
    let role_id_3 = RoleId::new_random();
    let source_id_1 = RoleSourceId::new_from_role_id(role_id_1);
    let source_id_2 = RoleSourceId::new_from_role_id(role_id_2);
    let source_id_3 = RoleSourceId::new_from_role_id(role_id_3);

    // Create multiple roles with all optional fields as None
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_1)
                .role_name("MinimalRole1")
                .source_id(&source_id_1)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_2)
                .role_name("MinimalRole2")
                .source_id(&source_id_2)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_3)
                .role_name("MinimalRole3")
                .source_id(&source_id_3)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.len(), 3);

    for (i, role) in roles.iter().enumerate() {
        assert_eq!(role.name, format!("MinimalRole{}", i + 1));
        assert_eq!(role.description, None);
        assert_eq!(&*role.project_id, &project_id);
    }
}

#[sqlx::test]
async fn test_batch_create_roles_conflict_in_batch(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let provider_id = RoleProviderId::lakekeeper();
    let role_id_1 = RoleId::new_random();
    let role_id_2 = RoleId::new_random();
    let source_id_1 = RoleSourceId::new_from_role_id(role_id_1);
    let source_id_2 = RoleSourceId::new_from_role_id(role_id_2);

    // Try to create roles with duplicate names in the same batch
    let err = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_1)
                .role_name("DuplicateName")
                .source_id(&source_id_1)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(role_id_2)
                .role_name("DuplicateName")
                .source_id(&source_id_2)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap_err();

    assert!(matches!(err, CreateRoleError::RoleNameAlreadyExists(_)));
}

#[sqlx::test]
async fn test_batch_create_roles_duplicate_source_id_in_batch(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Try to create roles with duplicate source_id in the same batch
    let source_id = "duplicate-external-id".parse::<RoleSourceId>().unwrap();
    let provider_id = RoleProviderId::lakekeeper();
    let err = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role1")
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
            CatalogCreateRoleRequest::builder()
                .role_id(RoleId::new_random())
                .role_name("Role2")
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, CreateRoleError::RoleSourceIdConflict(_)));
}

#[sqlx::test]
async fn test_batch_create_single_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Batch create with single role (edge case)
    let single_role_id = RoleId::new_random();
    let single_source = RoleSourceId::new_from_role_id(single_role_id);
    let provider_id = RoleProviderId::lakekeeper();
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(single_role_id)
                .role_name("SingleRole")
                .source_id(&single_source)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(roles.len(), 1);
    assert_eq!(roles[0].name, "SingleRole");
    assert_eq!(roles[0].description, None);
    assert_eq!(roles[0].source_id().as_str(), single_role_id.to_string());
}

/// `delete_roles` filtered by `(provider_id, source_id)` across all
/// projects is the path downstream extensions use to clean up a
/// dropped [`lakekeeper::service::SystemRoleSpec`]. Verifies that the
/// trait method's filter shape lands the right rows everywhere and
/// leaves siblings alone.
#[sqlx::test]
async fn test_delete_roles_cross_project_by_provider_and_source(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);

    // Two projects, each seeded with two system roles (alpha, beta).
    let p1 = ProjectId::new_random();
    let p2 = ProjectId::new_random();
    let source_a: RoleSourceId = "alpha".parse().unwrap();
    let source_b: RoleSourceId = "beta".parse().unwrap();

    for pid in &[&p1, &p2] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::create_project(pid, format!("Project {pid}"), t.transaction())
            .await
            .unwrap();
        t.commit().await.unwrap();
        create_roles(
            pid,
            vec![
                CatalogCreateRoleRequest::builder()
                    .role_id(RoleId::new_random())
                    .role_name("Alpha")
                    .source_id(&source_a)
                    .provider_id(&SYSTEM_ROLE_PROVIDER_ID)
                    .build(),
                CatalogCreateRoleRequest::builder()
                    .role_id(RoleId::new_random())
                    .role_name("Beta")
                    .source_id(&source_b)
                    .provider_id(&SYSTEM_ROLE_PROVIDER_ID)
                    .build(),
            ],
            OnRoleConflict::Fail,
            &pool,
        )
        .await
        .unwrap();
    }

    // Delete alpha across all projects via the trait-method filter shape.
    let provider = &*SYSTEM_ROLE_PROVIDER_ID;
    let providers = [provider];
    let sources = [&source_a];
    let filter = CatalogListRolesByIdFilter::builder()
        .provider_ids(Some(&providers))
        .source_ids(Some(&sources))
        .build();
    let deleted = delete_roles(None, filter, &pool).await.unwrap();
    assert_eq!(deleted.len(), 2, "alpha removed from both projects");

    // Beta still present everywhere; alpha gone everywhere.
    let remaining_filter = CatalogListRolesByIdFilter::builder()
        .provider_ids(Some(&providers))
        .build();
    let remaining = list_roles(
        None,
        remaining_filter,
        PaginationQuery {
            page_size: Some(100),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap()
    .roles;
    assert_eq!(remaining.len(), 2);
    assert!(
        remaining
            .iter()
            .all(|r| r.ident.source_id().as_str() == "beta")
    );

    // Re-running with the same filter is a no-op.
    let filter_again = CatalogListRolesByIdFilter::builder()
        .provider_ids(Some(&providers))
        .source_ids(Some(&sources))
        .build();
    let again = delete_roles(None, filter_again, &pool).await.unwrap();
    assert!(again.is_empty());

    // Refuse-to-run guard: project_id=None AND no filter selectors
    // would erase every role; the function must error out instead.
    let err = delete_roles(None, CatalogListRolesByIdFilter::builder().build(), &pool)
        .await
        .unwrap_err();
    let msg = format!("{err:?}");
    assert!(msg.contains("DeleteRolesNoFilter"), "got: {msg}");
}

/// A stale by-id cache entry must not cause `get_role_by_ident` to report a
/// spurious not-found for a role that exists. After the by-id entry is evicted
/// while the ident→id index still resolves, the lookup must re-load the role
/// from the DB and return it (the cache layers self-heal / fall back rather
/// than surfacing the stale gap). This guards the multi-cache coordination in
/// `get_role_by_ident`.
///
/// Note: this exercises the *reachable* stale path (evicted by-id + live
/// ident index). The wrong-project variant of the fallback requires a
/// corrupted cross-replica ident→id mapping, which cannot be produced through
/// public ops or the public `ROLE_CACHE` — it would need seeding the private
/// role ident index — so it is not covered here.
#[sqlx::test]
async fn get_role_by_ident_reloads_on_stale_by_id_cache(pool: TestPool) {
    migrate(&pool).await;

    let state = test_state(&pool);
    let project_id = ProjectId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(
        &project_id,
        format!("Project {project_id}"),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let role_id = RoleId::new_random();
    let source_id: RoleSourceId = "stale-cache-source".parse().unwrap();
    let provider_id = RoleProviderId::lakekeeper();
    let roles = create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name("Stale Cache Role")
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();
    let arc_project = Arc::new(project_id.clone());
    let arc_ident = Arc::new(roles[0].ident().clone());

    // Warm both layers (ident→id index and the by-id ROLE_CACHE).
    let warmed = Backend::get_role_by_ident(arc_project.clone(), arc_ident.clone(), state.clone())
        .await
        .unwrap();
    assert_eq!(warmed.id(), role_id);
    assert!(
        ROLE_CACHE.get(&role_id).await.is_some(),
        "precondition: warming must populate the by-id cache (role cache enabled)"
    );

    // Evict ONLY the by-id entry; the ident→id index still resolves to it.
    ROLE_CACHE.invalidate(&role_id).await;
    assert!(ROLE_CACHE.get(&role_id).await.is_none());

    // The stale by-id gap must NOT yield a spurious not-found: the role is
    // re-loaded and returned correctly.
    let reloaded = Backend::get_role_by_ident(arc_project, arc_ident, state.clone())
        .await
        .expect("stale by-id cache must re-load, not surface not-found");
    assert_eq!(reloaded.id(), role_id);
    assert!(
        ROLE_CACHE.get(&role_id).await.is_some(),
        "re-load must re-populate the by-id cache"
    );
}

/// Exact pairs across projects: a role matches only when both its provider and its
/// source id are one requested pair, and only in a requested project.
#[sqlx::test]
async fn roles_by_idents_in_projects_match_exact_pairs(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let first = ProjectId::new_random();
    let second = ProjectId::new_random();
    let unasked = ProjectId::new_random();
    let ldap: RoleProviderId = "ldap".parse().unwrap();
    let okta: RoleProviderId = "okta".parse().unwrap();
    let admins: RoleSourceId = "admins".parse().unwrap();
    let readers: RoleSourceId = "readers".parse().unwrap();

    for project in [&first, &second, &unasked] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::create_project(project, format!("Project {project}"), t.transaction())
            .await
            .unwrap();
        t.commit().await.unwrap();
    }

    let mut ids = std::collections::HashMap::new();
    for (project, provider, source) in [
        (&first, &ldap, &admins),
        (&second, &ldap, &admins),
        (&unasked, &ldap, &admins),
        // Same source id under another provider: not a requested pair.
        (&first, &okta, &admins),
        // Requested provider with another source id: not a requested pair.
        (&second, &ldap, &readers),
    ] {
        let role_id = RoleId::new_random();
        create_roles(
            project,
            vec![
                CatalogCreateRoleRequest::builder()
                    .role_id(role_id)
                    .role_name(&format!("{provider}-{source}-{role_id}"))
                    .description(None)
                    .source_id(source)
                    .provider_id(provider)
                    .build(),
            ],
            OnRoleConflict::Fail,
            &pool,
        )
        .await
        .unwrap();
        ids.insert((project.clone(), provider.clone(), source.clone()), role_id);
    }

    let wanted = RoleIdent::new(ldap.clone(), admins.clone());
    let mut found: Vec<(ProjectId, RoleId)> =
        list_roles_by_idents_in_projects(&[&first, &second], &[&wanted], &pool)
            .await
            .unwrap()
            .into_iter()
            .map(|role| ((*role.project_id).clone(), role.id))
            .collect();
    found.sort_by_key(|(project, _)| project.to_string());
    let mut expected = vec![
        (
            first.clone(),
            ids[&(first.clone(), ldap.clone(), admins.clone())],
        ),
        (
            second.clone(),
            ids[&(second.clone(), ldap.clone(), admins.clone())],
        ),
    ];
    expected.sort_by_key(|(project, _)| project.to_string());
    assert_eq!(found, expected);

    assert!(
        list_roles_by_idents_in_projects(&[], &[&wanted], &pool)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        list_roles_by_idents_in_projects(&[&first], &[], &pool)
            .await
            .unwrap()
            .is_empty()
    );
}

/// The system role with this source id of the project, as stored.
async fn fetch_system_role(pool: &TestPool, project_id: &ProjectId, source: &RoleSourceId) -> Role {
    let provider = &*SYSTEM_ROLE_PROVIDER_ID;
    let providers = [provider];
    let sources = [source];
    let mut page = list_roles(
        Some(project_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&providers))
            .source_ids(Some(&sources))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        pool,
    )
    .await
    .unwrap();
    assert_eq!(page.roles.len(), 1);
    (*page.roles.remove(0)).clone()
}

fn system_role<'a>(
    source: &'a RoleSourceId,
    name: &'a str,
    description: &'a str,
) -> CatalogCreateRoleRequest<'a> {
    CatalogCreateRoleRequest::builder()
        .role_id(RoleId::new_random())
        .role_name(name)
        .description(Some(description))
        .source_id(source)
        .provider_id(&SYSTEM_ROLE_PROVIDER_ID)
        .build()
}

async fn create_project_named(pool: &TestPool, name: &str) -> ProjectId {
    let project_id = ProjectId::new_random();
    let mut t = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    Backend::create_project(&project_id, name.to_string(), t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();
    project_id
}

/// Re-running an upsert of identical values changes nothing: no row is returned, and the version
/// and the update time stay.
#[sqlx::test]
async fn test_create_roles_update_metadata_is_noop_when_unchanged(pool: TestPool) {
    migrate(&pool).await;
    let project_id = create_project_named(&pool, "noop-test").await;
    let source: RoleSourceId = "example_role".parse().unwrap();

    let seeded = create_roles(
        &project_id,
        vec![system_role(&source, "Example Role", "Example description")],
        OnRoleConflict::UpdateMetadata,
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(seeded.len(), 1);
    let original = fetch_system_role(&pool, &project_id, &source).await;

    let again = create_roles(
        &project_id,
        vec![system_role(&source, "Example Role", "Example description")],
        OnRoleConflict::UpdateMetadata,
        &pool,
    )
    .await
    .unwrap();
    assert!(again.is_empty(), "a no-op upsert returns no row");

    let after = fetch_system_role(&pool, &project_id, &source).await;
    assert_eq!(after.id, original.id);
    assert_eq!(after.version, original.version);
    assert_eq!(after.updated_at, original.updated_at);
}

/// An upsert with a new name and description updates the row in place: the id is kept and the
/// version moves.
#[sqlx::test]
async fn test_create_roles_update_metadata_refreshes_existing_row(pool: TestPool) {
    migrate(&pool).await;
    let project_id = create_project_named(&pool, "upsert-test").await;
    let source: RoleSourceId = "example_role".parse().unwrap();
    create_roles(
        &project_id,
        vec![system_role(
            &source,
            "Original Name",
            "Original description",
        )],
        OnRoleConflict::UpdateMetadata,
        &pool,
    )
    .await
    .unwrap();
    let original = fetch_system_role(&pool, &project_id, &source).await;
    assert_eq!(original.name, "Original Name");

    let upserted = create_roles(
        &project_id,
        vec![system_role(
            &source,
            "Refreshed Name",
            "Refreshed description",
        )],
        OnRoleConflict::UpdateMetadata,
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(upserted.len(), 1);

    let refreshed = fetch_system_role(&pool, &project_id, &source).await;
    assert_eq!(refreshed.id, original.id, "the row id is preserved");
    assert_eq!(refreshed.name, "Refreshed Name");
    assert_eq!(
        refreshed.description.as_deref(),
        Some("Refreshed description")
    );
    assert!(
        *refreshed.version > *original.version,
        "the version is bumped ({:?} -> {:?})",
        original.version,
        refreshed.version
    );
}

/// Two transactions that create the same role at once: the one that comes second waits for the
/// first, and then applies its metadata to the role the first created.
#[sqlx::test]
async fn test_create_roles_update_metadata_adopts_a_role_created_concurrently(pool: TestPool) {
    migrate(&pool).await;
    let project_id = create_project_named(&pool, "concurrent-upsert-test").await;
    let source: RoleSourceId = "example_role".parse().unwrap();

    let mut first = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let created = Backend::create_roles_impl(
        &project_id,
        vec![system_role(&source, "First Name", "First description")],
        OnRoleConflict::UpdateMetadata,
        first.transaction(),
    )
    .await
    .unwrap();
    assert_eq!(created.len(), 1);

    let second = tokio::spawn({
        let pool = pool.clone();
        let project_id = project_id.clone();
        let source = source.clone();
        async move {
            create_roles(
                &project_id,
                vec![system_role(&source, "Second Name", "Second description")],
                OnRoleConflict::UpdateMetadata,
                &pool,
            )
            .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!second.is_finished(), "the second create did not wait");

    first.commit().await.unwrap();
    assert_eq!(second.await.unwrap().unwrap().len(), 1);

    let role = fetch_system_role(&pool, &project_id, &source).await;
    assert_eq!(
        role.id, created[0].id,
        "the role of the first create is kept"
    );
    assert_eq!(role.name, "Second Name");
    assert_eq!(role.description.as_deref(), Some("Second description"));
}

/// A role is changed through its own project only: another project, which has roles of its own,
/// does not find it.
#[sqlx::test]
async fn test_set_role_source_system_does_not_cross_projects(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (owner, other) = (ProjectId::new_random(), ProjectId::new_random());
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for project_id in [&owner, &other] {
        Backend::create_project(project_id, format!("Project {project_id}"), t.transaction())
            .await
            .unwrap();
    }
    t.commit().await.unwrap();

    let provider_id = RoleProviderId::lakekeeper();
    let mut role_ids = Vec::new();
    for project_id in [&owner, &other] {
        let role_id = RoleId::new_random();
        let source_id = RoleSourceId::new_from_role_id(role_id);
        create_roles(
            project_id,
            vec![
                CatalogCreateRoleRequest::builder()
                    .role_id(role_id)
                    .role_name("Role")
                    .description(None)
                    .source_id(&source_id)
                    .provider_id(&provider_id)
                    .build(),
            ],
            OnRoleConflict::Fail,
            &pool,
        )
        .await
        .unwrap();
        role_ids.push(role_id);
    }

    let request = UpdateRoleSourceSystemRequest {
        source_id: "moved".parse().unwrap(),
        provider_id: "external".parse().unwrap(),
    };
    let err = update_role_source_system(&other, role_ids[0], &request, &pool)
        .await
        .unwrap_err();
    assert!(
        matches!(err, UpdateRoleError::RoleIdNotFoundInProject(_)),
        "{err:?}"
    );

    let unchanged = list_roles(
        Some(&owner),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[&provider_id]))
            .build(),
        PaginationQuery {
            page_size: Some(10),
            page_token: PageToken::Empty,
        },
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(unchanged.roles.len(), 1);
    assert_eq!(unchanged.roles[0].id(), role_ids[0]);
    assert_eq!(
        unchanged.roles[0].source_id().as_str(),
        role_ids[0].to_string()
    );
}

/// A filter on an empty list matches no role, while no filter matches them all.
#[sqlx::test]
async fn test_an_empty_filter_lists_no_roles(pool: TestPool) {
    migrate(&pool).await;
    let project_id = ProjectId::new_random();
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    Backend::create_project(&project_id, "Project".to_string(), t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();
    let role_id = RoleId::new_random();
    let source_id = RoleSourceId::new_from_role_id(role_id);
    let provider_id = RoleProviderId::lakekeeper();
    create_roles(
        &project_id,
        vec![
            CatalogCreateRoleRequest::builder()
                .role_id(role_id)
                .role_name("Role")
                .description(None)
                .source_id(&source_id)
                .provider_id(&provider_id)
                .build(),
        ],
        OnRoleConflict::Fail,
        &pool,
    )
    .await
    .unwrap();

    let page = || PaginationQuery {
        page_size: Some(10),
        page_token: PageToken::Empty,
    };
    let all = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder().build(),
        page(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(all.roles.len(), 1);
    let no_providers = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .provider_ids(Some(&[]))
            .build(),
        page(),
        &pool,
    )
    .await
    .unwrap();
    assert!(no_providers.roles.is_empty());
    let no_sources = list_roles(
        Some(&project_id),
        CatalogListRolesByIdFilter::builder()
            .source_ids(Some(&[]))
            .build(),
        page(),
        &pool,
    )
    .await
    .unwrap();
    assert!(no_sources.roles.is_empty());
}
