//! Role membership and user role assignment writes and reads through the catalog store, on every backend.

use std::{collections::HashSet, sync::Arc};

use lakekeeper::{
    ProjectId,
    api::{
        iceberg::{types::PageToken, v1::PaginationQuery},
        management::v1::user::{UserLastUpdatedWith, UserType},
    },
    service::{
        AddRoleMembersError, AddUserRoleAssignmentsError, AddUserRoleAssignmentsResult,
        ArcProjectId, ArcRoleIdent, AssignedUser, CatalogCreateRoleRequest, CatalogProjectOps,
        CatalogRoleAssignmentOps, CatalogRoleForAssignment, CatalogRoleMember, CatalogRoleOps,
        CatalogStore, CatalogUserOps as _, CatalogUserRoleAssignmentUser, RoleId, RoleIdent,
        RoleMemberKind, RoleMembershipDirection, RoleProviderId, RoleSourceId, SyncFor,
        SyncRoleMembersError, SyncUserRoleAssignmentsError, SyncUserRoleAssignmentsResult,
        UserMembershipEntry, UserUpsertMode, WriteTransaction,
        authn::{ArcUserId, UserId},
        authz::UserOrRoleId,
    },
};
use lakekeeper_integration_tests::{Backend, CatalogState, TestPool, migrate, test_state};
use uuid::Uuid;

/// The id of a catalog member, for assertions that only check membership
/// identity (the enriched name/type fields are asserted separately).
fn member_subject(m: &CatalogRoleMember) -> UserOrRoleId {
    match m {
        CatalogRoleMember::User(u) => UserOrRoleId::User(u.user_id.clone()),
        CatalogRoleMember::Role(r) => UserOrRoleId::Role(r.role_id),
    }
}

/// The write counter of a role.
async fn role_version(pool: &TestPool, role_id: uuid::Uuid) -> i64 {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = r#"SELECT version FROM "role" WHERE id = $1"#;
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "SELECT version FROM role WHERE id = ?";
    sqlx::query_scalar(statement)
        .bind(role_id)
        .fetch_one(pool)
        .await
        .unwrap()
}

// ── helpers ────────────────────────────────────────────────────────────

fn make_user<'a>(user_id: &'a ArcUserId, name: &'a str) -> CatalogUserRoleAssignmentUser<'a> {
    CatalogUserRoleAssignmentUser {
        user_id,
        name: Some(name),
        email: None,
        user_type: Some(UserType::Human),
        updated_with: UserLastUpdatedWith::RoleProvider,
    }
}

fn make_role<'a>(ident: &'a ArcRoleIdent, name: &'a str) -> CatalogRoleForAssignment<'a> {
    CatalogRoleForAssignment {
        ident,
        name: Some(name),
        description: None,
    }
}

pub(crate) async fn make_project(state: &CatalogState) -> ProjectId {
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
    project_id
}

/// Create a catalog-managed (`lakekeeper` provider) role in `project_id`
/// and return its freshly minted [`RoleId`].
pub(crate) async fn create_managed_role(
    state: &CatalogState,
    project_id: &ProjectId,
    name: &str,
) -> RoleId {
    let provider_id = RoleProviderId::lakekeeper();
    let source_id = RoleSourceId::try_new(name).unwrap();
    let role_id = RoleId::new_random();
    let request = CatalogCreateRoleRequest::builder()
        .role_id(role_id)
        .role_name(name)
        .source_id(&source_id)
        .provider_id(&provider_id)
        .build();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let role = Backend::create_role(project_id, request, t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();
    role.id()
}

/// Create a role with an EXTERNAL (non-catalog-managed) provider, e.g. an
/// LDAP-synced group. Such roles are NOT manually assignable via the API and
/// must be rejected from `role_membership` edges.
async fn create_external_role(
    state: &CatalogState,
    project_id: &ProjectId,
    provider: &str,
    source: &str,
) -> RoleId {
    let provider_id = RoleProviderId::new_unchecked(provider);
    let source_id = RoleSourceId::try_new(source).unwrap();
    let role_id = RoleId::new_random();
    let request = CatalogCreateRoleRequest::builder()
        .role_id(role_id)
        .role_name(source)
        .source_id(&source_id)
        .provider_id(&provider_id)
        .build();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let role = Backend::create_role(project_id, request, t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();
    role.id()
}

/// Provision a user in the `users` table (no role assignment), so it can be
/// referenced by the management-API assignment writes (which require the user
/// to pre-exist).
async fn provision_user(state: &CatalogState, user_id: &UserId, name: &str) {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_or_update_user(
        user_id,
        name,
        None,
        UserLastUpdatedWith::RoleProvider,
        UserType::Human,
        UserUpsertMode::Overwrite,
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
}

/// Makes the users direct members of the role the catalog manages with the source id, and
/// provisions them first.
async fn add_users_to_managed_role(
    state: &CatalogState,
    project_id: &ProjectId,
    source_id: &str,
    users: &[(&ArcUserId, &str)],
) -> AddUserRoleAssignmentsResult {
    let ident = RoleIdent::new_unchecked("lakekeeper", source_id);
    let role =
        Backend::list_role_assignments_for_role_by_ident_impl(project_id, &ident, state.clone())
            .await
            .unwrap()
            .expect("the managed role exists");
    for (user_id, name) in users {
        provision_user(state, user_id, name).await;
    }
    let user_ids: Vec<UserId> = users.iter().map(|(id, _)| (***id).clone()).collect();
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let added = Backend::add_user_role_assignments(&arc_project, role.role_id, &user_ids, &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    added
}

/// A role deleted while a sync assigns it fails the sync's assignment insert on
/// the foreign key. The standalone sync retries once, and the retry recreates
/// the role the provider still reports, under a new id.
#[sqlx::test]
async fn sync_retries_when_its_role_is_deleted_concurrently(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let roles = [make_role(&ident, "Group 1")];
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);

    let alice_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let first = Backend::sync_user_role_assignments(
        make_user(&alice_id, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    let deleted_role_id = first.assignments.roles[0].role_id;

    // Delete the role in an open transaction; the sync below starts while the
    // row is locked and only proceeds once the delete commits.
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut delete_tx = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(&project_id, deleted_role_id, delete_tx.transaction())
        .await
        .unwrap();
    Backend::delete_role(&arc_project, deleted_role_id, &mut delete_tx)
        .await
        .unwrap();

    let bob_id = Arc::new(UserId::new_unchecked("oidc", "bob"));
    let sync = Backend::sync_user_role_assignments(
        make_user(&bob_id, "Bob"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    );
    // Commit only once the sync waits on the locked row, so its first attempt
    // always collides with the delete and only the retry can succeed.
    let commit_delete = async {
        wait_for_lock_waiter(&pool).await;
        delete_tx.commit().await.unwrap();
    };
    let (synced, ()) = tokio::join!(sync, commit_delete);

    let synced = synced.expect("the retry succeeds");
    assert_eq!(synced.assignments.roles.len(), 1);
    assert_eq!(*synced.assignments.roles[0].role_ident, *ident);
    assert_ne!(
        synced.assignments.roles[0].role_id, deleted_role_id,
        "the role is recreated under a new id"
    );
}

/// The by-ident member lookup answers for the requested ident after the role's
/// source id is rebound.
#[sqlx::test]
async fn role_members_by_ident_follow_a_source_id_rebind(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let role_id = create_external_role(&state, &project_id, "ldap", "group-before-rebind").await;
    let old_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-before-rebind"));
    let new_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-after-rebind"));
    let member_id = Arc::new(UserId::new_unchecked("oidc", "by-ident-rebind-0001"));
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&old_ident, "Group Before Rebind"),
        &[make_user(&member_id, "By Ident Rebind")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // The first lookup reads by ident.
    let first =
        Backend::list_role_assignments_for_role_by_ident(&arc_project, &old_ident, state.clone())
            .await
            .unwrap()
            .expect("the role exists");
    assert_eq!(first.role_id, role_id);
    assert_eq!(first.members.len(), 1);

    let mut t = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::set_role_source_system(
        &project_id,
        role_id,
        &lakekeeper::api::management::v1::role::UpdateRoleSourceSystemRequest {
            source_id: new_ident.source_id().clone(),
            provider_id: new_ident.provider_id().clone(),
        },
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert!(
        Backend::list_role_assignments_for_role_by_ident(&arc_project, &old_ident, state.clone(),)
            .await
            .unwrap()
            .is_none(),
        "the old ident names no role after the rebind"
    );

    let mut by_new_ident = Vec::new();
    for _ in 0..2 {
        by_new_ident.push(
            Backend::list_role_assignments_for_role_by_ident(
                &arc_project,
                &new_ident,
                state.clone(),
            )
            .await
            .unwrap()
            .expect("the new ident names the role"),
        );
    }
    for result in &by_new_ident {
        assert_eq!(result.role_id, role_id);
        assert_eq!(*result.role_ident, *new_ident);
        assert_eq!(*result.members[0].user_id, *member_id);
    }
}

/// Expiring sync records removes the named users' records for that provider
/// only: their records for other providers, other users' records, and every
/// assignment stay.
#[sqlx::test]
async fn expiring_syncs_removes_only_the_named_users_provider_records(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let other_provider = RoleProviderId::new_unchecked("okta");
    let staff = Arc::new(RoleIdent::new_unchecked("ldap", "staff"));
    let engineering = Arc::new(RoleIdent::new_unchecked("okta", "engineering"));
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);

    let alice_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let bob_id = Arc::new(UserId::new_unchecked("oidc", "bob"));
    for (user_id, name, provider_id, ident, role_name) in [
        (&alice_id, "Alice", &provider, &staff, "Staff"),
        (
            &alice_id,
            "Alice",
            &other_provider,
            &engineering,
            "Engineering",
        ),
        (&bob_id, "Bob", &provider, &staff, "Staff"),
    ] {
        Backend::sync_user_role_assignments(
            make_user(user_id, name),
            SyncFor::Caller,
            &project_id,
            provider_id,
            &[make_role(ident, role_name)],
            state.clone(),
            &dispatcher,
        )
        .await
        .unwrap();
    }

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::expire_role_assignment_syncs(&project_id, &provider, &[(*alice_id).clone()], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let alice_after = Backend::list_role_assignments_for_user_impl(&alice_id, state.clone())
        .await
        .unwrap();
    let alice_providers: Vec<_> = alice_after
        .provider_sync_times
        .iter()
        .map(|s| s.provider_id.clone())
        .collect();
    assert_eq!(alice_providers, vec![other_provider]);
    assert_eq!(alice_after.roles.len(), 2, "assignments stay");
    let bob_after = Backend::list_role_assignments_for_user_impl(&bob_id, state.clone())
        .await
        .unwrap();
    assert_eq!(bob_after.provider_sync_times.len(), 1);
}

/// A role delete that expires its members' sync records and a re-sync of one of
/// its members both complete: the sync writes its record only after its
/// assignments, so it holds no record while it waits on the role, and it retries
/// after the delete commits and recreates the role.
#[sqlx::test]
async fn role_delete_and_member_sync_do_not_deadlock(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let roles = [make_role(&ident, "Group 1")];
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);

    let alice_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let first = Backend::sync_user_role_assignments(
        make_user(&alice_id, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    let deleted_role_id = first.assignments.roles[0].role_id;

    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut delete_tx = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(&project_id, deleted_role_id, delete_tx.transaction())
        .await
        .unwrap();

    // Alice's re-sync waits on the locked role row.
    let sync = Backend::sync_user_role_assignments(
        make_user(&alice_id, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    );
    // Only then do the delete and the expiry of her sync record run.
    let delete = async {
        wait_for_lock_waiter(&pool).await;
        Backend::delete_role(&arc_project, deleted_role_id, &mut delete_tx)
            .await
            .unwrap();
        Backend::expire_role_assignment_syncs(
            &project_id,
            &provider,
            &[(*alice_id).clone()],
            &mut delete_tx,
        )
        .await
        .unwrap();
        delete_tx.commit().await.unwrap();
    };
    let (synced, ()) = tokio::join!(sync, delete);

    let synced = synced.expect("the sync retries after the delete commits");
    assert_eq!(synced.assignments.roles.len(), 1);
    assert_ne!(synced.assignments.roles[0].role_id, deleted_role_id);
    assert_eq!(synced.assignments.provider_sync_times.len(), 1);
}

/// Expiring the members' sync records in the role delete's transaction commits
/// or rolls back with the delete.
#[sqlx::test]
async fn role_delete_and_sync_expiry_share_one_transaction(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    let alice_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let synced = Backend::sync_user_role_assignments(
        make_user(&alice_id, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&ident, "Group 1")],
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    let role_id = synced.assignments.roles[0].role_id;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    for commit in [false, true] {
        let mut t = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::lock_role_and_count_grants_impl(&project_id, role_id, t.transaction())
            .await
            .unwrap();
        Backend::delete_role(&arc_project, role_id, &mut t)
            .await
            .unwrap();
        Backend::expire_role_assignment_syncs(
            &project_id,
            &provider,
            &[(*alice_id).clone()],
            &mut t,
        )
        .await
        .unwrap();
        if commit {
            t.commit().await.unwrap();
        } else {
            t.rollback().await.unwrap();
        }

        let after = Backend::list_role_assignments_for_user_impl(&alice_id, state.clone())
            .await
            .unwrap();
        if commit {
            assert!(after.roles.is_empty());
            assert!(after.provider_sync_times.is_empty());
        } else {
            assert_eq!(after.roles.len(), 1, "the rollback keeps the role");
            assert_eq!(
                after.provider_sync_times.len(),
                1,
                "the rollback keeps the sync record"
            );
        }
    }
}

/// Returns once a session of this test's database waits on a lock.
async fn wait_for_lock_waiter(pool: &TestPool) {
    lakekeeper_integration_tests::wait_for_a_lock_wait(pool).await;
}

// ── user→role assignment writes (management API) ───────────────────────

#[sqlx::test]
async fn exact_identity_user_assignments_and_sync_times(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let alice: ArcUserId = Arc::new(UserId::try_from("oidc~alice").unwrap());
    let spaced_alice: ArcUserId = Arc::new(UserId::try_from("oidc~alice ").unwrap());
    assert_ne!(alice, spaced_alice);
    assert_eq!(spaced_alice.to_string(), "oidc~alice ");
    let provider: RoleProviderId = "ldap".parse().unwrap();
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "staff"));
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    let first = Backend::sync_user_role_assignments(
        make_user(&alice, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&ident, "Staff")],
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    assert_eq!(first.assignments.roles.len(), 1);
    let staff_id = first.assignments.roles[0].role_id;
    assert_eq!(first.assignments.roles[0].role_ident, ident);
    assert_eq!(first.assignments.provider_sync_times.len(), 1);
    let alice_synced_at = first.assignments.provider_sync_times[0].synced_at;

    let absent = Backend::list_role_assignments_for_user_impl(&spaced_alice, state.clone())
        .await
        .unwrap();
    assert!(absent.roles.is_empty());
    assert!(absent.provider_sync_times.is_empty());

    provision_user(&state, &spaced_alice, "Alice Spaced").await;
    provision_user(&state, &alice, "Alice Updated").await;
    let managed = create_managed_role(&state, &project_id, "Manual Access").await;
    for user_id in [&alice, &spaced_alice] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let added = Backend::add_user_role_assignments(
            &arc_project,
            managed,
            std::slice::from_ref(user_id.as_ref()),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(added.added, vec![user_id.as_ref().clone()]);
    }
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed = Backend::remove_user_role_assignments(
        managed,
        std::slice::from_ref(spaced_alice.as_ref()),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(removed.removed, vec![spaced_alice.as_ref().clone()]);

    let second = Backend::sync_user_role_assignments(
        make_user(&spaced_alice, "Alice Spaced"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&ident, "Staff")],
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    assert_eq!(second.assignments.roles.len(), 1);
    assert_eq!(second.assignments.roles[0].role_id, staff_id);
    assert_eq!(second.assignments.roles[0].role_ident, ident);
    assert_eq!(second.assignments.provider_sync_times.len(), 1);
    assert_eq!(
        second.assignments.provider_sync_times[0].provider_id,
        provider
    );
    let spaced_synced_at = second.assignments.provider_sync_times[0].synced_at;
    let spaced_state = Backend::list_role_assignments_for_user_impl(&spaced_alice, state.clone())
        .await
        .unwrap();
    assert_eq!(spaced_state.roles.len(), 1);
    assert_eq!(spaced_state.roles[0].role_id, staff_id);
    assert_eq!(spaced_state.roles[0].role_ident, ident);
    assert_eq!(spaced_state.provider_sync_times.len(), 1);
    assert_eq!(spaced_state.provider_sync_times[0].provider_id, provider);
    assert_eq!(
        &*spaced_state.provider_sync_times[0].project_id,
        &project_id
    );
    assert_eq!(
        spaced_state.provider_sync_times[0].synced_at,
        spaced_synced_at
    );

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::expire_role_assignment_syncs(
        &project_id,
        &provider,
        std::slice::from_ref(spaced_alice.as_ref()),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    for (user_id, expected_roles, expected_sync) in [
        (
            &alice,
            HashSet::from([managed, staff_id]),
            Some(alice_synced_at),
        ),
        (&spaced_alice, HashSet::from([staff_id]), None),
    ] {
        let list = Backend::list_role_assignments_for_user_impl(user_id, state.clone())
            .await
            .unwrap();
        assert_eq!(
            list.roles.iter().map(|r| r.role_id).collect::<HashSet<_>>(),
            expected_roles
        );
        assert_eq!(
            list.provider_sync_times.len(),
            usize::from(expected_sync.is_some())
        );
        if let Some(synced_at) = expected_sync {
            assert_eq!(list.provider_sync_times[0].provider_id, provider);
            assert_eq!(&*list.provider_sync_times[0].project_id, &project_id);
            assert_eq!(list.provider_sync_times[0].synced_at, synced_at);
        }
    }
    let cleared = Backend::sync_user_role_assignments(
        make_user(&spaced_alice, "Alice Spaced"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[],
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    assert!(cleared.assignments.roles.is_empty());
    assert_eq!(cleared.assignments.provider_sync_times.len(), 1);
    assert_eq!(
        cleared.assignments.provider_sync_times[0].provider_id,
        provider
    );
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let deleted = Backend::delete_user(spaced_alice.as_ref().clone(), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert!(deleted.is_some());
    let survivor = Backend::list_role_assignments_for_user_impl(&alice, state.clone())
        .await
        .unwrap();
    assert_eq!(
        survivor
            .roles
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([managed, staff_id])
    );
    assert_eq!(survivor.provider_sync_times.len(), 1);
    assert_eq!(survivor.provider_sync_times[0].provider_id, provider);
    assert_eq!(survivor.provider_sync_times[0].synced_at, alice_synced_at);
}

#[sqlx::test]
async fn exact_identity_role_member_sync_removes_only_requested_user(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "staff"));
    let role = make_role(&ident, "Staff");
    let alice: ArcUserId = Arc::new(UserId::try_from("oidc~alice").unwrap());
    let spaced_alice: ArcUserId = Arc::new(UserId::try_from("oidc~alice ").unwrap());
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[
            make_user(&alice, "Alice"),
            make_user(&spaced_alice, "Alice Spaced"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(
        first
            .added
            .iter()
            .map(|u| u.user_id.clone())
            .collect::<HashSet<_>>(),
        HashSet::from([alice.clone(), spaced_alice.clone()])
    );
    assert!(first.removed.is_empty());
    let before =
        Backend::list_role_assignments_for_role_by_ident_impl(&project_id, &ident, state.clone())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(before.members.len(), 2);
    assert_eq!(before.last_synced_at, Some(first.synced_at));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let second = Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[make_user(&spaced_alice, "Alice Spaced Updated")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert!(second.added.is_empty());
    assert_eq!(second.removed.len(), 1);
    assert_eq!(second.removed[0].user_id, alice);
    let after =
        Backend::list_role_assignments_for_role_by_ident_impl(&project_id, &ident, state.clone())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(after.role_id, before.role_id);
    assert_eq!(after.members.len(), 1);
    assert_eq!(after.members[0].user_id, spaced_alice);
    assert_eq!(after.last_synced_at, Some(second.synced_at));
    let removed = Backend::list_role_assignments_for_user_impl(&alice, state.clone())
        .await
        .unwrap();
    assert!(removed.roles.is_empty());
    let retained = Backend::list_role_assignments_for_user_impl(&spaced_alice, state.clone())
        .await
        .unwrap();
    assert_eq!(retained.roles.len(), 1);
    assert_eq!(retained.roles[0].role_id, before.role_id);
    assert_eq!(retained.roles[0].role_ident, ident);
}

#[sqlx::test]
async fn exact_identity_provider_sync_does_not_alias_privileged_source(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider: RoleProviderId = "ldap".parse().unwrap();
    let admin = Arc::new(RoleIdent::new_unchecked("ldap", "admin"));
    let spaced_admin = Arc::new(RoleIdent::new_unchecked("ldap", "admin "));
    let privileged_id = create_external_role(&state, &project_id, "ldap", "admin").await;
    let alice: ArcUserId = Arc::new(UserId::try_from("oidc~alice").unwrap());
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    let result = Backend::sync_user_role_assignments(
        make_user(&alice, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&spaced_admin, "Unprivileged External Group")],
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    assert_eq!(result.assignments.roles.len(), 1);
    let unprivileged_id = result.assignments.roles[0].role_id;
    assert_ne!(unprivileged_id, privileged_id);
    assert_eq!(result.assignments.roles[0].role_ident, spaced_admin);
    assert_eq!(result.assignments.provider_sync_times.len(), 1);
    assert_eq!(
        result.assignments.provider_sync_times[0].provider_id,
        provider
    );
    for (ident, expected_id, expected_members) in [
        (&admin, privileged_id, Vec::new()),
        (&spaced_admin, unprivileged_id, vec![alice.clone()]),
    ] {
        let role = Backend::list_role_assignments_for_role_by_ident_impl(
            &project_id,
            ident,
            state.clone(),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(role.role_id, expected_id);
        assert_eq!(
            role.members
                .iter()
                .map(|u| u.user_id.clone())
                .collect::<Vec<_>>(),
            expected_members
        );
    }
    let listed = Backend::list_role_assignments_for_user_impl(&alice, state.clone())
        .await
        .unwrap();
    assert_eq!(listed.roles.len(), 1);
    assert_eq!(listed.roles[0].role_id, unprivileged_id);
    assert_eq!(listed.roles[0].role_ident, spaced_admin);
}

/// Adding then removing a user assignment is idempotent: the first add reports
/// the user, a repeat add reports nothing; the first remove reports the user,
/// a repeat remove reports nothing. The assignment is visible in the merged
/// members listing in between.
#[sqlx::test]
async fn user_role_assignments_add_remove_idempotent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let user_id = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &user_id, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let added = Backend::add_user_role_assignments(
        &arc_project,
        role,
        std::slice::from_ref(&user_id),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(added.added, vec![user_id.clone()]);

    // Visible as a member.
    let page = Backend::list_direct_role_members_page(
        &project_id,
        role,
        Some(RoleMemberKind::User),
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page.members.len(), 1);
    assert_eq!(
        member_subject(&page.members[0]),
        UserOrRoleId::User(user_id.clone())
    );

    // Repeat add is idempotent.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let again = Backend::add_user_role_assignments(
        &arc_project,
        role,
        std::slice::from_ref(&user_id),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(again.added, Vec::<UserId>::new());

    // Remove, then repeat-remove is idempotent.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed =
        Backend::remove_user_role_assignments(role, std::slice::from_ref(&user_id), &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();
    assert_eq!(removed.removed, vec![user_id.clone()]);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed_again =
        Backend::remove_user_role_assignments(role, std::slice::from_ref(&user_id), &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();
    assert_eq!(removed_again.removed, Vec::<UserId>::new());
}

/// Provision-then-assign: assigning an unknown user is rejected with
/// `RoleAssignmentUserNotFound` (→404) as a typed error.
#[sqlx::test]
async fn user_role_assignments_add_unknown_user_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let ghost = UserId::new_unchecked("oidc", "ghost");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_user_role_assignments(
        &arc_project,
        role,
        std::slice::from_ref(&ghost),
        &mut t,
    )
    .await
    .unwrap_err();
    let AddUserRoleAssignmentsError::RoleAssignmentUserNotFound(e) = err else {
        panic!("expected RoleAssignmentUserNotFound, got {err:?}");
    };
    assert_eq!(e.user_id, ghost);
}

/// All-or-nothing: a batch mixing a valid and an unknown user is rejected,
/// and the valid user is NOT partially assigned (the single-statement insert
/// is gated on the whole batch being valid, so nothing is written on the
/// error path).
#[sqlx::test]
async fn user_role_assignments_add_partial_invalid_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let alice = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &alice, "Alice").await;
    let ghost = UserId::new_unchecked("oidc", "ghost");
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_user_role_assignments(
        &arc_project,
        role,
        &[alice.clone(), ghost.clone()],
        &mut t,
    )
    .await
    .unwrap_err();
    t.commit().await.unwrap();
    assert!(
        matches!(
            err,
            AddUserRoleAssignmentsError::RoleAssignmentUserNotFound(_)
        ),
        "got {err:?}"
    );

    // Alice must NOT have been assigned despite being valid — the whole batch
    // was rejected.
    let page = Backend::list_direct_role_members_page(
        &project_id,
        role,
        Some(RoleMemberKind::User),
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page.members.len(), 0, "no partial write");
}

/// Assigning to a role that does not exist in the project is rejected with
/// `RoleIdNotFoundInProject` (→404).
#[sqlx::test]
async fn user_role_assignments_add_unknown_role_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let user_id = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &user_id, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let bogus_role = RoleId::new_random();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_user_role_assignments(&arc_project, bogus_role, &[user_id], &mut t)
        .await
        .unwrap_err();
    let AddUserRoleAssignmentsError::RoleIdNotFoundInProject(e) = err else {
        panic!("expected RoleIdNotFoundInProject, got {err:?}");
    };
    assert_eq!(e.role_id, bogus_role);
}

/// A user cannot be manually assigned to an externally-provided (e.g. LDAP)
/// role — its membership is provider-driven. Rejected with
/// `RoleNotManuallyAssignable`.
#[sqlx::test]
async fn user_role_assignments_add_external_role_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let ext_role = create_external_role(&state, &project_id, "ldap", "group-x").await;
    let user_id = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &user_id, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_user_role_assignments(&arc_project, ext_role, &[user_id], &mut t)
        .await
        .unwrap_err();
    let AddUserRoleAssignmentsError::RoleNotManuallyAssignable(e) = err else {
        panic!("expected RoleNotManuallyAssignable, got {err:?}");
    };
    assert_eq!(e.role_id, ext_role);
}

/// Empty input still validates the role (consistent with `add_role_members`):
/// adding to an unknown role with no members is a 404, not a silent success.
#[sqlx::test]
async fn user_role_assignments_add_empty_still_validates_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    // Empty input + unknown role → still 404, not Ok.
    let bogus_role = RoleId::new_random();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_user_role_assignments(&arc_project, bogus_role, &[], &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, AddUserRoleAssignmentsError::RoleIdNotFoundInProject(_)),
        "expected RoleIdNotFoundInProject, got {err:?}"
    );

    // Empty input + valid role → no members added, no error.
    let role = create_managed_role(&state, &project_id, "R").await;
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let res = Backend::add_user_role_assignments(&arc_project, role, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert!(res.added.is_empty());
}

/// Duplicate user ids in one request insert one row and are reported once.
/// Dedup lives in the backend-independent `*Ops` layer, so this goes through
/// the `*Ops` method (not the storage free fn, which trusts a unique set).
#[sqlx::test]
async fn user_role_assignments_add_deduplicates(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let alice = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &alice, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let res = Backend::add_user_role_assignments(
        &arc_project,
        role,
        &[alice.clone(), alice.clone()],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(res.added, vec![alice], "duplicate input reported once");
}

/// Duplicate user ids in one remove request delete the row once and are
/// reported once. Dedup lives in the `*Ops` layer (like the add path), so this
/// goes through the `*Ops` method, not the storage free fn.
#[sqlx::test]
async fn user_role_assignments_remove_deduplicates(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let alice = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &alice, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_user_role_assignments(&arc_project, role, std::slice::from_ref(&alice), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let res = Backend::remove_user_role_assignments(role, &[alice.clone(), alice.clone()], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(res.removed, vec![alice], "duplicate input reported once");
}

/// Deleting a user removes their role assignments (matching the OpenFGA
/// authorizer): `delete_user` returns the affected roles, and the user no
/// longer appears as a member.
#[sqlx::test]
async fn delete_user_removes_role_assignments(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let user_id = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &user_id, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_user_role_assignments(&arc_project, role, std::slice::from_ref(&user_id), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Sanity: the user is a member before deletion.
    let members_query = |kind| {
        Backend::list_direct_role_members_page(
            &project_id,
            role,
            kind,
            PaginationQuery {
                page_token: PageToken::NotSpecified,
                page_size: Some(50),
            },
            state.clone(),
        )
    };
    assert_eq!(
        members_query(Some(RoleMemberKind::User))
            .await
            .unwrap()
            .members
            .len(),
        1
    );

    // Delete the user — the affected role is reported.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let affected = Backend::delete_user(user_id.clone(), &mut t).await.unwrap();
    t.commit().await.unwrap();
    assert_eq!(affected.map(|d| d.affected_roles), Some(vec![role]));

    // The assignment is gone — the user is no longer a member.
    assert_eq!(
        members_query(Some(RoleMemberKind::User))
            .await
            .unwrap()
            .members
            .len(),
        0,
        "deleted user is no longer a role member"
    );
}

/// `remove_user_role_assignments_and_invalidate` evicts the user's cached
/// effective-roles entry, so a subsequent read on this instance reflects the
/// change immediately.
#[sqlx::test]
async fn user_role_assignments_and_invalidate_evicts_cache(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;
    let user_id = UserId::new_unchecked("oidc", "cache-user");
    provision_user(&state, &user_id, "Cache User").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    Backend::add_user_role_assignments_and_invalidate(
        &arc_project,
        role,
        std::slice::from_ref(&user_id),
        state.clone(),
    )
    .await
    .unwrap();

    // Warm the per-user effective-roles cache: U → {R}.
    let warmed = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(
        warmed
            .roles
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([role])
    );

    // Remove + invalidate: the cache entry must be evicted, and U has no roles.
    Backend::remove_user_role_assignments_and_invalidate(
        role,
        std::slice::from_ref(&user_id),
        state.clone(),
    )
    .await
    .unwrap();
    let after = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert!(
        !Arc::ptr_eq(&warmed, &after),
        "cache must be invalidated on assignment removal"
    );
    assert!(after.roles.is_empty(), "U has no roles after removal");
}

/// External provider sync must refuse the reserved `system`/`lakekeeper`
/// providers (they are catalog-managed). Enforced in the backend-independent
/// `*Ops` layer, so it holds for every sync entry point.
#[sqlx::test]
async fn sync_rejects_reserved_providers(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));

    for reserved in ["system", "lakekeeper"] {
        let ident = Arc::new(RoleIdent::new_unchecked(reserved, "group"));

        // Role-members sync: the role's ident is a reserved provider.
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let err = Backend::sync_role_members_by_ident(
            &project_id,
            &make_role(&ident, "Group"),
            &[make_user(&user_id, "Alice")],
            &mut t,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SyncRoleMembersError::ReservedRoleProvider(_)),
            "members sync for '{reserved}': {err:?}"
        );

        // User-assignment sync: the provider scope is reserved.
        let provider = RoleProviderId::new_unchecked(reserved);
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let err = Backend::sync_user_role_assignments_by_provider(
            make_user(&user_id, "Alice"),
            SyncFor::Caller,
            &project_id,
            &provider,
            &[make_role(&ident, "Group")],
            &mut t,
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SyncUserRoleAssignmentsError::ReservedRoleProvider(_)),
            "user sync for '{reserved}': {err:?}"
        );
    }
}

// ── paginated cold reads (management API) ──────────────────────────────

/// `list_direct_user_roles_page` keyset-paginates a user's direct role assignments:
/// each assigned role appears exactly once across pages, page sizes are exact,
/// and the final page carries no continuation token.
#[sqlx::test]
async fn list_direct_user_roles_page_paginates(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    // Assign the user to three roles in the project.
    let idents = [
        Arc::new(RoleIdent::new_unchecked("ldap", "group-1")),
        Arc::new(RoleIdent::new_unchecked("ldap", "group-2")),
        Arc::new(RoleIdent::new_unchecked("ldap", "group-3")),
    ];
    let roles: Vec<_> = idents
        .iter()
        .enumerate()
        .map(|(n, i)| make_role(i, ["Group 1", "Group 2", "Group 3"][n]))
        .collect();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Ground truth: the full set of assigned role ids (the cached reader is
    // transitive, but here every assignment is direct so the sets coincide).
    let ground_truth: std::collections::HashSet<Uuid> =
        Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
            .await
            .unwrap()
            .roles
            .into_iter()
            .map(|r| *r.role_id)
            .collect();
    assert_eq!(ground_truth.len(), 3);

    // Page 1: two entries + a continuation token.
    let page1 = Backend::list_direct_user_roles_page(
        &project_id,
        &user_id,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap()
    .expect("seeded user exists");
    assert_eq!(page1.entries.len(), 2);
    let token = page1.next_page_token.clone().expect("page 1 has a token");

    // Page 2: the remaining entry. Per the house keyset convention
    // (`list_users`), a non-empty page always carries a token — the client
    // pages until it receives an EMPTY page, not until the token is absent
    // on a partial page.
    let page2 = Backend::list_direct_user_roles_page(
        &project_id,
        &user_id,
        PaginationQuery {
            page_token: PageToken::Present(token),
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap()
    .expect("seeded user exists");
    assert_eq!(page2.entries.len(), 1);
    let token = page2
        .next_page_token
        .clone()
        .expect("page 2 still has a token");

    // Page 3: empty, and now the token is absent — pagination is drained.
    let page3 = Backend::list_direct_user_roles_page(
        &project_id,
        &user_id,
        PaginationQuery {
            page_token: PageToken::Present(token),
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap()
    .expect("seeded user exists");
    assert_eq!(page3.entries.len(), 0);
    assert_eq!(page3.next_page_token, None);

    // Union across the non-empty pages == ground truth, with no duplicates.
    let union: std::collections::HashSet<Uuid> = page1
        .entries
        .iter()
        .chain(&page2.entries)
        .map(|e| *e.role_id)
        .collect();
    assert_eq!(union.len(), 3, "no role appears on two pages");
    assert_eq!(union, ground_truth);

    // Each entry carries the role's display name, sourced from `role.name`.
    let names: std::collections::HashSet<String> = page1
        .entries
        .iter()
        .chain(&page2.entries)
        .map(|e| e.name.clone())
        .collect();
    assert_eq!(
        names,
        ["Group 1", "Group 2", "Group 3"]
            .into_iter()
            .map(String::from)
            .collect()
    );
}

/// A continuation page token must NOT bypass the unknown-user check. If the
/// user is deleted between page 1 and page 2 (a race, or a forged token for a
/// since-deleted user), the empty page 2 must still resolve to `None` (the
/// handler 404s) rather than a `Some(empty page)` that hides the deletion.
#[sqlx::test]
async fn page_1_exists_user_deleted_page_2_should_404(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    // Assign the user to two roles so page 1 (size 1) returns an entry + token.
    let idents = [
        Arc::new(RoleIdent::new_unchecked("ldap", "group-1")),
        Arc::new(RoleIdent::new_unchecked("ldap", "group-2")),
    ];
    let roles: Vec<_> = idents
        .iter()
        .enumerate()
        .map(|(n, i)| make_role(i, ["Group 1", "Group 2"][n]))
        .collect();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Page 1: one entry + a continuation token (proves the user exists now).
    let page1 = Backend::list_direct_user_roles_page(
        &project_id,
        &user_id,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(1),
        },
        state.clone(),
    )
    .await
    .unwrap()
    .expect("seeded user exists");
    assert_eq!(page1.entries.len(), 1);
    let token = page1.next_page_token.clone().expect("page 1 has a token");

    // The user is deleted between pages (cascades away their assignments).
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::delete_user((*user_id).clone(), &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Page 2 with the carried token must NOT short-circuit on the token: the
    // user is gone, so the reader returns None (→ 404), not Some(empty).
    let page2 = Backend::list_direct_user_roles_page(
        &project_id,
        &user_id,
        PaginationQuery {
            page_token: PageToken::Present(token),
            page_size: Some(1),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert!(page2.is_none());
}

/// `list_direct_role_members_page` merges user members (`role_assignment`) and role
/// members (`role_membership`) into one keyset-paginated listing: every member
/// of either kind appears exactly once across pages — including across the
/// user/role type boundary mid-pagination — and the union equals the inserted
/// set.
#[sqlx::test]
async fn list_direct_role_members_page_merges_users_and_roles(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "R").await;
    let ma = create_managed_role(&state, &project_id, "ma").await;
    let mb = create_managed_role(&state, &project_id, "mb").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    // Two role members of R.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project, parent, &[ma, mb], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Two user members of R (matched to the existing managed role by ident).
    let _r_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "R"));
    let u1 = Arc::new(UserId::new_unchecked("oidc", "u1"));
    let u2 = Arc::new(UserId::new_unchecked("oidc", "u2"));
    add_users_to_managed_role(&state, &project_id, "R", &[(&u1, "U1"), (&u2, "U2")]).await;

    let expected: std::collections::HashSet<UserOrRoleId> = [
        UserOrRoleId::User((*u1).clone()),
        UserOrRoleId::User((*u2).clone()),
        UserOrRoleId::Role(ma),
        UserOrRoleId::Role(mb),
    ]
    .into_iter()
    .collect();

    // Drain all pages at page_size 2 (4 members → 2 full pages + 1 empty).
    let mut got: Vec<UserOrRoleId> = Vec::new();
    let mut token = PageToken::NotSpecified;
    let mut pages = 0;
    loop {
        let page = Backend::list_direct_role_members_page(
            &project_id,
            parent,
            None,
            PaginationQuery {
                page_token: token,
                page_size: Some(2),
            },
            state.clone(),
        )
        .await
        .unwrap();
        pages += 1;
        if page.members.is_empty() {
            assert_eq!(page.next_page_token, None, "drained page has no token");
            break;
        }
        for member in &page.members {
            got.push(member_subject(member));
        }
        token = PageToken::Present(page.next_page_token.expect("non-empty page has a token"));
    }

    assert_eq!(pages, 3, "two full pages of 2 then one empty page");
    assert_eq!(got.len(), 4, "no member appears on two pages");
    let union: std::collections::HashSet<UserOrRoleId> = got.into_iter().collect();
    assert_eq!(union, expected);
}

/// `?type=` restricts the merged listing to one member kind: `User` returns
/// only user members, `Role` only member roles.
#[sqlx::test]
async fn list_direct_role_members_page_type_filter(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "R").await;
    let ma = create_managed_role(&state, &project_id, "ma").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project, parent, &[ma], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let _r_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "R"));
    let u1 = Arc::new(UserId::new_unchecked("oidc", "u1"));
    add_users_to_managed_role(&state, &project_id, "R", &[(&u1, "U1")]).await;

    let users_only = Backend::list_direct_role_members_page(
        &project_id,
        parent,
        Some(RoleMemberKind::User),
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(users_only.members.len(), 1);
    // The JOIN hydrates the user member's identity in one query (raw nullable
    // name, here the synced "U1"; no email; type Human).
    assert_eq!(
        users_only.members[0],
        CatalogRoleMember::User(UserMembershipEntry {
            user_id: (*u1).clone(),
            name: Some("U1".to_string()),
            email: None,
            user_type: UserType::Human,
        })
    );

    let roles_only = Backend::list_direct_role_members_page(
        &project_id,
        parent,
        Some(RoleMemberKind::Role),
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(roles_only.members.len(), 1);
    // The role member is hydrated with its ident (lakekeeper/ma) and name.
    let CatalogRoleMember::Role(role_member) = &roles_only.members[0] else {
        panic!("expected a role member, got {:?}", roles_only.members[0]);
    };
    assert_eq!(role_member.role_id, ma);
    assert_eq!(role_member.name, "ma");
    assert_eq!(
        role_member.role_ident.as_ref(),
        &RoleIdent::new_unchecked("lakekeeper", "ma")
    );
}

/// Project scoping: listing members of a role while passing a different
/// project's id returns nothing — the role does not belong to that project.
#[sqlx::test]
async fn list_direct_role_members_page_scoped_to_project(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_a = make_project(&state).await;
    let project_b = make_project(&state).await;
    let parent = create_managed_role(&state, &project_a, "R").await;
    let ma = create_managed_role(&state, &project_a, "ma").await;
    let arc_a: ArcProjectId = Arc::new(project_a.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_a, parent, &[ma], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Correct project: the member is visible.
    let in_a = Backend::list_direct_role_members_page(
        &project_a,
        parent,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(in_a.members.len(), 1);

    // Wrong project: the role is not in B, so the listing is empty.
    let in_b = Backend::list_direct_role_members_page(
        &project_b,
        parent,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(in_b.members.len(), 0);
    assert_eq!(in_b.next_page_token, None);
}

/// `list_direct_user_roles_page` is project-scoped: a user assigned to roles in two
/// projects sees only the roles of the requested project.
#[sqlx::test]
async fn list_direct_user_roles_page_scoped_to_project(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_a = make_project(&state).await;
    let project_b = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");
    let a_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-a"));
    let b_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-b"));

    for (proj, ident, name) in [
        (&project_a, &a_ident, "Group A"),
        (&project_b, &b_ident, "Group B"),
    ] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::sync_user_role_assignments_by_provider(
            user.clone(),
            SyncFor::Caller,
            proj,
            &provider,
            &[make_role(ident, name)],
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
    }

    let in_a = Backend::list_direct_user_roles_page(
        &project_a,
        &user_id,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap()
    .expect("seeded user exists");
    assert_eq!(in_a.entries.len(), 1, "only the project-A role is returned");
}

/// `list_direct_role_member_of_page` keyset-paginates the direct roles a role is a
/// member of: each appears once across pages, the final non-empty page still
/// carries a token, and the drained page is empty with no token.
#[sqlx::test]
async fn list_direct_role_member_of_page_paginates(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let child = create_managed_role(&state, &project_id, "child").await;
    let p1 = create_managed_role(&state, &project_id, "p1").await;
    let p2 = create_managed_role(&state, &project_id, "p2").await;
    let p3 = create_managed_role(&state, &project_id, "p3").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    // child becomes a member of all three parents → child has 3 parents.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for p in [p1, p2, p3] {
        Backend::add_role_members(&arc_project, p, &[child], &mut t)
            .await
            .unwrap();
    }
    t.commit().await.unwrap();

    let expected: std::collections::HashSet<Uuid> = [p1, p2, p3].iter().map(|r| **r).collect();

    let page1 = Backend::list_direct_role_member_of_page(
        &project_id,
        child,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page1.entries.len(), 2);
    let token = page1.next_page_token.clone().expect("page 1 has a token");

    let page2 = Backend::list_direct_role_member_of_page(
        &project_id,
        child,
        PaginationQuery {
            page_token: PageToken::Present(token),
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page2.entries.len(), 1);
    let token = page2
        .next_page_token
        .clone()
        .expect("page 2 still has a token");

    let page3 = Backend::list_direct_role_member_of_page(
        &project_id,
        child,
        PaginationQuery {
            page_token: PageToken::Present(token),
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page3.entries.len(), 0);
    assert_eq!(page3.next_page_token, None);

    let union: std::collections::HashSet<Uuid> = page1
        .entries
        .iter()
        .chain(&page2.entries)
        .map(|e| *e.role_id)
        .collect();
    assert_eq!(union.len(), 3, "no parent appears on two pages");
    assert_eq!(union, expected);

    // Each entry carries the parent role's display name, sourced from `role.name`.
    let names: std::collections::HashSet<String> = page1
        .entries
        .iter()
        .chain(&page2.entries)
        .map(|e| e.name.clone())
        .collect();
    assert_eq!(
        names,
        ["p1", "p2", "p3"].into_iter().map(String::from).collect()
    );
}

// ── role_membership graph ──────────────────────────────────────────────

#[sqlx::test]
async fn role_membership_add_is_idempotent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let child = create_managed_role(&state, &project_id, "child").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    // First add — the child is the actually-added member.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::add_role_members(&project_id, parent, &[child], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(first.added, vec![child]);

    // Second add — a no-op: nothing was newly added, so the delta is empty.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let second = Backend::add_role_members(&project_id, parent, &[child], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(second.added, Vec::<RoleId>::new());

    // The parent's direct members reflect the (idempotent) adds.
    let members =
        Backend::list_role_memberships(parent, RoleMembershipDirection::Members, state.clone())
            .await
            .unwrap();
    assert_eq!(
        members.iter().map(|m| m.role_id).collect::<Vec<_>>(),
        vec![child]
    );
    // The child is a lakekeeper-managed role, so it is manually assignable.
    assert_eq!(members.len(), 1);
    assert!(members[0].is_catalog_managed());
    // The edge's creation timestamp is populated from `role_membership.created_at`.
    // Use a wide window (not `<= now()`) to tolerate DB-vs-host clock skew.
    assert!(
        (chrono::Utc::now() - members[0].created_at)
            .num_seconds()
            .abs()
            < 3600,
        "created_at should be a recent timestamp, got {}",
        members[0].created_at
    );
}

#[sqlx::test]
async fn role_membership_direct_cycle_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let a = create_managed_role(&state, &project_id, "a").await;
    let b = create_managed_role(&state, &project_id, "b").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    // a -> b
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project_id, a, &[b], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // b -> a must be rejected as a cycle.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, b, &[a], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipCycle(cycle) = err else {
        panic!("expected RoleMembershipCycle, got {err:?}");
    };
    assert_eq!(cycle.parent_role_id, b);
    assert_eq!(cycle.member_role_id, a);
}

#[sqlx::test]
async fn role_membership_self_cycle_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let a = create_managed_role(&state, &project_id, "a").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, a, &[a], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipCycle(cycle) = err else {
        panic!("expected RoleMembershipCycle, got {err:?}");
    };
    assert_eq!(cycle.parent_role_id, a);
    assert_eq!(cycle.member_role_id, a);
}

#[sqlx::test]
async fn role_membership_transitive_cycle_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let a = create_managed_role(&state, &project_id, "a").await;
    let b = create_managed_role(&state, &project_id, "b").await;
    let c = create_managed_role(&state, &project_id, "c").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    // a -> b, b -> c
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project_id, a, &[b], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&project_id, b, &[c], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // c -> a closes a depth-3 cycle and must be rejected.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, c, &[a], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipCycle(cycle) = err else {
        panic!("expected RoleMembershipCycle, got {err:?}");
    };
    assert_eq!(cycle.parent_role_id, c);
    assert_eq!(cycle.member_role_id, a);
}

/// The default limit (10) is enforced through the public trait path
/// (`Backend::add_role_members`), which reads
/// `CONFIG.role.max_nesting_depth` — proving the config is wired end-to-end,
/// not just the free fn. A 10-edge chain is allowed; the 11th edge is rejected.
#[sqlx::test]
async fn role_membership_default_depth_enforced_via_trait_path(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let mut roles = Vec::new();
    for i in 0..=11 {
        roles.push(create_managed_role(&state, &project_id, &format!("r{i}")).await);
    }
    let project_id: ArcProjectId = Arc::new(project_id);

    // r0 -> r1 -> ... -> r10 == 10 edges, exactly the default limit → all allowed.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for i in 0..10 {
        Backend::add_role_members(&project_id, roles[i], &[roles[i + 1]], &mut t)
            .await
            .unwrap();
    }
    t.commit().await.unwrap();

    // r10 -> r11 would be the 11th edge → rejected by the default max of 10.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, roles[10], &[roles[11]], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipDepthExceeded(e) = err else {
        panic!("expected RoleMembershipDepthExceeded, got {err:?}");
    };
    assert_eq!(e.parent_role_id, roles[10]);
    assert_eq!(e.member_role_id, roles[11]);
    assert_eq!(e.max_depth, 10);
}

/// Links `roles` into a chain, each role a member of the one before it, in one transaction.
async fn link_chain(state: &CatalogState, project_id: &ArcProjectId, roles: &[RoleId]) {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    for pair in roles.windows(2) {
        Backend::add_role_members(project_id, pair[0], &[pair[1]], &mut t)
            .await
            .unwrap();
    }
    t.commit().await.unwrap();
}

async fn create_managed_roles(
    state: &CatalogState,
    project_id: &ProjectId,
    prefix: &str,
    count: usize,
) -> Vec<RoleId> {
    let mut roles = Vec::new();
    for i in 0..count {
        roles.push(create_managed_role(state, project_id, &format!("{prefix}{i}")).await);
    }
    roles
}

/// Depth counts edges on both sides of the new edge. With the default limit of 10, neither side
/// alone exceeds it: five edges lie above the parent and five below the member. Adding the
/// edge between them makes a chain of 11, so it is rejected, while a shorter side is accepted.
#[sqlx::test]
async fn role_membership_depth_counts_both_directions(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    // above[0] -> ... -> above[5] is the parent: five edges above it.
    let above = create_managed_roles(&state, &project_id, "above", 6).await;
    // below[0] -> ... -> below[5] is the member: five edges below it.
    let below = create_managed_roles(&state, &project_id, "below", 6).await;
    // One edge below the member only: a chain of 5 + 1 + 1 = 7 edges.
    let short = create_managed_roles(&state, &project_id, "short", 2).await;
    let project_id: ArcProjectId = Arc::new(project_id);
    link_chain(&state, &project_id, &above).await;
    link_chain(&state, &project_id, &below).await;
    link_chain(&state, &project_id, &short).await;

    let parent = above[5];
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, parent, &[below[0]], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipDepthExceeded(e) = err else {
        panic!("expected RoleMembershipDepthExceeded, got {err:?}");
    };
    assert_eq!(e.parent_role_id, parent);
    assert_eq!(e.member_role_id, below[0]);
    assert_eq!(e.max_depth, 10);
    drop(t);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let added = Backend::add_role_members(&project_id, parent, &[short[0]], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(added.added, vec![short[0]]);
}

/// A multi-member add is all-or-nothing: if one member would exceed the limit, the whole batch
/// is rejected, naming that member, and no edge is written, not even the one within the limit.
#[sqlx::test]
async fn role_membership_depth_batch_is_all_or_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let shallow = create_managed_role(&state, &project_id, "shallow").await;
    // deep -> d1 -> ... -> d10: ten edges below `deep`, so any parent of it makes eleven.
    let deep_chain = create_managed_roles(&state, &project_id, "deep", 11).await;
    let project_id: ArcProjectId = Arc::new(project_id);
    link_chain(&state, &project_id, &deep_chain).await;
    let deep = deep_chain[0];

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, parent, &[shallow, deep], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleMembershipDepthExceeded(e) = err else {
        panic!("expected RoleMembershipDepthExceeded, got {err:?}");
    };
    assert_eq!(e.parent_role_id, parent);
    assert_eq!(e.member_role_id, deep);
    assert_eq!(e.max_depth, 10);
    drop(t);

    let members =
        Backend::list_role_memberships(parent, RoleMembershipDirection::Members, state.clone())
            .await
            .unwrap();
    assert!(members.is_empty(), "the edge within the limit was written");
}

/// The reader returns the whole upward closure flat, not just the direct parent.
///
/// Flat is the point: a consumer that turns these into direct links needs every level,
/// because a chain that skips one stops resolving there. The seed role is excluded — the
/// caller already has it — and a role nested in nothing yields an empty set rather than
/// an error, which is what makes the common case free of special handling.
#[sqlx::test]
async fn role_ancestors_are_the_whole_chain_flattened(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let grandparent = create_managed_role(&state, &project_id, "grandparent").await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let leaf = create_managed_role(&state, &project_id, "leaf").await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());

    // grandparent has member parent; parent has member leaf.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, grandparent, &[parent], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, parent, &[leaf], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // One call, both seeds, and each closure attributed to the role it belongs to. A
    // union of the two would answer neither question: `grandparent` is an ancestor of
    // `leaf` and of nothing at all from its own row.
    let by_seed = Backend::list_role_ancestors_impl(&[leaf, grandparent], state.clone())
        .await
        .unwrap();

    let leaf_ancestors = &by_seed[&leaf];
    let ids: HashSet<RoleId> = leaf_ancestors.iter().map(|r| r.role_id).collect();
    assert_eq!(
        ids,
        HashSet::from([parent, grandparent]),
        "both levels above the leaf, and not the leaf itself"
    );

    // Every entry carries what an external authorizer names a role by.
    let parent_entry = leaf_ancestors
        .iter()
        .find(|r| r.role_id == parent)
        .expect("the direct parent is in the closure");
    assert_eq!(parent_entry.role_ident.source_id().as_str(), "parent");
    assert_eq!(parent_entry.project_id.as_ref(), &project_id);

    assert_eq!(
        by_seed[&grandparent].len(),
        0,
        "the top of the chain is nested in nothing"
    );
    assert_eq!(
        by_seed.len(),
        2,
        "one entry per requested role, so `nested in nothing` is an answer and not a gap"
    );

    // The middle of the chain, asked on its own.
    let only_parent = Backend::list_role_ancestors_impl(&[parent], state.clone())
        .await
        .unwrap();
    assert_eq!(
        only_parent[&parent]
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([grandparent]),
        "asking about one role is the same call with a one-element slice"
    );
}

/// The closure is a set over a DAG, not a walk up one chain.
///
/// A role can be a member of several roles at the same level, and two roles can share an
/// ancestor. Both are what "flat set" means; a chain test cannot tell a correct
/// implementation from one that follows a single parent per level.
#[sqlx::test]
async fn role_ancestors_cover_multiple_parents_and_a_shared_ancestor(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());
    let top = create_managed_role(&state, &project_id, "top").await;
    let left = create_managed_role(&state, &project_id, "left").await;
    let right = create_managed_role(&state, &project_id, "right").await;
    let leaf = create_managed_role(&state, &project_id, "leaf").await;
    let sibling = create_managed_role(&state, &project_id, "sibling").await;

    // top -> {left, right}; left -> leaf; right -> leaf (diamond); right -> sibling.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, top, &[left, right], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, left, &[leaf], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, right, &[leaf, sibling], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let by_seed = Backend::list_role_ancestors_impl(&[leaf, sibling], state.clone())
        .await
        .unwrap();

    // Both parents, and the shared grandparent exactly once despite two paths to it.
    let leaf_ancestors: Vec<RoleId> = by_seed[&leaf].iter().map(|r| r.role_id).collect();
    assert_eq!(
        leaf_ancestors.iter().copied().collect::<HashSet<_>>(),
        HashSet::from([left, right, top]),
    );
    assert_eq!(
        leaf_ancestors.len(),
        3,
        "`top` is reachable via both `left` and `right` but appears once"
    );
    assert_eq!(
        by_seed[&sibling]
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([right, top]),
        "the second seed gets its own closure, not the first seed's"
    );
}

/// A role id nobody created answers an empty set, and a repeated seed collapses.
///
/// The empty answer is the documented precondition: it cannot be told apart from a role
/// nested in nothing, which is safe only because callers pass roles they already resolved.
#[sqlx::test]
async fn role_ancestors_handle_unknown_and_repeated_seeds(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let leaf = create_managed_role(&state, &project_id, "leaf").await;
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, parent, &[leaf], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let unknown = RoleId::new_random();
    let by_seed = Backend::list_role_ancestors_impl(&[leaf, unknown, leaf], state.clone())
        .await
        .unwrap();

    assert_eq!(by_seed.len(), 2, "a repeated seed collapses to one entry");
    assert_eq!(
        by_seed[&leaf].iter().map(|r| r.role_id).collect::<Vec<_>>(),
        vec![parent],
        "the repeated seed's ancestors are not duplicated"
    );
    assert_eq!(
        by_seed[&unknown].len(),
        0,
        "a role that does not exist is present with an empty set, not absent"
    );
}

#[sqlx::test]
async fn effective_roles_resolve_ancestor_closure_depth_3(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let grandparent = create_managed_role(&state, &project_id, "grandparent").await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let leaf = create_managed_role(&state, &project_id, "leaf").await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());

    // Membership edges (member -> parent):
    //   grandparent has member parent
    //   parent      has member leaf
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, grandparent, &[parent], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, parent, &[leaf], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Assign a user DIRECTLY to leaf only. `sync_role_members_by_ident`
    // upserts by (provider_id, source_id, project_id); the leaf role was
    // created via `create_managed_role` with the lakekeeper provider and
    // source_id == name, so this matches the existing role and inserts a
    // real role_assignment(user, leaf) row (provisioning the user too).
    let leaf_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "leaf"));
    let _leaf_role = make_role(&leaf_ident, "leaf");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let sync = add_users_to_managed_role(&state, &project_id, "leaf", &[(&user_id, "Alice")]).await;
    // Sanity: the upsert matched the existing leaf role, not a new one.
    assert_eq!(sync.added.len(), 1, "exactly one member added to leaf");

    let result = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();

    let actual_set: HashSet<RoleId> = result.roles.iter().map(|r| r.role_id).collect();
    assert_eq!(actual_set, HashSet::from([leaf, parent, grandparent]));
}

/// Regression lock: transitively-acquired (ancestor) roles must NOT inject
/// phantom `provider_sync_times` entries.
///
/// `provider_sync_times` is built solely from the user's own
/// `role_assignment_sync` rows (the `UNION ALL` block plus the
/// `LEFT JOIN role_assignment_sync` in the `assigned` CTE). Ancestor roles
/// are reached purely via `role_membership` edges, which Task 2 restricts to
/// catalog-managed (lakekeeper) roles — these are never written to
/// `role_assignment_sync`. So even though the user gains `parent` and
/// `grandparent` transitively, no sync metadata is fabricated for them.
///
/// Here the user is provisioned + assigned to `leaf` via
/// `sync_role_members_by_ident`, which writes the per-role `role_members_sync`
/// log, NOT the per-(user, project, provider) `role_assignment_sync` log that
/// `provider_sync_times` reads from. Hence `provider_sync_times` is exactly
/// empty.
#[sqlx::test]
async fn effective_roles_transitive_roles_add_no_phantom_sync_times(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let grandparent = create_managed_role(&state, &project_id, "grandparent").await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let leaf = create_managed_role(&state, &project_id, "leaf").await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());

    // Membership edges (member -> parent), all catalog-managed roles:
    //   grandparent has member parent
    //   parent      has member leaf
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, grandparent, &[parent], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&arc_project_id, parent, &[leaf], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Assign the user DIRECTLY to leaf only (matches the existing
    // lakekeeper-managed leaf role created above). `sync_role_members_by_ident`
    // writes `role_members_sync` (per-role), never `role_assignment_sync`
    // (per-user/project/provider), so the user has NO direct provider-sync state.
    let leaf_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "leaf"));
    let _leaf_role = make_role(&leaf_ident, "leaf");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let sync = add_users_to_managed_role(&state, &project_id, "leaf", &[(&user_id, "Alice")]).await;
    // Sanity: the upsert matched the existing leaf role, not a new one.
    assert_eq!(sync.added.len(), 1, "exactly one member added to leaf");

    let result = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();

    // The effective role set is EXACTLY the full ancestor closure.
    let actual_set: HashSet<RoleId> = result.roles.iter().map(|r| r.role_id).collect();
    assert_eq!(actual_set, HashSet::from([leaf, parent, grandparent]));

    // The transitive roles add NO provider-sync entries. The user has no
    // `role_assignment_sync` rows at all, so the result is exactly empty.
    assert!(
        result.provider_sync_times.is_empty(),
        "transitive roles must not inject phantom provider_sync_times; got {:?}",
        result.provider_sync_times
    );
}

#[sqlx::test]
async fn role_membership_remove_is_idempotent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let child = create_managed_role(&state, &project_id, "child").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    // Removing a non-existent edge is Ok (no-op): nothing was removed, so the delta is empty.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let noop = Backend::remove_role_members(parent, &[child], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(noop.removed, Vec::<RoleId>::new());

    // Add the edge, then remove it.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project_id, parent, &[child], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(
        Backend::list_role_memberships(parent, RoleMembershipDirection::Members, state.clone())
            .await
            .unwrap()
            .iter()
            .map(|m| m.role_id)
            .collect::<Vec<_>>(),
        vec![child]
    );

    // Removing the present edge — the child is the actually-removed member.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed = Backend::remove_role_members(parent, &[child], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(removed.removed, vec![child]);

    // The parent's direct members are now empty.
    assert_eq!(
        Backend::list_role_memberships(parent, RoleMembershipDirection::Members, state.clone())
            .await
            .unwrap()
            .iter()
            .map(|m| m.role_id)
            .collect::<Vec<_>>(),
        Vec::<RoleId>::new()
    );

    // Removing again is a no-op: the delta is empty.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let second = Backend::remove_role_members(parent, &[child], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(second.removed, Vec::<RoleId>::new());
}

#[sqlx::test]
async fn role_membership_cross_project_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_a = make_project(&state).await;
    let project_b = make_project(&state).await;
    let parent = create_managed_role(&state, &project_a, "parent").await;
    // Member lives in a different project than `parent`.
    let foreign_member = create_managed_role(&state, &project_b, "member").await;
    let project_a: ArcProjectId = Arc::new(project_a);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_a, parent, &[foreign_member], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleIdNotFoundInProject(e) = err else {
        panic!("expected RoleIdNotFoundInProject, got {err:?}");
    };
    // The foreign-project MEMBER is the role reported as not-found (not the parent).
    assert_eq!(e.role_id, foreign_member);
    assert_eq!(e.project_id.as_ref(), project_a.as_ref());
}

#[sqlx::test]
async fn role_membership_external_provider_member_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    // An externally-provided (LDAP) role is not catalog-managed, so it cannot
    // be added as a member — only lakekeeper/system roles may nest.
    let external = create_external_role(&state, &project_id, "ldap", "ext-group").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, parent, &[external], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleNotManuallyAssignable(e) = err else {
        panic!("expected RoleNotManuallyAssignable, got {err:?}");
    };
    assert_eq!(e.role_id, external);
    assert_eq!(e.provider_id, RoleProviderId::new_unchecked("ldap"));
}

#[sqlx::test]
async fn role_membership_add_dedups_batch(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let b = create_managed_role(&state, &project_id, "b").await;
    let c = create_managed_role(&state, &project_id, "c").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    // Batch containing a duplicate member id — deduped, each edge inserted once.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project_id, parent, &[b, c, b], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let members: HashSet<RoleId> =
        Backend::list_role_memberships(parent, RoleMembershipDirection::Members, state.clone())
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.role_id)
            .collect();
    assert_eq!(members, HashSet::from([b, c]));
}

#[sqlx::test]
async fn role_membership_list_parents_direct(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent1 = create_managed_role(&state, &project_id, "parent1").await;
    let parent2 = create_managed_role(&state, &project_id, "parent2").await;
    let member = create_managed_role(&state, &project_id, "member").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project_id, parent1, &[member], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&project_id, parent2, &[member], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let parents: HashSet<RoleId> =
        Backend::list_role_memberships(member, RoleMembershipDirection::MemberOf, state.clone())
            .await
            .unwrap()
            .into_iter()
            .map(|m| m.role_id)
            .collect();
    assert_eq!(parents, HashSet::from([parent1, parent2]));
}

#[sqlx::test]
async fn role_membership_parent_not_found_rejected(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let member = create_managed_role(&state, &project_id, "member").await;
    // A parent role id that does not exist in this project.
    let missing_parent = RoleId::new_random();
    let project_id: ArcProjectId = Arc::new(project_id);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, missing_parent, &[member], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleIdNotFoundInProject(e) = err else {
        panic!("expected RoleIdNotFoundInProject, got {err:?}");
    };
    // The MISSING PARENT is the role reported as not-found.
    assert_eq!(e.role_id, missing_parent);
}

#[sqlx::test]
async fn role_membership_add_empty_members_still_validates_parent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let missing_parent = RoleId::new_random();
    let project_id: ArcProjectId = Arc::new(project_id);

    // An empty member list is a no-op, but the parent must still be validated:
    // an unknown parent is rejected, not silently accepted.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::add_role_members(&project_id, missing_parent, &[], &mut t)
        .await
        .unwrap_err();
    let AddRoleMembersError::RoleIdNotFoundInProject(e) = err else {
        panic!("expected RoleIdNotFoundInProject, got {err:?}");
    };
    assert_eq!(e.role_id, missing_parent);
}

#[sqlx::test]
async fn role_membership_empty_input_is_noop(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let project_id: ArcProjectId = Arc::new(project_id);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&project_id, parent, &[], &mut t)
        .await
        .unwrap();
    Backend::remove_role_members(parent, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert!(
        Backend::list_role_memberships(parent, RoleMembershipDirection::Members, state.clone())
            .await
            .unwrap()
            .is_empty()
    );
}

#[sqlx::test]
async fn edge_change_invalidates_deep_descendant_user(pool: TestPool) {
    migrate(&pool).await;
    // top <- mid <- leaf; user assigned to leaf. Adding the top<-mid edge must
    // invalidate the user even though they are a DEPTH-2 descendant of `mid`,
    // exercising the recursive descendant closure (not just depth-1).
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let top = create_managed_role(&state, &project_id, "top").await;
    let mid = create_managed_role(&state, &project_id, "mid").await;
    let leaf = create_managed_role(&state, &project_id, "leaf").await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());

    // mid has member leaf.
    Backend::add_role_members_and_invalidate(&arc_project_id, mid, &[leaf], state.clone())
        .await
        .unwrap();

    // Assign user to leaf (matches the lakekeeper-managed `leaf` role above).
    let leaf_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "leaf"));
    let _leaf_role = make_role(&leaf_ident, "leaf");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "deep-descendant-user"));
    add_users_to_managed_role(&state, &project_id, "leaf", &[(&user_id, "Deep")]).await;

    // Warm: U effective = {leaf, mid}.
    let warmed = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(
        warmed
            .roles
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([leaf, mid])
    );

    // Add top <- mid. descendants(mid) = {mid, leaf}; U (on leaf) must be invalidated.
    Backend::add_role_members_and_invalidate(&arc_project_id, top, &[mid], state.clone())
        .await
        .unwrap();

    let after = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert!(
        !Arc::ptr_eq(&warmed, &after),
        "deep (depth-2) descendant user must be invalidated"
    );
    assert_eq!(
        after
            .roles
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([leaf, mid, top])
    );
}

#[sqlx::test]
async fn role_membership_remove_and_invalidate_evicts(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let child = create_managed_role(&state, &project_id, "child").await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());

    Backend::add_role_members_and_invalidate(&arc_project_id, parent, &[child], state.clone())
        .await
        .unwrap();

    let child_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "child"));
    let _child_role = make_role(&child_ident, "child");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "remove-invalidation-user"));
    add_users_to_managed_role(&state, &project_id, "child", &[(&user_id, "U")]).await;

    // Warm: U effective = {child, parent}.
    let warmed = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(
        warmed
            .roles
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([child, parent])
    );

    // Remove the edge + invalidate. U loses the transitively-acquired `parent`.
    Backend::remove_role_members_and_invalidate(parent, &[child], state.clone())
        .await
        .unwrap();

    let after = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert!(
        !Arc::ptr_eq(&warmed, &after),
        "cache must be invalidated on edge removal"
    );
    assert_eq!(
        after
            .roles
            .iter()
            .map(|r| r.role_id)
            .collect::<HashSet<_>>(),
        HashSet::from([child])
    );
}

// ── sync_role_members_by_ident ─────────────────────────────────────────

#[sqlx::test]
async fn role_members_initial_sync(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-engineers"));
    let role = make_role(&role_ident, "Engineers");
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let u2 = Arc::new(UserId::new_unchecked("oidc", "bob"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[make_user(&u1, "Alice"), make_user(&u2, "Bob")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(
        result.added.len(),
        2,
        "both members should be added on first sync"
    );
    assert_eq!(result.removed.len(), 0);
    assert!(result.synced_at <= chrono::Utc::now());

    let added_ids: HashSet<_> = result.added.iter().map(|u| &u.user_id).collect();
    assert!(added_ids.contains(&u1));
    assert!(added_ids.contains(&u2));

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(list.members.len(), 2);
    assert!(list.last_synced_at.is_some());
}

#[sqlx::test]
async fn role_members_incremental_add_and_remove(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-ops"));
    let role = make_role(&role_ident, "Ops");
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let u2 = Arc::new(UserId::new_unchecked("oidc", "bob"));
    let u3 = Arc::new(UserId::new_unchecked("oidc", "carol"));

    // First sync: [u1, u2]
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[make_user(&u1, "Alice"), make_user(&u2, "Bob")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Second sync: [u2, u3] — removes u1, adds u3
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[make_user(&u2, "Bob"), make_user(&u3, "Carol")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 1);
    assert_eq!(result.added[0].user_id, u3);
    assert_eq!(result.removed.len(), 1);
    assert_eq!(result.removed[0].user_id, u1);

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    let member_ids: HashSet<_> = list.members.iter().map(|u| &u.user_id).collect();
    assert!(member_ids.contains(&u2));
    assert!(member_ids.contains(&u3));
    assert!(!member_ids.contains(&u1));
}

#[sqlx::test]
async fn role_members_empty_clears_all(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-empty"));
    let role = make_role(&role_ident, "Group");
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let u2 = Arc::new(UserId::new_unchecked("oidc", "bob"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[make_user(&u1, "Alice"), make_user(&u2, "Bob")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(&project_id, &role, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 2);

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(list.members.len(), 0);
    // The sync record must survive even when the member list is empty —
    // callers need to know "we synced and found no members".
    assert_eq!(
        list.last_synced_at,
        Some(result.synced_at),
        "last_synced_at must be present after clearing all members"
    );
}

#[sqlx::test]
async fn role_members_idempotent(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-stable"));
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));

    for _ in 0..3 {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let result = Backend::sync_role_members_by_ident(
            &project_id,
            &make_role(&role_ident, "Stable"),
            &[make_user(&u1, "Alice")],
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        assert_eq!(result.removed.len(), 0);
    }

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(list.members.len(), 1);
}

#[sqlx::test]
async fn role_members_updates_role_name_on_sync(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-renamed"));
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&role_ident, "Old Name"),
        &[make_user(&u1, "Alice")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Re-sync with updated role name — must not error
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&role_ident, "New Name"),
        &[make_user(&u1, "Alice")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 0);
}

/// When the role's name and description are unchanged, the role row must
/// not be written (no `updated_at` bump).  The `updated_at` trigger fires
/// only when a row is actually written, so comparing timestamps before and
/// after an identical re-sync is the precise observable test.
#[sqlx::test]
async fn role_members_no_write_when_role_unchanged(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-stable-role"));
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));

    // Initial sync — creates the role row.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&role_ident, "Stable"),
        &[make_user(&u1, "Alice")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Capture version immediately after the first sync.
    // updated_at is NULL after INSERT (trigger only fires on UPDATE), so we
    // use version (BIGINT NOT NULL DEFAULT 0) which increments on every
    // actual write and stays at 0 when the ON CONFLICT WHERE skips the update.
    let version_after_first: i64 = role_version(&pool, *first.role_id).await;

    // Identical re-sync — nothing should change.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let second = Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&role_ident, "Stable"),
        &[make_user(&u1, "Alice")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(first.role_id, second.role_id);
    assert_eq!(second.added.len(), 0);
    assert_eq!(second.removed.len(), 0);

    let version_after_second: i64 = role_version(&pool, *first.role_id).await;

    assert_eq!(
        version_after_first, version_after_second,
        "role row must not be written when nothing changed"
    );
}

/// Counter-test: when the role name changes, `updated_at` MUST advance.
#[sqlx::test]
async fn role_members_write_when_role_name_changes(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-changing-name"));
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&role_ident, "Original Name"),
        &[make_user(&u1, "Alice")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let version_before: i64 = role_version(&pool, *first.role_id).await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_role_members_by_ident(
        &project_id,
        &make_role(&role_ident, "New Name"),
        &[make_user(&u1, "Alice")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let version_after: i64 = role_version(&pool, *first.role_id).await;

    assert!(
        version_after > version_before,
        "role row must be written when name changes"
    );
}

#[sqlx::test]
async fn role_members_empty_from_start(pool: TestPool) {
    migrate(&pool).await;
    // First sync is empty — member_changes returns 0 rows; tests that
    // added_ids! / removed_ids! / role_id! / synced_at! are all non-null.
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-never-had-members"));
    let role = make_role(&role_ident, "Empty Group");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(&project_id, &role, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 0);

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(list.members.len(), 0);
    // The sync record must be present even for a role that has never had
    // any members — callers need to know "we synced and found nothing".
    assert_eq!(
        list.last_synced_at,
        Some(result.synced_at),
        "last_synced_at must be present even on a first-ever empty sync"
    );
}

#[sqlx::test]
async fn role_members_empty_twice(pool: TestPool) {
    migrate(&pool).await;
    // Two consecutive empty syncs — second sync has 0 rows in member_changes.
    // Core invariant: `last_synced_at` returned by the list function must
    // be present and must strictly advance on every sync, even when the
    // member set stays empty.
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-empty-twice"));
    let role = make_role(&role_ident, "Twice Empty");
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_role_members_by_ident(&project_id, &role, &[make_user(&u1, "Alice")], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // First clear
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first_clear = Backend::sync_role_members_by_ident(&project_id, &role, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(first_clear.added.len(), 0);
    assert_eq!(first_clear.removed.len(), 1, "alice removed on first clear");

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(list.members.len(), 0, "no members after first clear");
    assert_eq!(
        list.last_synced_at,
        Some(first_clear.synced_at),
        "last_synced_at must equal synced_at from first clear"
    );

    // Second clear — member_changes produces 0 rows
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(&project_id, &role, &[], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 0);
    // sync_ts must be written even on a no-op empty sync, advancing the timestamp.
    assert!(
        result.synced_at > first_clear.synced_at,
        "synced_at must strictly advance on each sync: first={:?} second={:?}",
        first_clear.synced_at,
        result.synced_at,
    );

    let list2 = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        list2.members.len(),
        0,
        "still no members after second clear"
    );
    assert_eq!(
        list2.last_synced_at,
        Some(result.synced_at),
        "last_synced_at must reflect the second sync"
    );
}

// ── list_role_assignments_for_role / list_role_assignments_for_role_by_ident ──

/// Both list functions return `None` when no role with the given ident / id
/// exists in the database.
#[sqlx::test]
async fn list_role_by_ident_returns_none_for_unknown(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = RoleIdent::new_unchecked("ldap", "does-not-exist");

    let result = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap();
    assert!(
        result.is_none(),
        "must return None when role does not exist"
    );
}

#[sqlx::test]
async fn list_role_by_id_returns_none_for_unknown(pool: TestPool) {
    migrate(&pool).await;
    let pool2 = pool.clone();
    let result = Backend::list_role_assignments_for_role_impl(
        RoleId::new(Uuid::new_v4()),
        test_state(&pool2),
    )
    .await
    .unwrap();
    assert!(
        result.is_none(),
        "must return None when role id does not exist"
    );
}

/// Listing by ID and listing by ident return equivalent results: same
/// `role_id`, same members, same `last_synced_at`.
#[sqlx::test]
async fn list_role_by_id_matches_list_by_ident(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-engineers"));
    let role = make_role(&role_ident, "Engineers");
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let u2 = Arc::new(UserId::new_unchecked("oidc", "bob"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let sync = Backend::sync_role_members_by_ident(
        &project_id,
        &role,
        &[make_user(&u1, "Alice"), make_user(&u2, "Bob")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let by_ident = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .expect("role must exist");
    let by_id = Backend::list_role_assignments_for_role_impl(sync.role_id, state.clone())
        .await
        .unwrap()
        .expect("role must exist");

    assert_eq!(by_id.role_id, by_ident.role_id, "role_id must match");
    let ids_by_ident: HashSet<_> = by_ident.members.iter().map(|m| &m.user_id).collect();
    let ids_by_id: HashSet<_> = by_id.members.iter().map(|m| &m.user_id).collect();
    assert_eq!(ids_by_ident, ids_by_id, "member sets must match");
    assert_eq!(
        by_id.last_synced_at, by_ident.last_synced_at,
        "last_synced_at must match"
    );
}

/// `last_synced_at` on the list result must equal the `synced_at` returned
/// by the most recent sync call.
#[sqlx::test]
async fn list_role_last_synced_at_matches_sync_result(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-timed"));
    let role = make_role(&role_ident, "Timed Group");
    let u1 = Arc::new(UserId::new_unchecked("oidc", "alice"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first_sync =
        Backend::sync_role_members_by_ident(&project_id, &role, &[make_user(&u1, "Alice")], &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();

    let list = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        list.last_synced_at,
        Some(first_sync.synced_at),
        "last_synced_at must equal synced_at from the sync result"
    );

    // A second sync advances the timestamp.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let second_sync =
        Backend::sync_role_members_by_ident(&project_id, &role, &[make_user(&u1, "Alice")], &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();

    let list2 = Backend::list_role_assignments_for_role_by_ident_impl(
        &project_id,
        &role_ident,
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
        list2.last_synced_at,
        Some(second_sync.synced_at),
        "last_synced_at must reflect the most recent sync"
    );
    assert!(
        second_sync.synced_at > first_sync.synced_at,
        "second sync timestamp must be strictly later"
    );
}

// ── sync_user_role_assignments_by_provider ─────────────────────────────

#[sqlx::test]
async fn user_assignments_initial_sync(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("oidc", "admin"));
    let r2_ident = Arc::new(RoleIdent::new_unchecked("oidc", "viewer"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&r1_ident, "Admin"),
            make_role(&r2_ident, "Viewer"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 2);
    assert_eq!(result.removed.len(), 0);
    // all_roles reflects the complete post-sync state (same as list result).
    assert_eq!(
        result.all_roles.len(),
        2,
        "all_roles must contain both assigned roles"
    );
    assert_eq!(
        result.provider_sync_times.len(),
        1,
        "one sync record for the provider"
    );
    assert_eq!(result.provider_sync_times[0].provider_id, provider);

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 2);
    assert_eq!(list.provider_sync_times.len(), 1);
    assert_eq!(list.provider_sync_times[0].provider_id, provider);
}

#[sqlx::test]
async fn user_assignments_incremental_add_and_remove(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("oidc", "admin"));
    let r2_ident = Arc::new(RoleIdent::new_unchecked("oidc", "viewer"));
    let r3_ident = Arc::new(RoleIdent::new_unchecked("oidc", "editor"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    // First sync: [r1, r2]
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&r1_ident, "Admin"),
            make_role(&r2_ident, "Viewer"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let added_first: HashSet<RoleId> = first.added.iter().copied().collect();

    // Second sync: [r2, r3] — removes r1, adds r3
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&r2_ident, "Viewer"),
            make_role(&r3_ident, "Editor"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 1);
    assert_eq!(result.removed.len(), 1);
    assert!(
        added_first.contains(&result.removed[0]),
        "removed ID must be from first sync"
    );
    // all_roles reflects the complete post-sync assignment list.
    assert_eq!(result.all_roles.len(), 2, "viewer + editor");
    let result_src_ids: HashSet<&str> = result
        .all_roles
        .iter()
        .map(|r| r.role_ident.source_id().as_str())
        .collect();
    assert!(result_src_ids.contains("viewer"));
    assert!(result_src_ids.contains("editor"));
    assert!(!result_src_ids.contains("admin"));

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 2);
    let source_ids: HashSet<&str> = list
        .roles
        .iter()
        .map(|r| r.role_ident.source_id().as_str())
        .collect();
    assert!(source_ids.contains("viewer"));
    assert!(source_ids.contains("editor"));
    assert!(!source_ids.contains("admin"));
}

#[sqlx::test]
async fn user_assignments_empty_removes_all(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("oidc", "admin"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&r1_ident, "Admin")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 1);
    assert_eq!(result.all_roles.len(), 0, "all role assignments removed");
    // Even after all assignments are removed, the provider sync record must
    // be retrievable so callers know "we synced and found nothing".
    assert_eq!(
        result.provider_sync_times.len(),
        1,
        "sync record must still be surfaced after clearing all assignments"
    );
    assert_eq!(result.provider_sync_times[0].provider_id, provider);

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 0);
    assert_eq!(
        list.provider_sync_times.len(),
        1,
        "list must surface the sync record even when the user has no roles"
    );
    assert_eq!(list.provider_sync_times[0].provider_id, provider);
}

#[sqlx::test]
async fn user_assignments_isolates_by_provider(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider_a = RoleProviderId::new_unchecked("ldap");
    let provider_b = RoleProviderId::new_unchecked("oidc");
    let ra_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-a"));
    let rb_ident = Arc::new(RoleIdent::new_unchecked("oidc", "group-b"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider_a,
        &[make_role(&ra_ident, "Group A")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider_b,
        &[make_role(&rb_ident, "Group B")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Sync provider_a with [] — only provider_a's role removed
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider_a,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.removed.len(), 1);
    assert_eq!(result.added.len(), 0);
    assert_eq!(
        result.all_roles.len(),
        1,
        "only provider_b's role remains in all_roles"
    );
    assert_eq!(
        result.all_roles[0].role_ident.provider_id(),
        &provider_b,
        "surviving role belongs to provider_b"
    );

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 1, "provider_b's role survives");
    assert_eq!(list.roles[0].role_ident.provider_id(), &provider_b);
}

#[sqlx::test]
async fn user_assignments_isolates_by_project(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let p1 = make_project(&state).await;
    let p2 = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let r2_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    for (proj, role_ident, role_name) in [(&p1, &r1_ident, "Group 1"), (&p2, &r2_ident, "Group 2")]
    {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::sync_user_role_assignments_by_provider(
            user.clone(),
            SyncFor::Caller,
            proj,
            &provider,
            &[make_role(role_ident, role_name)],
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
    }

    // Sync p1 with [] — only p1's role removed
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &p1,
        &provider,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.removed.len(), 1);

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 1, "p2's role survives");
    assert_eq!(*list.roles[0].project_id, p2);
}

#[sqlx::test]
async fn user_assignments_empty_from_start(pool: TestPool) {
    migrate(&pool).await;
    // First sync with no roles — assignment_changes returns 0 rows; tests
    // that added_ids! / removed_ids! / synced_at! are all non-null.
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 0);
    assert_eq!(result.all_roles.len(), 0);
    // sync_ts always writes a record even for an empty sync; the provider
    // sync time must be surfaced even when there are no role assignments.
    assert_eq!(
        result.provider_sync_times.len(),
        1,
        "sync record must be surfaced even when there are no role assignments"
    );
    assert_eq!(result.provider_sync_times[0].provider_id, provider);

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 0);
    assert_eq!(
        list.provider_sync_times.len(),
        1,
        "list must also surface the sync record for the provider"
    );
    assert_eq!(list.provider_sync_times[0].provider_id, provider);
}

#[sqlx::test]
async fn user_assignments_empty_twice(pool: TestPool) {
    migrate(&pool).await;
    // Two consecutive empty syncs — second sync has 0 rows in assignment_changes.
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("oidc", "admin"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&r1_ident, "Admin")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // First clear
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first_clear = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(first_clear.added.len(), 0);
    assert_eq!(
        first_clear.removed.len(),
        1,
        "admin role removed on first clear"
    );

    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 0, "no roles after first clear");

    // Second clear — assignment_changes produces 0 rows
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added.len(), 0);
    assert_eq!(result.removed.len(), 0);
    // sync_ts must be written even on a no-op empty sync, advancing the timestamp.
    assert!(
        result.synced_at > first_clear.synced_at,
        "synced_at must strictly advance on each sync: first={:?} second={:?}",
        first_clear.synced_at,
        result.synced_at,
    );

    // The provider sync record must be retrievable even when the user has
    // no role assignments — this is the core invariant being tested.
    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 0, "still no roles after second clear");
    assert_eq!(
        list.provider_sync_times.len(),
        1,
        "provider sync record must be retrievable even with no role assignments"
    );
    assert_eq!(list.provider_sync_times[0].provider_id, provider);
    assert_eq!(
        list.provider_sync_times[0].synced_at, result.synced_at,
        "retrieved synced_at must match the value returned by the sync call"
    );
}

/// When the role's name and description are unchanged, the role row must
/// not be written (no `updated_at` bump).
#[sqlx::test]
async fn user_assignments_no_write_when_role_unchanged(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("oidc", "stable-role"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&r1_ident, "Stable Role")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let role_id = *first.added[0];
    let version_after_first: i64 = role_version(&pool, role_id).await;

    // Identical re-sync.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&r1_ident, "Stable Role")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let version_after_second: i64 = role_version(&pool, role_id).await;

    assert_eq!(
        version_after_first, version_after_second,
        "role row must not be written when nothing changed"
    );
}

/// Counter-test: when the role name changes, `updated_at` MUST advance.
#[sqlx::test]
async fn user_assignments_write_when_role_name_changes(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("oidc");
    let r1_ident = Arc::new(RoleIdent::new_unchecked("oidc", "changing-role"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&r1_ident, "Original Name")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let role_id = *first.added[0];
    let version_before: i64 = role_version(&pool, role_id).await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&r1_ident, "New Name")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let version_after: i64 = role_version(&pool, role_id).await;

    assert!(
        version_after > version_before,
        "role row must be written when name changes"
    );
}

// ── all_roles / provider_sync_times cross-provider ─────────────────────

/// `all_roles` must include roles from *all* providers, not just the one
/// being synced.  This is the core invariant that lets the trait's default
/// impl build `ListUserRoleAssignmentsResult` without an extra DB query.
#[sqlx::test]
async fn user_assignments_all_roles_across_providers(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider_a = RoleProviderId::new_unchecked("ldap");
    let provider_b = RoleProviderId::new_unchecked("oidc");
    let ra_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-a"));
    let rb_ident = Arc::new(RoleIdent::new_unchecked("oidc", "group-b"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    // Sync provider_a first.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider_a,
        &[make_role(&ra_ident, "Group A")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // Sync provider_b — all_roles must include provider_a's role.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider_b,
        &[make_role(&rb_ident, "Group B")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.all_roles.len(), 2, "roles from both providers");
    let src_ids: HashSet<&str> = result
        .all_roles
        .iter()
        .map(|r| r.role_ident.source_id().as_str())
        .collect();
    assert!(src_ids.contains("group-a"), "provider_a role present");
    assert!(src_ids.contains("group-b"), "provider_b role present");

    let prov_ids: HashSet<&RoleProviderId> = result
        .provider_sync_times
        .iter()
        .map(|s| &s.provider_id)
        .collect();
    assert_eq!(prov_ids.len(), 2, "one sync record per provider");
    assert!(prov_ids.contains(&provider_a));
    assert!(prov_ids.contains(&provider_b));
}

/// After clearing `provider_a`'s roles, `all_roles` must still contain `provider_b`'s roles — clearing one provider must not affect others.
#[sqlx::test]
async fn user_assignments_all_roles_after_clear_one_provider(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider_a = RoleProviderId::new_unchecked("ldap");
    let provider_b = RoleProviderId::new_unchecked("oidc");
    let ra_ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-a"));
    let rb_ident = Arc::new(RoleIdent::new_unchecked("oidc", "group-b"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let user = make_user(&user_id, "Alice");

    for (prov, ident, name) in [
        (&provider_a, &ra_ident, "Group A"),
        (&provider_b, &rb_ident, "Group B"),
    ] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::sync_user_role_assignments_by_provider(
            user.clone(),
            SyncFor::Caller,
            &project_id,
            prov,
            &[make_role(ident, name)],
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
    }

    // Clear provider_a.
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider_a,
        &[],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.removed.len(), 1);
    assert_eq!(result.all_roles.len(), 1, "only provider_b's role remains");
    assert_eq!(
        result.all_roles[0].role_ident.provider_id(),
        &provider_b,
        "surviving role is from provider_b"
    );
    // provider_a was synced with an empty list, provider_b still has an
    // active assignment — both sync records must be surfaced.
    assert_eq!(
        result.provider_sync_times.len(),
        2,
        "sync records for both providers must be surfaced"
    );
    let sync_prov_ids: HashSet<&RoleProviderId> = result
        .provider_sync_times
        .iter()
        .map(|s| &s.provider_id)
        .collect();
    assert!(
        sync_prov_ids.contains(&provider_a),
        "provider_a sync record present"
    );
    assert!(
        sync_prov_ids.contains(&provider_b),
        "provider_b sync record present"
    );
}

// ── cache invalidation on membership edge change ───────────────────────

/// Adding an edge `(parent, child)` must invalidate the cached effective
/// roles of every user reachable through `child`'s descendant closure —
/// here the user assigned directly to `child`.
///
/// The `USER_ASSIGNMENTS_CACHE` lives in the `lakekeeper` crate behind a
/// `pub(crate)` module, so it cannot be poked directly from this crate.
/// Instead the invalidation is observed through the public cached read path
/// `list_role_assignments_for_user`:
///   * Warming it returns an `Arc` that is then stored in the cache.
///   * If the entry were NOT invalidated, the second call would be a cache
///     HIT and return the very same `Arc` (pointer-equal) with the stale
///     `{child}` role set.
///   * Because the edge change invalidated the entry, the second call
///     re-fetches from the DB, yielding a fresh, pointer-distinct `Arc`
///     whose effective set has grown to `{child, parent}`.
#[sqlx::test]
async fn edge_change_invalidates_descendant_member_users(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let parent = create_managed_role(&state, &project_id, "parent").await;
    let child = create_managed_role(&state, &project_id, "child").await;
    let arc_project_id: ArcProjectId = Arc::new(project_id.clone());

    // Assign user U directly to `child` only (matches the existing
    // lakekeeper-managed `child` role created above).
    let child_ident = Arc::new(RoleIdent::new_unchecked("lakekeeper", "child"));
    let _child_role = make_role(&child_ident, "child");
    let user_id = Arc::new(UserId::new_unchecked("oidc", "edge-invalidation-user"));
    let sync =
        add_users_to_managed_role(&state, &project_id, "child", &[(&user_id, "Edge User")]).await;
    assert_eq!(sync.added.len(), 1, "exactly one member added to child");

    // Warm the USER_ASSIGNMENTS_CACHE via the cached read path. Before the
    // edge exists the effective set is exactly {child}.
    let warmed = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    let warmed_set: HashSet<RoleId> = warmed.roles.iter().map(|r| r.role_id).collect();
    assert_eq!(
        warmed_set,
        HashSet::from([child]),
        "before the edge, U's effective roles are exactly {{child}}"
    );

    // Add edge (parent has member child) and invalidate. child is in the
    // descendant closure of itself, U is assigned to child → U is stale.
    Backend::add_role_members_and_invalidate(&arc_project_id, parent, &[child], state.clone())
        .await
        .unwrap();

    // Second read: the entry was invalidated, so this is a cache MISS that
    // re-fetches the DB. The Arc must be pointer-distinct from the warmed
    // one, proving the stale entry was evicted rather than served.
    let after = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert!(
        !Arc::ptr_eq(&warmed, &after),
        "cache entry must have been invalidated (fresh Arc), not served stale"
    );
    let after_set: HashSet<RoleId> = after.roles.iter().map(|r| r.role_id).collect();
    assert_eq!(
        after_set,
        HashSet::from([child, parent]),
        "after the edge, U transitively gains `parent`"
    );
}

/// A rebind that waits for an assignment to its role records the assigned user: it
/// reads the role's users after the lock it waited on.
#[sqlx::test]
async fn a_rebind_records_a_user_assigned_while_it_waits(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let role = create_managed_role(&state, &project_id, "rebind-wait").await;
    let user_id = UserId::new_unchecked("oidc", "rebind-wait-0001");
    provision_user(&state, &user_id, "Rebind Wait").await;

    let mut assignment = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_user_role_assignments(
        &arc_project,
        role,
        std::slice::from_ref(&user_id),
        &mut assignment,
    )
    .await
    .unwrap();
    let rebind = tokio::spawn({
        let state = state.clone();
        let pool = pool.clone();
        let project_id = project_id.clone();
        async move {
            let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
            Backend::set_role_source_system(
                &project_id,
                role,
                &lakekeeper::api::management::v1::role::UpdateRoleSourceSystemRequest {
                    source_id: RoleSourceId::try_new("rebind-wait-new").unwrap(),
                    provider_id: RoleProviderId::lakekeeper(),
                },
                &mut t,
            )
            .await
            .unwrap();
            lakekeeper_integration_tests::committed_changes(t, &pool).await
        }
    });
    wait_for_lock_waiter(&pool).await;
    assignment.commit().await.unwrap();

    let old_ident = lakekeeper::service::cache_invalidation::CacheKey::RoleIdent {
        project_id: project_id.clone(),
        ident: RoleIdent::new_unchecked("lakekeeper", "rebind-wait"),
    }
    .encode();
    let user_key =
        lakekeeper::service::cache_invalidation::CacheKey::UserAssignments(user_id).encode();
    assert_eq!(
        rebind.await.unwrap(),
        vec![
            lakekeeper_integration_tests::change("role", &[&role.to_string(), &old_ident]),
            lakekeeper_integration_tests::change("user_assignments", &[&user_key]),
            lakekeeper_integration_tests::change("role_ancestors", &[]),
        ]
    );
}

/// A project delete that waits for a sync into the project records the synced user: it
/// reads the sync records after the lock it waited on.
#[sqlx::test]
async fn a_project_delete_records_a_user_synced_while_it_waits(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let user_id = Arc::new(UserId::new_unchecked("oidc", "project-delete-wait"));

    let mut sync = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::sync_user_role_assignments_by_provider(
        make_user(&user_id, "Project Delete Wait"),
        SyncFor::Caller,
        &project_id,
        &RoleProviderId::new_unchecked("ldap"),
        &[],
        &mut sync,
    )
    .await
    .unwrap();
    let delete = tokio::spawn({
        let state = state.clone();
        let pool = pool.clone();
        let project_id = project_id.clone();
        async move {
            let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
            Backend::delete_project(&project_id, &mut t).await.unwrap();
            lakekeeper_integration_tests::committed_changes(t, &pool).await
        }
    });
    wait_for_lock_waiter(&pool).await;
    sync.commit().await.unwrap();

    let user_key =
        lakekeeper::service::cache_invalidation::CacheKey::UserAssignments((*user_id).clone())
            .encode();
    assert_eq!(
        delete.await.unwrap(),
        vec![lakekeeper_integration_tests::change(
            "user_assignments",
            &[&user_key]
        )]
    );
}

/// Direct assignments only: a role the user reaches through nesting is absent, and
/// each row carries its project.
#[sqlx::test]
async fn direct_role_assignments_leave_out_nesting_parents(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let user = UserId::new_unchecked("oidc", "test-user-direct-rows");
    provision_user(&state, &user, "Test User Direct Rows").await;

    // Project P: the user holds `member` directly; `member` is nested in `parent`.
    let p = make_project(&state).await;
    let p_arc: ArcProjectId = Arc::new(p.clone());
    let member = create_managed_role(&state, &p, "member").await;
    let parent = create_managed_role(&state, &p, "parent").await;
    // Project Q: the user holds `other` directly.
    let q = make_project(&state).await;
    let q_arc: ArcProjectId = Arc::new(q.clone());
    let other = create_managed_role(&state, &q, "other").await;

    for (project, role) in [(&p_arc, member), (&q_arc, other)] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::add_user_role_assignments(project, role, std::slice::from_ref(&user), &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
    }
    Backend::add_role_members_and_invalidate(&p_arc, parent, &[member], state.clone())
        .await
        .unwrap();

    let mut direct: Vec<(String, RoleId)> =
        Backend::list_direct_role_assignments_for_user_impl(&user, state.clone())
            .await
            .unwrap()
            .into_iter()
            .map(|row| (row.project_id.to_string(), row.role_id))
            .collect();
    direct.sort_by_key(|(project, _)| project.clone());
    let mut expected = vec![(p.to_string(), member), (q.to_string(), other)];
    expected.sort_by_key(|(project, _)| project.clone());
    assert_eq!(direct, expected);

    // The closure read still reports the parent.
    let closure = Backend::list_role_assignments_for_user_impl(&user, state.clone())
        .await
        .unwrap();
    assert!(closure.roles.iter().any(|row| row.role_id == parent));
}

// ── deleted users ──────────────────────────────────────────────────────

async fn soft_delete_user(state: &CatalogState, user_id: &UserId) {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::delete_user(user_id.clone(), &mut t)
        .await
        .unwrap()
        .expect("the user is active before the delete");
    t.commit().await.unwrap();
}

#[cfg(not(lakekeeper_test_mariadb))]
/// The user's stored name and whether the row is soft-deleted.
async fn user_row(pool: &TestPool, user_id: &UserId) -> (Option<String>, bool) {
    let row = sqlx::query!(
        r#"SELECT name, deleted_at IS NOT NULL AS "deleted!" FROM users WHERE id = $1"#,
        user_id.to_string(),
    )
    .fetch_one(pool)
    .await
    .unwrap();
    (row.name, row.deleted)
}

/// The user's stored name and whether the row is soft-deleted.
#[cfg(lakekeeper_test_mariadb)]
async fn user_row(pool: &TestPool, user_id: &UserId) -> (Option<String>, bool) {
    let (name, deleted_at): (Option<String>, Option<chrono::NaiveDateTime>) =
        sqlx::query_as("SELECT name, deleted_at FROM users WHERE id = ?")
            .bind(user_id.to_string())
            .fetch_one(pool)
            .await
            .unwrap();
    (name, deleted_at.is_some())
}

/// `(name, email, last_updated_with, deleted, updated_at)` of a user row.
type UserRowState = (
    Option<String>,
    Option<String>,
    String,
    bool,
    Option<chrono::DateTime<chrono::Utc>>,
);
/// `(provider_id, source_id, id, name, updated_at)` of a role row.
type RoleRowState = (
    String,
    String,
    Uuid,
    String,
    Option<chrono::DateTime<chrono::Utc>>,
);
/// `(project_id, provider_id, synced_at)` of a sync record.
type SyncRecordState = (String, String, chrono::DateTime<chrono::Utc>);

/// Every row a user-centric sync of one user in one project can write.
#[derive(Debug, PartialEq)]
struct SyncRows {
    user: Option<UserRowState>,
    /// The project's roles, by provider and source id.
    roles: Vec<RoleRowState>,
    /// The user's assigned role ids, sorted.
    assignments: Vec<Uuid>,
    /// The user's sync records in every project, by project and provider.
    sync_records: Vec<SyncRecordState>,
}

#[cfg(not(lakekeeper_test_mariadb))]
async fn sync_rows(pool: &TestPool, user_id: &UserId, project_id: &ProjectId) -> SyncRows {
    let user = sqlx::query_as(
        "SELECT name, email, last_updated_with::text, deleted_at IS NOT NULL, updated_at \
         FROM users WHERE id = $1",
    )
    .bind(user_id.to_string())
    .fetch_optional(pool)
    .await
    .unwrap();
    let roles = sqlx::query_as(
        r#"SELECT provider_id, source_id, id, name, updated_at FROM "role"
           WHERE project_id = $1 ORDER BY provider_id, source_id"#,
    )
    .bind(&**project_id)
    .fetch_all(pool)
    .await
    .unwrap();
    let assignments = sqlx::query_scalar(
        "SELECT role_id FROM role_assignment WHERE user_id = $1 ORDER BY role_id",
    )
    .bind(user_id.to_string())
    .fetch_all(pool)
    .await
    .unwrap();
    let sync_records = sqlx::query_as(
        "SELECT project_id, provider_id, synced_at FROM role_assignment_sync \
         WHERE user_id = $1 ORDER BY project_id, provider_id",
    )
    .bind(user_id.to_string())
    .fetch_all(pool)
    .await
    .unwrap();
    SyncRows {
        user,
        roles,
        assignments,
        sync_records,
    }
}

#[cfg(lakekeeper_test_mariadb)]
async fn sync_rows(pool: &TestPool, user_id: &UserId, project_id: &ProjectId) -> SyncRows {
    use sqlx::types::uuid::fmt::Hyphenated;

    fn utc(t: chrono::NaiveDateTime) -> chrono::DateTime<chrono::Utc> {
        t.and_utc()
    }
    let user = sqlx::query_as::<
        _,
        (
            Option<String>,
            Option<String>,
            String,
            Option<chrono::NaiveDateTime>,
            Option<chrono::NaiveDateTime>,
        ),
    >(
        "SELECT name, email, CAST(last_updated_with AS CHAR), deleted_at, updated_at \
         FROM users WHERE id = ?",
    )
    .bind(user_id.to_string())
    .fetch_optional(pool)
    .await
    .unwrap()
    .map(|(name, email, with, deleted_at, updated_at)| {
        (name, email, with, deleted_at.is_some(), updated_at.map(utc))
    });
    let roles = sqlx::query_as::<
        _,
        (
            String,
            String,
            Hyphenated,
            String,
            Option<chrono::NaiveDateTime>,
        ),
    >(
        "SELECT provider_id, source_id, id, name, updated_at FROM role \
         WHERE project_id = ? ORDER BY provider_id, source_id",
    )
    .bind(&**project_id)
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|(provider, source, id, name, updated_at)| {
        (provider, source, id.into_uuid(), name, updated_at.map(utc))
    })
    .collect();
    let assignments = sqlx::query_scalar::<_, Hyphenated>(
        "SELECT role_id FROM role_assignment WHERE user_id = ? ORDER BY role_id",
    )
    .bind(user_id.to_string())
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(Hyphenated::into_uuid)
    .collect();
    let sync_records = sqlx::query_as::<_, (String, String, chrono::NaiveDateTime)>(
        "SELECT project_id, provider_id, synced_at FROM role_assignment_sync \
         WHERE user_id = ? ORDER BY project_id, provider_id",
    )
    .bind(user_id.to_string())
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|(project, provider, at)| (project, provider, utc(at)))
    .collect();
    SyncRows {
        user,
        roles,
        assignments,
        sync_records,
    }
}

/// Run the in-transaction sync for another user, then commit the transaction,
/// which the contract allows after `NoSyncRecord`: whatever the sync wrote
/// persists.
async fn sync_other_user_committed(
    state: &CatalogState,
    user: &CatalogUserRoleAssignmentUser<'_>,
    project_id: &ProjectId,
    provider: &RoleProviderId,
    roles: &[CatalogRoleForAssignment<'_>],
) -> Result<SyncUserRoleAssignmentsResult, SyncUserRoleAssignmentsError> {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::OtherUser,
        project_id,
        provider,
        roles,
        &mut t,
    )
    .await;
    t.commit().await.unwrap();
    result
}

fn assert_no_sync_record(
    result: &Result<SyncUserRoleAssignmentsResult, SyncUserRoleAssignmentsError>,
) {
    assert!(
        matches!(result, Err(SyncUserRoleAssignmentsError::NoSyncRecord(_))),
        "expected NoSyncRecord, got {result:?}"
    );
}

fn assert_no_sync_record_response(
    result: &lakekeeper::api::Result<lakekeeper::service::SyncedUserRoleAssignments>,
) {
    let err = result.as_ref().expect_err("the user has no sync record");
    assert_eq!(err.error.r#type, "NoSyncRecord");
    assert_eq!(err.error.code, 409);
}

/// Delete a role and expire its members' sync records in one committed
/// transaction, as the role delete endpoint does.
async fn delete_role_expiring_syncs(
    state: &CatalogState,
    project_id: &ProjectId,
    role_id: RoleId,
    provider: &RoleProviderId,
    members: &[UserId],
) {
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut t = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(project_id, role_id, t.transaction())
        .await
        .unwrap();
    Backend::delete_role(&arc_project, role_id, &mut t)
        .await
        .unwrap();
    Backend::expire_role_assignment_syncs(project_id, provider, members, &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
}

/// A sync for another user with a sync record refreshes it like a caller
/// sync: it converges the assignments, updates the user and stamps the record.
#[sqlx::test]
async fn other_user_sync_refreshes_an_existing_record(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let group_2 = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let group_3 = Arc::new(RoleIdent::new_unchecked("ldap", "group-3"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-9"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        make_user(&user_id, "Test User 9"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let group_1_id = seeded.requested_roles[0].role_id;
    let group_2_id = seeded.requested_roles[1].role_id;
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement =
        "UPDATE role_assignment_sync SET synced_at = '2020-01-01T00:00:00Z' WHERE user_id = $1";
    #[cfg(lakekeeper_test_mariadb)]
    let statement =
        "UPDATE role_assignment_sync SET synced_at = '2020-01-01 00:00:00' WHERE user_id = ?";
    sqlx::query(statement)
        .bind(user_id.to_string())
        .execute(&pool)
        .await
        .unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        make_user(&user_id, "Test User 9 Renamed"),
        SyncFor::OtherUser,
        &project_id,
        &provider,
        &[
            make_role(&group_2, "Group 2"),
            make_role(&group_3, "Group 3"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let requested: Vec<&RoleIdent> = result
        .requested_roles
        .iter()
        .map(|r| &*r.role_ident)
        .collect();
    assert_eq!(requested, vec![&*group_2, &*group_3]);
    assert_eq!(result.requested_roles[0].role_id, group_2_id);
    let group_3_id = result.requested_roles[1].role_id;
    assert_eq!(result.added, vec![group_3_id]);
    assert_eq!(result.removed, vec![group_1_id]);
    let mut all_roles: Vec<RoleId> = result.all_roles.iter().map(|r| r.role_id).collect();
    all_roles.sort_by_key(|id| **id);
    let mut expected_roles = vec![group_2_id, group_3_id];
    expected_roles.sort_by_key(|id| **id);
    assert_eq!(all_roles, expected_roles);
    let sync_times: Vec<(&ProjectId, &RoleProviderId, chrono::DateTime<chrono::Utc>)> = result
        .provider_sync_times
        .iter()
        .map(|s| (&*s.project_id, &s.provider_id, s.synced_at))
        .collect();
    assert_eq!(sync_times, vec![(&project_id, &provider, result.synced_at)]);

    let rows = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(
        rows.sync_records,
        vec![(project_id.to_string(), "ldap".to_string(), result.synced_at)]
    );
    let mut assigned = vec![*group_2_id, *group_3_id];
    assigned.sort();
    assert_eq!(rows.assignments, assigned);
    assert_eq!(
        user_row(&pool, &user_id).await,
        (Some("Test User 9 Renamed".to_string()), false)
    );
}

/// A sync for another user who has sync records, but none for this project and
/// provider, writes nothing.
#[sqlx::test]
async fn other_user_sync_without_a_record_for_the_provider_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let other_project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let other_provider = RoleProviderId::new_unchecked("okta");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let engineering = Arc::new(RoleIdent::new_unchecked("okta", "engineering"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-10"));
    let user = make_user(&user_id, "Test User 10");
    for (project, provider_id, ident, name) in [
        (&project_id, &other_provider, &engineering, "Engineering"),
        (&other_project_id, &provider, &group_1, "Group 1"),
    ] {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        Backend::sync_user_role_assignments_by_provider(
            user.clone(),
            SyncFor::Caller,
            project,
            provider_id,
            &[make_role(ident, name)],
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
    }
    let before = sync_rows(&pool, &user_id, &project_id).await;
    let before_roles: Vec<(&str, &str)> = before
        .roles
        .iter()
        .map(|(provider, source, ..)| (provider.as_str(), source.as_str()))
        .collect();
    assert_eq!(before_roles, vec![("okta", "engineering")]);

    let result = sync_other_user_committed(
        &state,
        &make_user(&user_id, "Test User 10 Renamed"),
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
    )
    .await;

    assert_no_sync_record(&result);
    assert_eq!(sync_rows(&pool, &user_id, &project_id).await, before);
}

/// A sync for another user who does not exist creates no user, no role, no
/// assignment and no sync record.
#[sqlx::test]
async fn other_user_sync_of_an_unknown_user_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-4"));

    let result = sync_other_user_committed(
        &state,
        &make_user(&user_id, "Test User 4"),
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
    )
    .await;

    assert_no_sync_record(&result);
    assert_eq!(
        sync_rows(&pool, &user_id, &project_id).await,
        SyncRows {
            user: None,
            roles: vec![],
            assignments: vec![],
            sync_records: vec![],
        }
    );
}

/// A sync for another user whose record a role delete expired writes nothing:
/// it recreates neither the deleted role nor its assignment, creates no role and
/// writes no sync record.
#[sqlx::test]
async fn other_user_sync_after_a_role_delete_expired_the_record_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let group_2 = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let group_3 = Arc::new(RoleIdent::new_unchecked("ldap", "group-3"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-11"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        make_user(&user_id, "Test User 11"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let group_2_id = seeded.requested_roles[1].role_id;
    delete_role_expiring_syncs(
        &state,
        &project_id,
        seeded.requested_roles[0].role_id,
        &provider,
        &[(*user_id).clone()],
    )
    .await;
    let before = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(before.assignments, vec![*group_2_id]);
    assert_eq!(before.sync_records, vec![]);

    let result = sync_other_user_committed(
        &state,
        &make_user(&user_id, "Test User 11 Renamed"),
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
            make_role(&group_3, "Group 3"),
        ],
    )
    .await;

    assert_no_sync_record(&result);
    let after = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(after, before);
    let roles: Vec<(&str, Uuid)> = after
        .roles
        .iter()
        .map(|(_, source, id, ..)| (source.as_str(), *id))
        .collect();
    assert_eq!(roles, vec![("group-2", *group_2_id)]);
}

/// A sync for another user leaves a deleted user deleted and writes nothing: a
/// deleted user has no sync record.
#[sqlx::test]
async fn other_user_sync_of_a_deleted_user_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let group_2 = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-1"));
    let user = make_user(&user_id, "Test User 1");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    soft_delete_user(&state, &user_id).await;
    let before = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(before.assignments, Vec::<Uuid>::new());
    assert_eq!(before.sync_records, vec![]);

    let result = sync_other_user_committed(
        &state,
        &user,
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
        ],
    )
    .await;

    assert_no_sync_record(&result);
    let after = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(after, before);
    let roles: Vec<(&str, Uuid)> = after
        .roles
        .iter()
        .map(|(_, source, id, ..)| (source.as_str(), *id))
        .collect();
    assert_eq!(roles, vec![("group-1", *seeded.requested_roles[0].role_id)]);
    assert_eq!(
        user_row(&pool, &user_id).await,
        (Some("Deleted User".to_string()), true)
    );
}

/// A sync for another user leaves a deleted user deleted and writes nothing,
/// even when a sync record of the user survives.
#[sqlx::test]
async fn other_user_sync_of_a_deleted_user_with_a_record_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let group_2 = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-13"));
    let user = make_user(&user_id, "Test User 13");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    soft_delete_user(&state, &user_id).await;
    let stale = chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "INSERT INTO role_assignment_sync (user_id, project_id, provider_id, synced_at) \
         VALUES ($1, $2, $3, $4)";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "INSERT INTO role_assignment_sync (user_id, project_id, provider_id, synced_at) \
         VALUES (?, ?, ?, ?)";
    sqlx::query(statement)
        .bind(user_id.to_string())
        .bind(&*project_id)
        .bind(provider.as_str())
        .bind(stale)
        .execute(&pool)
        .await
        .unwrap();
    let before = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(before.assignments, Vec::<Uuid>::new());
    assert_eq!(
        before.sync_records,
        vec![(project_id.to_string(), "ldap".to_string(), stale)]
    );

    let result = sync_other_user_committed(
        &state,
        &user,
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
        ],
    )
    .await;

    assert_no_sync_record(&result);
    let after = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(after, before);
    let roles: Vec<(&str, Uuid)> = after
        .roles
        .iter()
        .map(|(_, source, id, ..)| (source.as_str(), *id))
        .collect();
    assert_eq!(roles, vec![("group-1", *seeded.requested_roles[0].role_id)]);
    assert_eq!(
        user_row(&pool, &user_id).await,
        (Some("Deleted User".to_string()), true)
    );
}

/// A sync for another user without a sync record ends before its first write:
/// it does not wait on a role row another transaction holds.
#[sqlx::test]
async fn other_user_sync_without_a_record_ends_before_locking_a_role(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let roles = [make_role(&group_1, "Group 1")];
    let alice_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let bob_id = Arc::new(UserId::new_unchecked("oidc", "bob"));
    provision_user(&state, &bob_id, "Bob").await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        make_user(&alice_id, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let before = sync_rows(&pool, &bob_id, &project_id).await;

    let mut lock_tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(
        &project_id,
        seeded.requested_roles[0].role_id,
        lock_tx.transaction(),
    )
    .await
    .unwrap();

    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        sync_other_user_committed(
            &state,
            &make_user(&bob_id, "Bob"),
            &project_id,
            &provider,
            &roles,
        ),
    )
    .await
    .expect("the sync does not wait on the locked role");
    lock_tx.rollback().await.unwrap();

    assert_no_sync_record(&result);
    assert_eq!(sync_rows(&pool, &bob_id, &project_id).await, before);
}

/// The standalone sync for another user without a sync record commits nothing,
/// returns `NoSyncRecord` and leaves the user's cached assignments untouched.
#[sqlx::test]
async fn standalone_other_user_sync_without_a_record_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-2"));
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    provision_user(&state, &user_id, "Test User 2").await;
    let before = sync_rows(&pool, &user_id, &project_id).await;
    let warmed = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();

    let synced = Backend::sync_user_role_assignments(
        make_user(&user_id, "Test User 2 Renamed"),
        SyncFor::OtherUser,
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
        state.clone(),
        &dispatcher,
    )
    .await;

    assert_no_sync_record_response(&synced);
    assert_eq!(sync_rows(&pool, &user_id, &project_id).await, before);
    let cached = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert!(
        Arc::ptr_eq(&warmed, &cached),
        "the sync wrote no cache entry"
    );
}

/// A role delete that expires the user's record while a sync for another user
/// runs, after the sync read the record, ends the sync with `NoSyncRecord` at
/// its refresh of the record, and the sync writes nothing.
#[sqlx::test]
async fn other_user_sync_whose_record_is_expired_mid_sync_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let group_2 = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let group_3 = Arc::new(RoleIdent::new_unchecked("ldap", "group-3"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-12"));

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        make_user(&user_id, "Test User 12"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let group_1_id = seeded.requested_roles[0].role_id;
    let group_2_id = seeded.requested_roles[1].role_id;
    let before = sync_rows(&pool, &user_id, &project_id).await;

    // The role delete removes the group-1 assignment and expires the record,
    // uncommitted: the sync below still reads the record, then waits on the
    // assignment row it removes.
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut delete_tx = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(&project_id, group_1_id, delete_tx.transaction())
        .await
        .unwrap();
    Backend::delete_role(&arc_project, group_1_id, &mut delete_tx)
        .await
        .unwrap();
    Backend::expire_role_assignment_syncs(
        &project_id,
        &provider,
        &[(*user_id).clone()],
        &mut delete_tx,
    )
    .await
    .unwrap();

    let renamed = make_user(&user_id, "Test User 12 Renamed");
    let roles = [
        make_role(&group_2, "Group 2"),
        make_role(&group_3, "Group 3"),
    ];
    let sync = sync_other_user_committed(&state, &renamed, &project_id, &provider, &roles);
    let commit_delete = async {
        wait_for_lock_waiter(&pool).await;
        delete_tx.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(sync, commit_delete);

    assert_no_sync_record(&result);
    let after = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(
        after,
        SyncRows {
            user: before.user.clone(),
            roles: before
                .roles
                .iter()
                .filter(|(_, _, id, ..)| *id != *group_1_id)
                .cloned()
                .collect(),
            assignments: vec![*group_2_id],
            sync_records: vec![],
        }
    );
}

/// The standalone sync for another user whose record a role delete expires
/// after the sync read it, by the delete of a role the sync removes, returns
/// `NoSyncRecord` without a retry and writes nothing.
#[sqlx::test]
async fn standalone_other_user_sync_whose_record_is_expired_mid_sync_writes_nothing(
    pool: TestPool,
) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let group_2 = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let group_3 = Arc::new(RoleIdent::new_unchecked("ldap", "group-3"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-14"));
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        make_user(&user_id, "Test User 14"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[
            make_role(&group_1, "Group 1"),
            make_role(&group_2, "Group 2"),
        ],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let group_1_id = seeded.requested_roles[0].role_id;
    let group_2_id = seeded.requested_roles[1].role_id;
    let before = sync_rows(&pool, &user_id, &project_id).await;

    // The role delete removes the group-1 assignment and expires the record,
    // uncommitted: the sync below still reads the record, then waits on the
    // assignment row it removes.
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut delete_tx = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(&project_id, group_1_id, delete_tx.transaction())
        .await
        .unwrap();
    Backend::delete_role(&arc_project, group_1_id, &mut delete_tx)
        .await
        .unwrap();
    Backend::expire_role_assignment_syncs(
        &project_id,
        &provider,
        &[(*user_id).clone()],
        &mut delete_tx,
    )
    .await
    .unwrap();

    let roles = [
        make_role(&group_2, "Group 2"),
        make_role(&group_3, "Group 3"),
    ];
    let sync = Backend::sync_user_role_assignments(
        make_user(&user_id, "Test User 14 Renamed"),
        SyncFor::OtherUser,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    );
    let commit_delete = async {
        wait_for_lock_waiter(&pool).await;
        delete_tx.commit().await.unwrap();
    };
    let (synced, ()) = tokio::join!(sync, commit_delete);

    assert_no_sync_record_response(&synced);
    assert_eq!(
        sync_rows(&pool, &user_id, &project_id).await,
        SyncRows {
            user: before.user.clone(),
            roles: before
                .roles
                .iter()
                .filter(|(_, _, id, ..)| *id != *group_1_id)
                .cloned()
                .collect(),
            assignments: vec![*group_2_id],
            sync_records: vec![],
        }
    );
}

/// A standalone sync for another user that waits on the delete of a role it
/// assigns, and whose record the delete expires, retries after the delete
/// commits; the retry finds no record, and the sync writes nothing.
#[sqlx::test]
async fn standalone_other_user_sync_retried_after_a_role_delete_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let roles = [make_role(&ident, "Group 1")];
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    let alice_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let first = Backend::sync_user_role_assignments(
        make_user(&alice_id, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    )
    .await
    .unwrap();
    let deleted_role_id = first.assignments.roles[0].role_id;
    let before = sync_rows(&pool, &alice_id, &project_id).await;

    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let mut delete_tx = lakekeeper::service::WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::lock_role_and_count_grants_impl(&project_id, deleted_role_id, delete_tx.transaction())
        .await
        .unwrap();

    // The sync reads the record, then waits on the locked role row.
    let sync = Backend::sync_user_role_assignments(
        make_user(&alice_id, "Alice Renamed"),
        SyncFor::OtherUser,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    );
    let delete = async {
        wait_for_lock_waiter(&pool).await;
        Backend::delete_role(&arc_project, deleted_role_id, &mut delete_tx)
            .await
            .unwrap();
        Backend::expire_role_assignment_syncs(
            &project_id,
            &provider,
            &[(*alice_id).clone()],
            &mut delete_tx,
        )
        .await
        .unwrap();
        delete_tx.commit().await.unwrap();
    };
    let (synced, ()) = tokio::join!(sync, delete);

    assert_no_sync_record_response(&synced);
    assert_eq!(
        sync_rows(&pool, &alice_id, &project_id).await,
        SyncRows {
            user: before.user.clone(),
            roles: vec![],
            assignments: vec![],
            sync_records: vec![],
        }
    );
}

/// A user delete that waits on a sync of the user sees what the sync committed:
/// the sync's assignment and sync record are removed with the user.
#[sqlx::test]
async fn user_delete_waiting_on_a_sync_removes_the_sync_rows(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-7"));
    let user = make_user(&user_id, "Test User 7");
    provision_user(&state, &user_id, "Test User 7").await;

    // The sync runs and holds the user row until it commits.
    let mut sync_tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let synced = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
        &mut sync_tx,
    )
    .await
    .unwrap();
    let role_id = synced.requested_roles[0].role_id;

    let delete = async {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let affected = Backend::delete_user((*user_id).clone(), &mut t)
            .await
            .unwrap();
        t.commit().await.unwrap();
        affected
    };
    // Commit the sync only once the delete waits on the user row.
    let commit_sync = async {
        wait_for_lock_waiter(&pool).await;
        sync_tx.commit().await.unwrap();
    };
    let (affected, ()) = tokio::join!(delete, commit_sync);

    assert_eq!(affected.map(|d| d.affected_roles), Some(vec![role_id]));
    assert_eq!(
        user_row(&pool, &user_id).await,
        (Some("Deleted User".to_string()), true)
    );
    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert!(list.roles.is_empty(), "no assignment row");
    assert!(list.provider_sync_times.is_empty(), "no sync record");
}

/// A sync for another user that waits on a user delete sees the committed
/// delete, which removed the user's sync record: the sync returns
/// `NoSyncRecord`, and the user stays deleted with no assignment and no record.
#[sqlx::test]
async fn other_user_sync_waiting_on_a_user_delete_writes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-8"));
    let user = make_user(&user_id, "Test User 8");

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let seeded = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let before = sync_rows(&pool, &user_id, &project_id).await;

    // The delete runs and holds the user row until it commits.
    let mut delete_tx = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::delete_user((*user_id).clone(), &mut delete_tx)
        .await
        .unwrap()
        .expect("the user is active");

    let roles = [make_role(&group_1, "Group 1")];
    let sync = sync_other_user_committed(&state, &user, &project_id, &provider, &roles);
    // Commit the delete only once the sync waits on the user row.
    let commit_delete = async {
        wait_for_lock_waiter(&pool).await;
        delete_tx.commit().await.unwrap();
    };
    let (result, ()) = tokio::join!(sync, commit_delete);

    assert_no_sync_record(&result);
    assert_eq!(
        user_row(&pool, &user_id).await,
        (Some("Deleted User".to_string()), true)
    );
    let after = sync_rows(&pool, &user_id, &project_id).await;
    assert_eq!(after.roles, before.roles, "the role row is untouched");
    let roles: Vec<Uuid> = after.roles.iter().map(|(_, _, id, ..)| *id).collect();
    assert_eq!(roles, vec![*seeded.requested_roles[0].role_id]);
    assert_eq!(after.assignments, Vec::<Uuid>::new());
    assert_eq!(after.sync_records, vec![]);
}

/// A sync for the caller restores a deleted user and assigns the roles.
#[sqlx::test]
async fn user_assignments_caller_sync_restores_deleted_user(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let group_1 = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let user_id = Arc::new(UserId::new_unchecked("oidc", "test-user-3"));
    let user = make_user(&user_id, "Test User 3");
    provision_user(&state, &user_id, "Test User 3").await;
    soft_delete_user(&state, &user_id).await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_user_role_assignments_by_provider(
        user.clone(),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&group_1, "Group 1")],
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    assert_eq!(result.added, vec![result.requested_roles[0].role_id]);
    assert_eq!(
        user_row(&pool, &user_id).await,
        (Some("Test User 3".to_string()), false)
    );
    let list = Backend::list_role_assignments_for_user_impl(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(list.roles.len(), 1);
    assert_eq!(list.provider_sync_times.len(), 1);
    assert_eq!(list.provider_sync_times[0].synced_at, result.synced_at);
}

/// A role member sync leaves a deleted member deleted and unassigned, and
/// reports it neither as added nor as removed.
#[sqlx::test]
async fn role_members_sync_skips_deleted_member(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let role = make_role(&ident, "Group 1");
    let active_id = Arc::new(UserId::new_unchecked("oidc", "test-user-5"));
    let deleted_id = Arc::new(UserId::new_unchecked("oidc", "test-user-6"));
    provision_user(&state, &deleted_id, "Test User 6").await;
    soft_delete_user(&state, &deleted_id).await;
    let members = [
        make_user(&active_id, "Test User 5"),
        make_user(&deleted_id, "Test User 6"),
    ];

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::sync_role_members_by_ident(&project_id, &role, &members, &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let ids = |users: &[AssignedUser]| -> Vec<UserId> {
        users.iter().map(|u| (*u.user_id).clone()).collect()
    };
    assert_eq!(ids(&result.added), vec![(*active_id).clone()]);
    assert!(result.removed.is_empty());
    assert_eq!(ids(&result.skipped_deleted), vec![(*deleted_id).clone()]);
    assert_eq!(
        user_row(&pool, &deleted_id).await,
        (Some("Deleted User".to_string()), true)
    );
    assert!(
        Backend::list_role_assignments_for_user_impl(&deleted_id, state.clone())
            .await
            .unwrap()
            .roles
            .is_empty()
    );

    // The standalone sync's member list leaves the deleted user out.
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    let listed =
        Backend::sync_role_members(&arc_project, &role, &members, state.clone(), &dispatcher)
            .await
            .unwrap();
    assert_eq!(ids(&listed.members), vec![(*active_id).clone()]);
    assert_eq!(
        user_row(&pool, &deleted_id).await,
        (Some("Deleted User".to_string()), true)
    );
}

#[sqlx::test]
async fn user_role_assignments_remove_empty_input_removes_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let res = Backend::remove_user_role_assignments(role, &[], &mut t)
        .await
        .unwrap();

    assert!(res.removed.is_empty());
}

/// A page token that is not one this listing issued is refused rather than read as a position.
#[sqlx::test]
async fn list_direct_role_members_page_refuses_a_foreign_token(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let role = create_managed_role(&state, &project_id, "R").await;

    let err = Backend::list_direct_role_members_page(
        &project_id,
        role,
        None,
        PaginationQuery {
            page_token: PageToken::Present("not-a-page-token".to_string()),
            page_size: Some(2),
        },
        state.clone(),
    )
    .await
    .unwrap_err();

    assert_eq!(err.error.code, 400, "{err:?}");
}

/// Syncing a provider role whose name another role of the project already has is refused as a
/// name conflict, whichever way the name is spelled.
#[sqlx::test]
async fn sync_of_a_role_with_a_taken_name_is_a_name_conflict(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let user_id = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let provider = RoleProviderId::new_unchecked("ldap");
    let first = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let second = Arc::new(RoleIdent::new_unchecked("ldap", "group-2"));
    let sync = async |ident: &ArcRoleIdent, name: &str| {
        let mut t = WriteTransaction::<Backend>::begin(state.clone())
            .await
            .unwrap();
        let result = Backend::sync_user_role_assignments_by_provider(
            make_user(&user_id, "Alice"),
            SyncFor::Caller,
            &project_id,
            &provider,
            &[make_role(ident, name)],
            &mut t,
        )
        .await;
        if result.is_ok() {
            t.commit().await.unwrap();
        }
        result
    };

    sync(&first, "Engineers").await.unwrap();
    let err = sync(&second, "ENGINEERS").await.unwrap_err();

    assert!(
        matches!(err, SyncUserRoleAssignmentsError::RoleNameAlreadyExists(_)),
        "{err:?}"
    );
}

/// A pool of one connection to the database of `pool`, which waits a minute for it.
async fn one_connection_pool(pool: &TestPool) -> TestPool {
    #[cfg(not(lakekeeper_test_mariadb))]
    let options = sqlx::postgres::PgPoolOptions::new();
    #[cfg(lakekeeper_test_mariadb)]
    let options = sqlx::mysql::MySqlPoolOptions::new();
    options
        .max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(60))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

/// The standalone sync commits while a load of the same user holds the user-assignments cache
/// key lock: no sync waits for that lock with its transaction open, so DDL queued behind the
/// sync cannot also hold up the load and close a cycle. The sync's result is cached once the
/// load releases the lock.
#[sqlx::test]
async fn sync_commits_while_a_load_of_the_same_user_holds_the_key_lock(pool: TestPool) {
    migrate(&pool).await;
    // A one-connection read pool, held below, parks the load inside the key lock.
    let read_pool = one_connection_pool(&pool).await;
    let state = test_state(&pool);
    let state = CatalogState::from_pools(read_pool.clone(), state.write_pool());
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-commit-order"));
    let roles = [make_role(&ident, "Group Commit Order")];
    let dispatcher = lakekeeper::service::events::EventDispatcher::new(vec![]);
    let user_id = Arc::new(UserId::new_unchecked("oidc", "sync-commit-order-0001"));

    let mut held = read_pool.acquire().await.unwrap();
    let load = Backend::list_role_assignments_for_user(&user_id, state.clone());
    let sync = Backend::sync_user_role_assignments(
        make_user(&user_id, "Sync Commit Order"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &roles,
        state.clone(),
        &dispatcher,
    );
    let observe = async {
        let committed = async {
            loop {
                let sync_records: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                    "SELECT COUNT(*) FROM role_assignment_sync WHERE user_id = {}",
                    lakekeeper_integration_tests::BIND[0]
                )))
                .bind(user_id.to_string())
                .fetch_one(&mut *held)
                .await
                .unwrap();
                if sync_records == 1 {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), committed)
            .await
            .expect("the sync commits while the load holds the key lock");
        drop(held);
    };
    let (loaded, synced, ()) = tokio::join!(load, sync, observe);

    assert_eq!(
        loaded.unwrap().roles.len(),
        1,
        "the load read after the sync committed"
    );
    let synced = synced.expect("sync succeeds");
    assert_eq!(synced.assignments.roles.len(), 1);
    let served = Backend::list_role_assignments_for_user(&user_id, state.clone())
        .await
        .unwrap();
    assert_eq!(served.roles.len(), 1, "the synced state is served");
    assert_eq!(*served.roles[0].role_ident, *ident);
}

/// Removing a user from one role leaves its other roles untouched.
#[sqlx::test]
async fn removing_a_user_from_one_role_keeps_its_others(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let first = create_managed_role(&state, &project_id, "R1").await;
    let second = create_managed_role(&state, &project_id, "R2").await;
    let user_id = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &user_id, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_user_role_assignments(&arc_project, first, std::slice::from_ref(&user_id), &mut t)
        .await
        .unwrap();
    Backend::add_user_role_assignments(
        &arc_project,
        second,
        std::slice::from_ref(&user_id),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed =
        Backend::remove_user_role_assignments(first, std::slice::from_ref(&user_id), &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();
    assert_eq!(removed.removed, vec![user_id.clone()]);

    let page = Backend::list_direct_role_members_page(
        &project_id,
        second,
        Some(RoleMemberKind::User),
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(page.members.len(), 1);
    assert_eq!(
        member_subject(&page.members[0]),
        UserOrRoleId::User(user_id)
    );
}

/// Removing a user who is not in the role reports nothing removed.
#[sqlx::test]
async fn removing_a_user_not_in_the_role_reports_nothing(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let assigned = create_managed_role(&state, &project_id, "A").await;
    let untouched = create_managed_role(&state, &project_id, "B").await;
    let user_id = UserId::new_unchecked("oidc", "alice");
    provision_user(&state, &user_id, "Alice").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_user_role_assignments(
        &arc_project,
        assigned,
        std::slice::from_ref(&user_id),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let removed =
        Backend::remove_user_role_assignments(untouched, std::slice::from_ref(&user_id), &mut t)
            .await
            .unwrap();
    t.commit().await.unwrap();
    assert_eq!(removed.removed, Vec::<UserId>::new());
}

/// The transitive members of a role leave out the users of a sibling role.
#[sqlx::test]
async fn transitive_members_exclude_a_sibling_roles_users(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let a = create_managed_role(&state, &project_id, "A").await;
    let b = create_managed_role(&state, &project_id, "B").await;
    let sibling = create_managed_role(&state, &project_id, "S").await;
    let member = UserId::new_unchecked("oidc", "u");
    let outsider = UserId::new_unchecked("oidc", "w");
    provision_user(&state, &member, "U").await;
    provision_user(&state, &outsider, "W").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project, a, &[b], &mut t)
        .await
        .unwrap();
    Backend::add_user_role_assignments(&arc_project, b, std::slice::from_ref(&member), &mut t)
        .await
        .unwrap();
    Backend::add_user_role_assignments(
        &arc_project,
        sibling,
        std::slice::from_ref(&outsider),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let page = Backend::list_transitive_role_members_page(
        &project_id,
        a,
        Some(RoleMemberKind::User),
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    let users: std::collections::HashSet<UserOrRoleId> =
        page.members.iter().map(member_subject).collect();
    assert_eq!(
        users,
        std::collections::HashSet::from([UserOrRoleId::User(member)])
    );
}

/// The transitive member-of set of a role holds its ancestors only: not the role itself, a
/// sibling under the same parent, or a role unrelated to it.
#[sqlx::test]
async fn transitive_member_of_holds_the_ancestors_only(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let leaf = create_managed_role(&state, &project_id, "Leaf").await;
    let sibling = create_managed_role(&state, &project_id, "Sibling").await;
    let parent = create_managed_role(&state, &project_id, "Parent").await;
    let grandparent = create_managed_role(&state, &project_id, "Grandparent").await;
    create_managed_role(&state, &project_id, "Unrelated").await;
    let arc_project: ArcProjectId = Arc::new(project_id.clone());

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::add_role_members(&arc_project, parent, &[leaf, sibling], &mut t)
        .await
        .unwrap();
    Backend::add_role_members(&arc_project, grandparent, &[parent], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let page = Backend::list_transitive_role_member_of_page(
        &project_id,
        leaf,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(50),
        },
        state.clone(),
    )
    .await
    .unwrap();
    let ancestors: HashSet<RoleId> = page.entries.iter().map(|entry| entry.role_id).collect();
    assert_eq!(ancestors, HashSet::from([parent, grandparent]));
}

/// Two users that are synced to a provider role no one has created yet, at the same time: the
/// second sync waits for the first, then uses the role the first created.
#[cfg(lakekeeper_test_mariadb)] // Postgres fails the second sync with RoleDeletedDuringSync
#[sqlx::test]
async fn syncing_two_users_to_the_same_new_role_at_once_creates_it_once(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = make_project(&state).await;
    let provider = RoleProviderId::new_unchecked("ldap");
    let ident = Arc::new(RoleIdent::new_unchecked("ldap", "group-1"));
    let alice = Arc::new(UserId::new_unchecked("oidc", "alice"));
    let bob = Arc::new(UserId::new_unchecked("oidc", "bob"));

    let mut first = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let first_result = Backend::sync_user_role_assignments_by_provider(
        make_user(&alice, "Alice"),
        SyncFor::Caller,
        &project_id,
        &provider,
        &[make_role(&ident, "Group")],
        &mut first,
    )
    .await
    .unwrap();

    let second = tokio::spawn({
        let (state, project_id, provider, ident, bob) = (
            state.clone(),
            project_id.clone(),
            provider.clone(),
            ident.clone(),
            bob.clone(),
        );
        async move {
            let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
            let result = Backend::sync_user_role_assignments_by_provider(
                make_user(&bob, "Bob"),
                SyncFor::Caller,
                &project_id,
                &provider,
                &[make_role(&ident, "Group")],
                &mut t,
            )
            .await;
            t.commit().await.unwrap();
            result
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert!(!second.is_finished(), "the second sync did not wait");

    first.commit().await.unwrap();
    let second_result = second.await.unwrap().unwrap();
    let role_ids = |result: &SyncUserRoleAssignmentsResult| -> Vec<RoleId> {
        result.requested_roles.iter().map(|r| r.role_id).collect()
    };
    assert_eq!(role_ids(&second_result), role_ids(&first_result));
    assert_eq!(role_ids(&first_result).len(), 1);
    assert_eq!(second_result.added, role_ids(&first_result));
}
