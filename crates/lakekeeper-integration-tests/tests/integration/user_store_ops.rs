//! User store behavior, on every backend.

use lakekeeper::{
    api::{
        iceberg::{types::PageToken, v1::PaginationQuery},
        management::v1::user::{UserLastUpdatedWith, UserType},
    },
    service::{
        CatalogStore as _, CatalogUserOps as _, CreateOrUpdateUserResponse, DeletedUser, UserId,
        UserUpsertMode, WriteTransaction,
    },
};
use lakekeeper_integration_tests::{Backend, CatalogState, TestPool, migrate, test_state};

async fn delete_user_committed(state: &CatalogState, user_id: UserId) -> Option<DeletedUser> {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::delete_user(user_id, &mut t).await.unwrap();
    t.commit().await.unwrap();
    result
}

async fn create_or_update_user_committed(
    id: &UserId,
    name: &str,
    email: Option<&str>,
    last_updated_with: UserLastUpdatedWith,
    user_type: UserType,
    mode: UserUpsertMode,
    state: &CatalogState,
) -> CreateOrUpdateUserResponse {
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let result = Backend::create_or_update_user(
        id,
        name,
        email,
        last_updated_with,
        user_type,
        mode,
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    result
}

#[sqlx::test]
async fn exact_identity_user_lifecycle_preserves_trailing_spaces(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let alice = UserId::try_from("oidc~alice").unwrap();
    let other = UserId::try_from("oidc~alice ").unwrap();

    create_or_update_user_committed(
        &alice,
        "Alice",
        None,
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;
    let missing = Backend::list_user(
        Some(vec![other.clone()]),
        None,
        PaginationQuery::new(PageToken::NotSpecified, Some(10)),
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(missing.users.len(), 0);

    create_or_update_user_committed(
        &other,
        "Other Alice",
        None,
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;
    let mut users: Vec<_> = Backend::list_user(
        None,
        None,
        PaginationQuery::new(PageToken::NotSpecified, Some(10)),
        state.clone(),
    )
    .await
    .unwrap()
    .users
    .into_iter()
    .map(|user| (user.id.to_string(), user.name))
    .collect();
    users.sort();
    assert_eq!(
        users,
        vec![
            (alice.to_string(), "Alice".to_string()),
            (other.to_string(), "Other Alice".to_string()),
        ]
    );

    assert!(delete_user_committed(&state, other).await.is_some());
    let remaining = Backend::list_user(
        None,
        None,
        PaginationQuery::new(PageToken::NotSpecified, Some(10)),
        state,
    )
    .await
    .unwrap()
    .users
    .into_iter()
    .map(|user| (user.id, user.name))
    .collect::<Vec<_>>();
    assert_eq!(remaining, vec![(alice, "Alice".to_string())]);
}

#[sqlx::test]
async fn test_create_or_update_user(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let user_id = UserId::new_unchecked("oidc", "test_user_1");
    let user_name = "Test User 1";

    create_or_update_user_committed(
        &user_id,
        user_name,
        None,
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;

    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(10),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(users.users.len(), 1);
    assert_eq!(users.users[0].id, user_id);
    assert_eq!(users.users[0].name, user_name);
    assert_eq!(users.users[0].email, None);
    assert_eq!(users.users[0].user_type, UserType::Human);

    // Update
    let user_name = "Test User 1 Updated";
    create_or_update_user_committed(
        &user_id,
        user_name,
        None,
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;

    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(10),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(users.users.len(), 1);
    assert_eq!(users.users[0].id, user_id);
    assert_eq!(users.users[0].name, user_name);
    assert_eq!(users.users[0].email, None);
}

/// What a write reports is what the user lifecycle events fire on: created,
/// updated with the previous row, or unchanged when only `last_updated_with` moved.
#[sqlx::test]
async fn create_or_update_user_reports_what_the_write_did(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let user_id = UserId::new_unchecked("oidc", "lifecycle");
    let upsert = |name: &'static str, email: Option<&'static str>, with| {
        let state = state.clone();
        let user_id = user_id.clone();
        async move {
            create_or_update_user_committed(
                &user_id,
                name,
                email,
                with,
                UserType::Human,
                UserUpsertMode::Overwrite,
                &state,
            )
            .await
        }
    };

    let created = upsert(
        "Alice",
        Some("alice@example.com"),
        UserLastUpdatedWith::CreateEndpoint,
    )
    .await;
    assert!(matches!(&created, CreateOrUpdateUserResponse::Created(u) if u.name == "Alice"));

    let unchanged = upsert(
        "Alice",
        Some("alice@example.com"),
        UserLastUpdatedWith::UpdateEndpoint,
    )
    .await;
    assert!(matches!(
        unchanged,
        CreateOrUpdateUserResponse::Unchanged(_)
    ));
    assert!(unchanged.write().is_none());

    let updated = upsert(
        "Alice",
        Some("alice@new.example.com"),
        UserLastUpdatedWith::UpdateEndpoint,
    )
    .await;
    let CreateOrUpdateUserResponse::Updated { user, previous } = updated else {
        panic!("expected an update, got {updated:?}");
    };
    assert_eq!(user.email.as_deref(), Some("alice@new.example.com"));
    assert_eq!(
        previous.and_then(|p| p.email).as_deref(),
        Some("alice@example.com")
    );
}

/// The delete reports the row as it was, before it scrubbed the name and email.
/// Creating the user again reads as an update of the deleted row.
#[sqlx::test]
async fn delete_user_reports_the_row_before_the_delete(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let user_id = UserId::new_unchecked("oidc", "deleted");
    create_or_update_user_committed(
        &user_id,
        "Bob",
        Some("bob@example.com"),
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;

    let deleted = delete_user_committed(&state, user_id.clone())
        .await
        .unwrap();
    assert_eq!(deleted.user.name, "Bob");
    assert_eq!(deleted.user.email.as_deref(), Some("bob@example.com"));

    let again = create_or_update_user_committed(
        &user_id,
        "Bob",
        Some("bob@example.com"),
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;
    let CreateOrUpdateUserResponse::Updated { previous, .. } = again else {
        panic!("expected an update of the deleted row, got {again:?}");
    };
    assert_eq!(previous.map(|p| p.name).as_deref(), Some("Deleted User"));
}

/// The first-login backfill leaves a named row alone, and says so.
#[sqlx::test]
async fn a_skipped_backfill_is_unchanged(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let user_id = UserId::new_unchecked("oidc", "named");
    create_or_update_user_committed(
        &user_id,
        "Carol",
        None,
        UserLastUpdatedWith::CreateEndpoint,
        UserType::Human,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;
    let backfill = create_or_update_user_committed(
        &user_id,
        "Someone Else",
        None,
        UserLastUpdatedWith::ConfigCallCreation,
        UserType::Human,
        UserUpsertMode::BackfillUnnamedStub,
        &state,
    )
    .await;
    assert!(matches!(&backfill, CreateOrUpdateUserResponse::Unchanged(u) if u.name == "Carol"));
}

#[sqlx::test]
async fn test_search_user(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let user_id = UserId::new_unchecked("kubernetes", "test_user_1");
    let user_name = "Test User 1";

    create_or_update_user_committed(
        &user_id,
        user_name,
        None,
        UserLastUpdatedWith::UpdateEndpoint,
        UserType::Application,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;

    let search_result = Backend::search_user("Test", state.clone()).await.unwrap();
    assert_eq!(search_result.users.len(), 1);
    assert_eq!(search_result.users[0].id, user_id);
    assert_eq!(search_result.users[0].name, user_name);
    assert_eq!(search_result.users[0].user_type, UserType::Application);

    // The exact id finds the user too.
    let by_id = Backend::search_user(&user_id.to_string(), state.clone())
        .await
        .unwrap();
    assert_eq!(by_id.users.len(), 1);
    assert_eq!(by_id.users[0].id, user_id);

    // A soft-deleted user must not surface in search. delete_user tombstones the
    // row (deleted_at set, name -> 'Deleted User'); search must exclude it both by
    // its former name and by the 'Deleted User' tombstone name.
    delete_user_committed(&state, user_id.clone()).await;
    assert_eq!(
        Backend::search_user("Test", state.clone())
            .await
            .unwrap()
            .users
            .len(),
        0
    );
    assert_eq!(
        Backend::search_user("Deleted User", state.clone())
            .await
            .unwrap()
            .users
            .len(),
        0
    );
    assert!(
        Backend::search_user(&user_id.to_string(), state)
            .await
            .unwrap()
            .users
            .is_empty()
    );
}

#[sqlx::test]
async fn test_delete_user(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let user_id = UserId::new_unchecked("oidc", "test_user_1");
    let user_name = "Test User 1";

    create_or_update_user_committed(
        &user_id,
        user_name,
        None,
        UserLastUpdatedWith::ConfigCallCreation,
        UserType::Application,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;

    delete_user_committed(&state, user_id).await;

    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(10),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(users.users.len(), 0);

    // Delete non-existent user
    let user_id = UserId::new_unchecked("oidc", "test_user_2");
    let result = delete_user_committed(&state, user_id).await;
    assert!(result.is_none());
}

/// Re-deleting an already soft-deleted user is a no-op: it returns `None`
/// (consistent with `get`/`list`, which hide soft-deleted users) rather than
/// matching the tombstone row and resetting its `deleted_at`. A `None` return
/// means the `deleted_at IS NULL` guard matched zero rows, so the original
/// tombstone is left untouched.
#[sqlx::test]
async fn test_delete_user_already_deleted_is_noop(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let user_id = UserId::new_unchecked("oidc", "test_user_1");

    create_or_update_user_committed(
        &user_id,
        "Test User 1",
        None,
        UserLastUpdatedWith::ConfigCallCreation,
        UserType::Application,
        UserUpsertMode::Overwrite,
        &state,
    )
    .await;

    // First delete acts on the active row.
    let first = delete_user_committed(&state, user_id.clone()).await;
    assert!(first.is_some());

    // Second delete finds no active row → no-op, no tombstone reset.
    let second = delete_user_committed(&state, user_id).await;
    assert!(second.is_none());
}

#[sqlx::test]
async fn test_paginate_user(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    for i in 0..10 {
        let user_id = UserId::new_unchecked("oidc", &format!("test_user_{i}"));
        let user_name = &format!("test user {i}");

        create_or_update_user_committed(
            &user_id,
            user_name,
            None,
            UserLastUpdatedWith::ConfigCallCreation,
            UserType::Application,
            UserUpsertMode::Overwrite,
            &state,
        )
        .await;
    }
    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(10),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(users.users.len(), 10);

    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(5),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(users.users.len(), 5);

    for (uidx, u) in users.users.iter().enumerate() {
        let user_id = UserId::new_unchecked("oidc", &format!("test_user_{uidx}"));
        let user_name = format!("test user {uidx}");
        assert_eq!(u.id, user_id);
        assert_eq!(u.name, user_name);
    }

    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: users.next_page_token.into(),
            page_size: Some(5),
        },
        state.clone(),
    )
    .await
    .unwrap();

    assert_eq!(users.users.len(), 5);

    for (uidx, u) in users.users.iter().enumerate() {
        let uidx = uidx + 5;
        let user_id = UserId::new_unchecked("oidc", &format!("test_user_{uidx}"));
        let user_name = format!("test user {uidx}");
        assert_eq!(u.id, user_id);
        assert_eq!(u.name, user_name);
    }

    // last page is empty
    let users = Backend::list_user(
        None,
        None,
        PaginationQuery {
            page_token: users.next_page_token.into(),
            page_size: Some(5),
        },
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(users.users.len(), 0);
    assert!(users.next_page_token.is_none());
}
