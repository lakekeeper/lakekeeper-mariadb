//! Projects through the catalog store, on every backend.

use http::StatusCode;
use lakekeeper::service::{CatalogStore as _, ProjectId, ReadTransaction, WriteTransaction};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, initialize_warehouse, migrate, test_state,
};

async fn create_project(state: &CatalogState) -> ProjectId {
    let project_id = ProjectId::new_random();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_project(&project_id, "project".to_string(), t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();
    project_id
}

async fn project_exists(state: &CatalogState, project_id: &ProjectId) -> bool {
    let mut t = ReadTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::get_project(project_id, t.transaction())
        .await
        .unwrap()
        .is_some()
}

#[sqlx::test]
async fn renaming_a_missing_project_is_not_found(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();

    let err = Backend::rename_project(&ProjectId::new_random(), "name", t.transaction())
        .await
        .unwrap_err();

    assert_eq!(err.error.code, StatusCode::NOT_FOUND);
}

#[sqlx::test]
async fn deleting_a_missing_project_is_not_found(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();

    let err = Backend::delete_project_impl(&ProjectId::new_random(), t.transaction())
        .await
        .unwrap_err();

    assert_eq!(err.error.code, StatusCode::NOT_FOUND);
}

#[sqlx::test]
async fn an_empty_project_can_be_deleted(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let project_id = create_project(&state).await;
    assert!(project_exists(&state, &project_id).await);

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let synced_users = Backend::delete_project_impl(&project_id, t.transaction())
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert!(synced_users.is_empty());
    assert!(!project_exists(&state, &project_id).await);
}

#[sqlx::test]
async fn a_project_with_a_warehouse_cannot_be_deleted(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, _) = initialize_warehouse(state.clone(), None, None, None, true).await;

    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let err = Backend::delete_project_impl(&project_id, t.transaction())
        .await
        .unwrap_err();
    drop(t);

    assert_eq!(err.error.code, StatusCode::CONFLICT);
    assert!(project_exists(&state, &project_id).await);
}
