//! A lock wait that outlasts `innodb_lock_wait_timeout` is a retryable conflict, not an
//! internal error.

use std::time::Duration;

use lakekeeper::service::{
    ApplyTagError, CatalogBackendErrorType, CatalogCreateTagDefinitionRequest, CatalogTagOps as _,
    TagDefinitionId, TagId, TagScope, TagSource, TagTarget, TagValueSpec, WriteTransaction,
};
use lakekeeper_integration_tests::{
    BIND, Backend, CatalogState, TestPool, initialize_warehouse, migrate, test_state,
};
use sqlx::mysql::MySqlPoolOptions;

#[sqlx::test]
async fn a_lock_wait_timeout_is_a_retryable_conflict(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let def_id = TagDefinitionId::new_random();
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    Backend::create_tag_definition(
        &project_id,
        CatalogCreateTagDefinitionRequest::builder()
            .tag_definition_id(def_id)
            .name("pii")
            .scope(&[TagScope::Warehouse])
            .value_spec(TagValueSpec::Marker)
            .build(),
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let target = TagTarget::Warehouse(warehouse_id);
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let (tag, _) = Backend::apply_tag(
        TagId::new_random(),
        def_id,
        target,
        None,
        TagSource::Manual,
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    // One transaction holds the row; the apply of another waits one second, then gives up.
    let mut holder = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let [tag_id, ..] = BIND;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT tag_id FROM tag WHERE tag_id = {tag_id} FOR UPDATE"
    )))
    .bind(*tag.tag_id)
    .execute(&mut **holder.transaction())
    .await
    .unwrap();

    let impatient = MySqlPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET SESSION innodb_lock_wait_timeout = 1")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let impatient = CatalogState::from_pools(impatient.clone(), impatient);
    let mut t = WriteTransaction::<Backend>::begin(impatient).await.unwrap();
    let err = Backend::apply_tag(
        TagId::new_random(),
        def_id,
        target,
        Some("changed"),
        TagSource::Manual,
        t.transaction(),
    )
    .await
    .unwrap_err();
    drop(holder);

    let ApplyTagError::CatalogBackendError(err) = err else {
        panic!("expected a backend error, got {err:?}");
    };
    assert_eq!(err.r#type, CatalogBackendErrorType::ConcurrentModification);
}
