//! Bootstrapping the catalog, on every backend.

use lakekeeper::service::{CatalogStore as _, WriteTransaction};
use lakekeeper_integration_tests::{Backend, CatalogState, TestPool, migrate, test_state};

async fn bootstrap(state: &CatalogState, terms_accepted: bool) -> bool {
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let success = Backend::bootstrap(terms_accepted, transaction.transaction())
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    success
}

#[sqlx::test]
async fn test_bootstrap(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let data = Backend::get_server_info(state.clone()).await.unwrap();
    assert!(data.is_open_for_bootstrap());
    assert!(!data.terms_accepted());

    assert!(bootstrap(&state, true).await);
    let data = Backend::get_server_info(state.clone()).await.unwrap();
    assert!(!data.is_open_for_bootstrap());
    assert!(data.terms_accepted());

    assert!(!bootstrap(&state, true).await);
}

#[sqlx::test]
async fn test_reopen_for_bootstrap_round_trip(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    // Fresh server: already open. reopen must refuse so the operator
    // notices they're calling it in the wrong state.
    let err = Backend::reopen_for_bootstrap(state.clone())
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("already open"),
        "expected 'already open' refusal; got: {err}"
    );

    // Bootstrap, then reopen, then verify state is set up for /bootstrap again.
    let initial = Backend::get_server_info(state.clone()).await.unwrap();
    let server_id_before = initial.server_id();
    bootstrap(&state, true).await;
    let after_bootstrap = Backend::get_server_info(state.clone()).await.unwrap();
    assert!(!after_bootstrap.is_open_for_bootstrap());
    assert!(after_bootstrap.terms_accepted());

    let returned_id = Backend::reopen_for_bootstrap(state.clone()).await.unwrap();
    assert_eq!(returned_id, server_id_before);

    let after_reopen = Backend::get_server_info(state.clone()).await.unwrap();
    assert!(after_reopen.is_open_for_bootstrap());
    // server_id and terms_accepted are intentionally preserved.
    assert_eq!(after_reopen.server_id(), server_id_before);
    assert!(
        after_reopen.terms_accepted(),
        "terms_accepted must not be reset by reopen — only the next bootstrap call rewrites it"
    );

    // After reopen, bootstrap is callable again.
    assert!(
        bootstrap(&state, true).await,
        "bootstrap should succeed after reopen"
    );
}
