//! The secret store of the catalog database, on every backend.

use lakekeeper::service::{
    secrets::{SecretId, SecretStore},
    storage::{S3Credential, StorageCredential, s3::S3AccessKeyCredential},
};
use lakekeeper_integration_tests::{Backend, TestPool, migrate, test_state};

#[sqlx::test]
async fn test_write_read_secret(pool: TestPool) {
    migrate(&pool).await;
    let state =
        <Backend as lakekeeper_integration_tests::TestBackend>::secret_store(&test_state(&pool));

    let secret: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
        access_key_id: "my access key".to_string(),
        secret_access_key: "my secret key".to_string(),
        external_id: None,
    })
    .into();

    let secret_id = state.create_storage_secret(secret.clone()).await.unwrap();

    let read_secret = state.require_storage_secret_by_id(secret_id).await.unwrap();

    assert_eq!(&*read_secret.secret, &secret);
}

#[sqlx::test]
async fn test_read_missing_secret(pool: TestPool) {
    migrate(&pool).await;
    let state =
        <Backend as lakekeeper_integration_tests::TestBackend>::secret_store(&test_state(&pool));
    let missing_secret_id = SecretId::from(uuid::Uuid::new_v4());
    let read_secret = state
        .get_secret_by_id_impl::<StorageCredential>(missing_secret_id)
        .await;
    assert!(read_secret.unwrap().is_none());
}

#[sqlx::test]
async fn test_delete_secret(pool: TestPool) {
    migrate(&pool).await;
    let state =
        <Backend as lakekeeper_integration_tests::TestBackend>::secret_store(&test_state(&pool));

    let secret: StorageCredential = S3Credential::AccessKey(S3AccessKeyCredential {
        access_key_id: "my access key".to_string(),
        secret_access_key: "my secret key".to_string(),
        external_id: None,
    })
    .into();

    let secret_id = state.create_storage_secret(secret.clone()).await.unwrap();

    state.delete_secret(&secret_id).await.unwrap();

    let read_secret = state.require_storage_secret_by_id(secret_id).await;

    assert!(read_secret.is_err());
}

/// Deleting a secret removes that one only. The reads skip the cache, so they see the table.
#[sqlx::test]
async fn test_delete_secret_keeps_the_others(pool: TestPool) {
    migrate(&pool).await;
    let state =
        <Backend as lakekeeper_integration_tests::TestBackend>::secret_store(&test_state(&pool));
    let credential = |name: &str| -> StorageCredential {
        S3Credential::AccessKey(S3AccessKeyCredential {
            access_key_id: name.to_string(),
            secret_access_key: format!("{name} secret"),
            external_id: None,
        })
        .into()
    };
    let (kept, deleted) = (credential("kept"), credential("deleted"));
    let kept_id = state.create_storage_secret(kept.clone()).await.unwrap();
    let deleted_id = state.create_storage_secret(deleted).await.unwrap();

    state.delete_secret(&deleted_id).await.unwrap();

    let read_deleted = state
        .get_secret_by_id_impl::<StorageCredential>(deleted_id)
        .await
        .unwrap();
    assert!(read_deleted.is_none());
    let read_kept = state
        .get_secret_by_id_impl::<StorageCredential>(kept_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read_kept.secret, kept);
}
