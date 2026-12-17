//! Secrets of the MariaDB catalog are stored encrypted and fail to read when altered.

use lakekeeper::service::{
    SecretStore as _,
    storage::{S3Credential, StorageCredential, s3::S3AccessKeyCredential},
};
use lakekeeper_integration_tests::{Backend, TestPool, migrate, test_state};

fn credential() -> StorageCredential {
    S3Credential::AccessKey(S3AccessKeyCredential {
        access_key_id: "visible-access-key".to_string(),
        secret_access_key: "visible-secret-key".to_string(),
        external_id: None,
    })
    .into()
}

async fn stored(pool: &TestPool, secret_id: lakekeeper::service::SecretId) -> Vec<u8> {
    sqlx::query_scalar("SELECT secret FROM secret WHERE secret_id = ?")
        .bind(secret_id.as_uuid())
        .fetch_one(pool)
        .await
        .unwrap()
}

async fn overwrite(pool: &TestPool, secret_id: lakekeeper::service::SecretId, bytes: Vec<u8>) {
    sqlx::query("UPDATE secret SET secret = ? WHERE secret_id = ?")
        .bind(bytes)
        .bind(secret_id.as_uuid())
        .execute(pool)
        .await
        .unwrap();
}

/// The stored value holds neither the secret nor a reusable ciphertext: every secret gets its own
/// nonce.
#[sqlx::test]
async fn a_secret_is_stored_encrypted_under_a_nonce_of_its_own(pool: TestPool) {
    migrate(&pool).await;
    let store = Backend::secret_store(&test_state(&pool));
    let first = store.create_storage_secret(credential()).await.unwrap();
    let second = store.create_storage_secret(credential()).await.unwrap();

    let (first_bytes, second_bytes) = (stored(&pool, first).await, stored(&pool, second).await);

    assert!(
        !String::from_utf8_lossy(&first_bytes).contains("visible-secret-key"),
        "the secret is stored in the clear"
    );
    assert_ne!(first_bytes, second_bytes);
    assert_ne!(first_bytes[..12], second_bytes[..12]);
}

#[sqlx::test]
async fn an_altered_secret_is_refused(pool: TestPool) {
    migrate(&pool).await;
    let store = Backend::secret_store(&test_state(&pool));
    let secret_id = store.create_storage_secret(credential()).await.unwrap();
    let mut bytes = stored(&pool, secret_id).await;
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    overwrite(&pool, secret_id, bytes).await;

    let err = store
        .get_secret_by_id_impl::<StorageCredential>(secret_id)
        .await
        .unwrap_err();

    assert_eq!(err.error.r#type, "SecretParseError");
    // The error does not carry what failed to decrypt.
    assert!(!format!("{err:?}").contains("visible-secret-key"));
}

#[sqlx::test]
async fn a_value_shorter_than_a_nonce_is_refused(pool: TestPool) {
    migrate(&pool).await;
    let store = Backend::secret_store(&test_state(&pool));
    let secret_id = store.create_storage_secret(credential()).await.unwrap();
    overwrite(&pool, secret_id, vec![1, 2, 3]).await;

    let err = store
        .get_secret_by_id_impl::<StorageCredential>(secret_id)
        .await
        .unwrap_err();

    assert_eq!(err.error.r#type, "SecretParseError");
}

#[sqlx::test]
async fn deleting_a_secret_twice_is_not_an_error(pool: TestPool) {
    migrate(&pool).await;
    let store = Backend::secret_store(&test_state(&pool));
    let secret_id = store.create_storage_secret(credential()).await.unwrap();

    store.delete_secret(&secret_id).await.unwrap();
    store.delete_secret(&secret_id).await.unwrap();

    assert!(
        store
            .get_secret_by_id_impl::<StorageCredential>(secret_id)
            .await
            .unwrap()
            .is_none()
    );
}
