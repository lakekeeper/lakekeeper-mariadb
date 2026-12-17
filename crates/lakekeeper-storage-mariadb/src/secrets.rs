//! Secrets stored in the catalog database, encrypted with AES-256-GCM under a key derived
//! (SHA-256) from `LAKEKEEPER__MARIADB_ENCRYPTION_KEY`. Each value is a random 12-byte
//! nonce followed by the ciphertext and tag; a wrong key or altered data fails to decrypt.

use aes_gcm::{
    Aes256Gcm, Key, KeyInit, Nonce,
    aead::{Aead, AeadCore, OsRng},
};
use async_trait::async_trait;
use lakekeeper::{
    api::{ErrorModel, Result},
    service::{
        health::{Health, HealthExt},
        secrets::{Secret, SecretId, SecretStore},
    },
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{MySqlPool, Row};

use crate::{ReadWrite, config::CONFIG};

const NONCE_LEN: usize = 12;

#[derive(Debug, Clone)]
pub struct SecretsState {
    pub read_write: ReadWrite,
}

impl SecretsState {
    #[must_use]
    pub fn from_pools(read_pool: MySqlPool, write_pool: MySqlPool) -> Self {
        Self {
            read_write: ReadWrite::from_pools(read_pool, write_pool),
        }
    }
}

fn cipher() -> Aes256Gcm {
    let key = Sha256::digest(CONFIG.mariadb_encryption_key.as_bytes());
    Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key))
}

fn secret_error(message: &str, r#type: &str, secret_id: Option<SecretId>) -> ErrorModel {
    ErrorModel::internal(message, r#type, None).append_details(
        secret_id
            .map(|id| vec![format!("secret_id: {id}")])
            .unwrap_or_default(),
    )
}

#[async_trait]
impl HealthExt for SecretsState {
    async fn health(&self) -> Vec<Health> {
        self.read_write.health().await
    }

    async fn update_health(&self) {
        self.read_write.update_health().await;
    }
}

#[async_trait]
impl SecretStore for SecretsState {
    async fn get_secret_by_id_impl<S: for<'de> Deserialize<'de>>(
        &self,
        secret_id: SecretId,
    ) -> Result<Option<Secret<S>>> {
        let row =
            sqlx::query("SELECT secret, created_at, updated_at FROM secret WHERE secret_id = ?")
                .bind(secret_id.as_uuid())
                .fetch_optional(&self.read_write.read_pool)
                .await
                .map_err(|e| {
                    secret_error("Error fetching secret", "SecretFetchError", Some(secret_id))
                        .append_details(vec![e.to_string()])
                })?;
        let Some(row) = row else {
            return Ok(None);
        };

        let stored: Vec<u8> = row.get("secret");
        // The error is not attached: it could reveal something about the secret.
        let parse_error =
            || secret_error("Error parsing secret", "SecretParseError", Some(secret_id));
        if stored.len() < NONCE_LEN {
            return Err(parse_error().into());
        }
        let (nonce, ciphertext) = stored.split_at(NONCE_LEN);
        let plaintext = cipher()
            .decrypt(Nonce::from_slice(nonce), ciphertext)
            .map_err(|_| parse_error())?;
        let secret = serde_json::from_slice(&plaintext).map_err(|_| parse_error())?;

        Ok(Some(Secret {
            secret_id,
            secret,
            created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
            updated_at: row
                .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
                .map(|t| t.and_utc()),
        }))
    }

    async fn create_secret_impl<S: Send + Sync + Serialize + std::fmt::Debug>(
        &self,
        secret: S,
    ) -> Result<SecretId> {
        // The secret itself is redacted by its `Debug` implementation.
        let plaintext = serde_json::to_vec(&secret).map_err(|_| {
            secret_error("Error serializing secret", "SecretSerializeError", None)
                .append_details(vec![format!("secret: {secret:?}")])
        })?;
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let ciphertext = cipher()
            .encrypt(&nonce, plaintext.as_slice())
            .map_err(|_| secret_error("Error encrypting secret", "SecretCreateError", None))?;
        let mut stored = nonce.to_vec();
        stored.extend_from_slice(&ciphertext);

        let secret_id = SecretId::from(uuid::Uuid::now_v7());
        sqlx::query("INSERT INTO secret (secret_id, secret) VALUES (?, ?)")
            .bind(secret_id.as_uuid())
            .bind(stored)
            .execute(&self.read_write.write_pool)
            .await
            .map_err(|e| {
                ErrorModel::internal(
                    "Error creating secret",
                    "SecretCreateError",
                    Some(Box::new(e)),
                )
            })?;
        Ok(secret_id)
    }

    async fn delete_secret_impl(&self, secret_id: &SecretId) -> Result<()> {
        sqlx::query("DELETE FROM secret WHERE secret_id = ?")
            .bind(secret_id.as_uuid())
            .execute(&self.read_write.write_pool)
            .await
            .map_err(|e| {
                ErrorModel::internal(
                    "Error deleting secret",
                    "SecretDeleteError",
                    Some(Box::new(e)),
                )
                .append_details(vec![format!("secret_id: {secret_id}")])
            })?;
        Ok(())
    }
}
