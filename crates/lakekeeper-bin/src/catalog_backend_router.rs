use std::sync::Arc;

use lakekeeper::{CONFIG, SecretBackend, service::endpoint_statistics::EndpointStatisticsSink};

use crate::{catalog_backend::CatalogBackend, secrets::SecretsEnum};

macro_rules! with_backend {
    ($($f:ident)::+ ($($arg:expr),* $(,)?)) => {
        match crate::CONFIG_BIN.catalog_backend {
            crate::config::CatalogBackendType::Postgres => {
                $($f)::+::<lakekeeper_storage_postgres::PostgresBackend>($($arg),*).await
            }
            #[cfg(feature = "storage-mariadb")]
            crate::config::CatalogBackendType::MariaDb => {
                $($f)::+::<lakekeeper_storage_mariadb::MariaDbBackend>($($arg),*).await
            }
            #[cfg(not(feature = "storage-mariadb"))]
            crate::config::CatalogBackendType::MariaDb => Err(anyhow::anyhow!(
                "this build has no MariaDB catalog backend (cargo feature `storage-mariadb`)"
            )),
        }
    };
}
pub(crate) use with_backend;

/// Build the default catalog state + secrets backend + endpoint statistics
/// sink from the binary's runtime configuration.
pub(crate) async fn connect_for_serve<B: CatalogBackend>() -> anyhow::Result<(
    B::State,
    SecretsEnum<B::SecretStore>,
    Arc<dyn EndpointStatisticsSink>,
)> {
    let state = B::connect().await?;
    B::spawn_pool_metrics(&state);

    let secrets = match CONFIG.secret_backend {
        SecretBackend::KV2 => lakekeeper_secrets_kv2::SecretsState::from_config(
            lakekeeper_secrets_kv2::config::CONFIG
                .kv2
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("Need vault config to use vault as backend"))?,
        )
        .await?
        .into(),
        SecretBackend::Postgres => SecretsEnum::Catalog(B::secret_store(&state)),
    };

    let stats = B::statistics_sink(&state);
    Ok((state, secrets, stats))
}
