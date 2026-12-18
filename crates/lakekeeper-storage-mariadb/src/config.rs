use std::sync::LazyLock;

use serde::{Deserialize, Serialize};

/// Default encryption key used by the MariaDB secrets backend when the
/// operator does not configure one.
pub const DEFAULT_ENCRYPTION_KEY: &str = "<This is unsafe, please set a proper key>";

pub static CONFIG: LazyLock<DynAppConfig> = LazyLock::new(get_config);

#[derive(Clone, Deserialize, Serialize, Debug)]
pub struct DynAppConfig {
    /// Encryption key used to encrypt secrets at rest in MariaDB.
    pub mariadb_encryption_key: String,
    pub mariadb_database_url_read: Option<String>,
    pub mariadb_database_url_write: Option<String>,
    pub mariadb_read_pool_connections: u32,
    pub mariadb_write_pool_connections: u32,
    pub mariadb_acquire_timeout: u64,
}

impl Default for DynAppConfig {
    fn default() -> Self {
        Self {
            mariadb_encryption_key: DEFAULT_ENCRYPTION_KEY.to_string(),
            mariadb_database_url_read: None,
            mariadb_database_url_write: None,
            mariadb_read_pool_connections: 10,
            mariadb_write_pool_connections: 5,
            mariadb_acquire_timeout: 5,
        }
    }
}

fn get_config() -> DynAppConfig {
    let defaults = figment::providers::Serialized::defaults(DynAppConfig::default());

    #[cfg(not(test))]
    let prefixes = &["LAKEKEEPER__"];
    #[cfg(test)]
    let prefixes = &["LAKEKEEPER_TEST__"];

    let mut config = figment::Figment::from(defaults);
    for prefix in prefixes {
        let env = figment::providers::Env::prefixed(prefix).split("__");
        config = config.merge(env);
    }

    config
        .extract::<DynAppConfig>()
        .expect("Valid MariaDB Configuration")
}
