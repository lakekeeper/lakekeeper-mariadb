use std::sync::LazyLock;

use serde::{Deserialize, Serialize};

pub(crate) static CONFIG_BIN: LazyLock<DynAppConfig> = LazyLock::new(get_config);

#[derive(Clone, Deserialize, Serialize, Debug, Default)]
pub(crate) struct DynAppConfig {
    /// Run migration before serving requests. This can simplify testing.
    /// We do not recommend enabling this in production, especially if
    /// multiple instances of Lakekeeper are running.
    pub(crate) debug: DebugConfig,
    pub(crate) catalog_backend: CatalogBackendType,
}

#[derive(Clone, Copy, Deserialize, Serialize, Debug, Default, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum CatalogBackendType {
    #[default]
    Postgres,
    MariaDb,
}

#[derive(Clone, Deserialize, Serialize, Debug, Default)]
pub(crate) struct DebugConfig {
    pub(crate) migrate_before_serve: bool,
    /// Run the serve command unless another command is specified.
    pub(crate) auto_serve: bool,
    /// Include file names and line numbers in log output.
    /// This is useful for debugging but can be disabled for cleaner logs in production.
    pub(crate) extended_logs: bool,
}

fn get_config() -> DynAppConfig {
    match config_figment().extract::<DynAppConfig>() {
        Ok(c) => c,
        Err(e) => {
            panic!("Failed to extract Lakekeeper Binary config: {e}");
        }
    }
}

fn config_figment() -> figment::Figment {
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
}

#[cfg(test)]
#[allow(clippy::result_large_err)]
mod tests {
    use super::*;

    #[test]
    fn catalog_backend_defaults_to_postgres() {
        figment::Jail::expect_with(|_jail| {
            assert_eq!(get_config().catalog_backend, CatalogBackendType::Postgres);
            Ok(())
        });
    }

    #[test]
    fn catalog_backend_parses_postgres() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CATALOG_BACKEND", "postgres");
            assert_eq!(get_config().catalog_backend, CatalogBackendType::Postgres);
            Ok(())
        });
    }

    #[test]
    fn catalog_backend_parses_mariadb() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CATALOG_BACKEND", "mariadb");
            assert_eq!(get_config().catalog_backend, CatalogBackendType::MariaDb);
            Ok(())
        });
    }

    #[test]
    fn catalog_backend_rejects_invalid_values() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__CATALOG_BACKEND", "mysql");
            assert!(config_figment().extract::<DynAppConfig>().is_err());
            Ok(())
        });
    }

    #[test]
    fn test_migrate_before_serve_env_vars() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.debug.migrate_before_serve);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__MIGRATE_BEFORE_SERVE", "true");
            let config = get_config();
            assert!(config.debug.migrate_before_serve);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__MIGRATE_BEFORE_SERVE", "false");
            let config = get_config();
            assert!(!config.debug.migrate_before_serve);
            Ok(())
        });
    }

    #[test]
    fn test_auto_serve_env_vars() {
        figment::Jail::expect_with(|_jail| {
            let config = get_config();
            assert!(!config.debug.auto_serve);
            Ok(())
        });

        figment::Jail::expect_with(|jail| {
            jail.set_env("LAKEKEEPER_TEST__DEBUG__AUTO_SERVE", "true");
            let config = get_config();
            assert!(config.debug.auto_serve);
            Ok(())
        });
    }
}
