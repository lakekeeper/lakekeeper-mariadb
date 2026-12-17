use lakekeeper::{
    api::ErrorModel,
    service::{CatalogBackendError, CatalogBackendErrorType, DatabaseIntegrityError, UserId},
};
use serde::de::DeserializeOwned;

/// The name of a `GET_LOCK` lock that belongs to the database of `conn`. Lock names are shared by
/// the whole server, so two catalogs in different databases of one server would otherwise wait for
/// each other. The database is part of the name as a hash, since a name is at most 64 characters.
pub(crate) async fn database_lock_name(
    conn: &mut sqlx::MySqlConnection,
    name: &str,
) -> sqlx::Result<String> {
    let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(conn)
        .await?;
    let mut hasher = xxhash_rust::xxh3::Xxh3Default::new();
    hasher.update(database.unwrap_or_default().as_bytes());
    Ok(format!("lakekeeper-{name}-{:016x}", hasher.digest()))
}

/// The first row of the response of a statement with `RETURNING`, which the caller reads whole
/// with `fetch_all`: `fetch_optional` stops after the first row, and an error the server sends
/// after it (a foreign key or trigger failure) would surface on the connection's next statement.
pub(crate) fn first_row<T>(rows: Vec<T>) -> Option<T> {
    rows.into_iter().next()
}

/// Name of the key or constraint a MariaDB error refers to. sqlx reports constraint names
/// only for Postgres; MariaDB puts them in the message: "Duplicate entry '…' for key 'name'",
/// "… CONSTRAINT `name` FOREIGN KEY …", "CONSTRAINT `name` failed for …".
pub(crate) fn constraint(error: &sqlx::Error) -> Option<&str> {
    let message = error.as_database_error()?.message();
    if let Some(rest) = message.split("for key '").nth(1) {
        return rest.split('\'').next();
    }
    message.split("CONSTRAINT `").nth(1)?.split('`').next()
}

/// MariaDB error 1205: a statement waited longer than `innodb_lock_wait_timeout` for a lock.
const ER_LOCK_WAIT_TIMEOUT: u16 = 1205;

/// MariaDB deadlocks and serialization failures (SQLSTATE class 40) are retryable conflicts,
/// as in Postgres. So is a lock wait timeout, which has no SQLSTATE of its own: Postgres waits
/// for a lock without a limit by default, MariaDB gives up after 50 seconds, and the caller can
/// try again.
fn is_concurrent_modification(error: &sqlx::Error) -> bool {
    let Some(db) = error.as_database_error() else {
        return false;
    };
    db.code().is_some_and(|code| code.starts_with("40"))
        || db
            .try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>()
            .is_some_and(|e| e.number() == ER_LOCK_WAIT_TIMEOUT)
}

pub(crate) fn backend_error(error: sqlx::Error) -> CatalogBackendError {
    if is_concurrent_modification(&error) {
        CatalogBackendError::new(error, CatalogBackendErrorType::ConcurrentModification)
    } else {
        CatalogBackendError::new_unexpected(error)
    }
}

pub(crate) fn error_model(error: sqlx::Error, message: impl Into<String>) -> ErrorModel {
    if error
        .as_database_error()
        .is_some_and(|db| db.is_unique_violation())
    {
        ErrorModel::conflict(message, "EntityAlreadyExists", Some(Box::new(error)))
    } else if is_concurrent_modification(&error) {
        ErrorModel::conflict(
            "Concurrent modification failed.",
            "TransactionFailed",
            Some(Box::new(error)),
        )
    } else {
        ErrorModel::internal(message, "DatabaseError", Some(Box::new(error)))
    }
}

/// Reads a Lakekeeper enum stored as its serde label (the labels of the `ENUM` columns).
pub(crate) fn enum_from_db<T: DeserializeOwned>(value: &str) -> Result<T, DatabaseIntegrityError> {
    serde_json::from_value(serde_json::Value::String(value.to_string())).map_err(|_| {
        DatabaseIntegrityError::new(format!("Unknown value '{value}' in the database"))
    })
}

pub(crate) fn json_from_db<T: DeserializeOwned>(value: &str) -> Result<T, DatabaseIntegrityError> {
    serde_json::from_str(value)
        .map_err(|e| DatabaseIntegrityError::new(format!("Invalid JSON in the database: {e}")))
}

pub(crate) fn user_id_from_db(s: &str) -> Result<UserId, DatabaseIntegrityError> {
    UserId::try_from(s).map_err(|e| DatabaseIntegrityError::new(e.message))
}

/// The oldest MariaDB version the catalog runs on: `UPDATE ... RETURNING` and `UUID_V7()`.
const MINIMUM_VERSION: (u32, u32) = (13, 0);

/// Whether the version string a server reports is a supported MariaDB, and if not, why.
///
/// MariaDB reports `13.0.2-MariaDB-ubu2604`, or `5.5.5-13.0.2-MariaDB` when a replication
/// compatible prefix is set; MySQL reports `8.4.0`.
pub(crate) fn check_server_version(reported: &str) -> Result<(), String> {
    let version = reported.strip_prefix("5.5.5-").unwrap_or(reported);
    let too_old = || {
        format!(
            "The catalog database reports `{reported}`: Lakekeeper needs MariaDB {}.{} or newer, \
             and does not support MySQL",
            MINIMUM_VERSION.0, MINIMUM_VERSION.1
        )
    };
    if !version.contains("MariaDB") {
        return Err(too_old());
    }
    let mut numbers = version
        .split(|c: char| !c.is_ascii_digit())
        .filter(|part| !part.is_empty())
        .map(str::parse::<u32>);
    match (numbers.next(), numbers.next()) {
        (Some(Ok(major)), Some(Ok(minor))) if (major, minor) >= MINIMUM_VERSION => Ok(()),
        _ => Err(too_old()),
    }
}

/// # Errors
/// If the server cannot be asked, or is not a supported MariaDB.
pub(crate) async fn ensure_supported_server(pool: &sqlx::MySqlPool) -> anyhow::Result<()> {
    let reported: String = sqlx::query_scalar("SELECT VERSION()")
        .fetch_one(pool)
        .await?;
    check_server_version(&reported).map_err(anyhow::Error::msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Message(&'static str);

    impl std::fmt::Display for Message {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for Message {}

    impl sqlx::error::DatabaseError for Message {
        fn message(&self) -> &str {
            self.0
        }
        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }
        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn constraint_of(message: &'static str) -> Option<String> {
        constraint(&sqlx::Error::Database(Box::new(Message(message)))).map(str::to_string)
    }

    #[test]
    fn constraint_is_read_from_mariadb_messages() {
        assert_eq!(
            constraint_of("Duplicate entry 'p-w' for key 'unique_warehouse_name_in_project'")
                .as_deref(),
            Some("unique_warehouse_name_in_project")
        );
        assert_eq!(
            constraint_of(
                "Cannot add or update a child row: a foreign key constraint fails (`db`.`warehouse`, \
                 CONSTRAINT `warehouse_project_id_fk` FOREIGN KEY (`project_id`) REFERENCES `project` (`project_id`))"
            )
            .as_deref(),
            Some("warehouse_project_id_fk")
        );
        assert_eq!(
            constraint_of("CONSTRAINT `grant_resource_target` failed for `db`.`grant_assignment`")
                .as_deref(),
            Some("grant_resource_target")
        );
        assert_eq!(constraint_of("Lock wait timeout exceeded"), None);
    }

    #[test]
    fn supported_versions_are_accepted() {
        for version in [
            "13.0.2-MariaDB-ubu2604",
            "13.0.0-MariaDB",
            "5.5.5-13.1.4-MariaDB",
            "14.2.1-MariaDB-log",
            "100.0.0-MariaDB",
        ] {
            assert_eq!(check_server_version(version), Ok(()), "{version}");
        }
    }

    #[test]
    fn older_mariadb_and_mysql_are_refused() {
        for version in [
            "12.3.1-MariaDB",
            "11.4.13-MariaDB-ubu2404",
            "10.11.9-MariaDB",
            "5.5.5-10.6.18-MariaDB",
            "8.4.0",
            "9.1.0-log",
            "13.0.2",
            "",
            "MariaDB",
        ] {
            assert!(check_server_version(version).is_err(), "{version}");
        }
    }
}
