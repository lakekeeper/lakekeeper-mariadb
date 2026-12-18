use std::sync::Arc;

use iceberg::spec::FormatVersion;
use lakekeeper::{
    ProjectId, SecretId, WarehouseId,
    api::management::v1::{DeleteWarehouseQuery, warehouse::TabularDeleteProfile},
    service::{
        AllowedFormatVersions, CatalogCreateWarehouseError, CatalogCreateWarehouseRequest,
        CatalogDeleteWarehouseError, CatalogGetWarehouseByIdError, CatalogGetWarehouseByNameError,
        CatalogListWarehousesError, CatalogRenameWarehouseError, DatabaseIntegrityError,
        DeletedWarehouse, EnsureWarehouseSpecMutableError, ManagedBy, ProjectIdNotFoundError,
        RenamedWarehouse, ResolvedWarehouse, SetWarehouseDeletionProfileError,
        SetWarehouseFormatVersionPolicyError, SetWarehouseManagedByError,
        SetWarehouseProtectedError, SetWarehouseStatusError, StorageProfileSerializationError,
        UpdateWarehouseStorageProfileError, UpdatedWarehouseStorage, WarehouseAlreadyExists,
        WarehouseFormatVersionPolicy, WarehouseHasUnfinishedTasks, WarehouseIdAlreadyExists,
        WarehouseIdNotFound, WarehouseNotEmpty, WarehouseProtected, WarehouseSpecLocked,
        WarehouseStatus, WarehouseVersion, storage::StorageProfile,
    },
};
use sqlx::{AssertSqlSafe, MySqlConnection, MySqlPool, Row, mysql::MySqlRow};
use uuid::fmt::Hyphenated;

use crate::dbutils::{backend_error, constraint, enum_from_db, json_from_db};

const WAREHOUSE_COLUMNS: &str = "project_id, warehouse_id, warehouse_name, storage_profile, \
    storage_secret_id, status, tabular_delete_mode, tabular_expiration_seconds, protected, \
    allowed_format_versions, default_format_version, managed_by, updated_at, version";

fn warehouse_from_row(row: &MySqlRow) -> Result<ResolvedWarehouse, DatabaseIntegrityError> {
    let tabular_delete_profile = match row.get::<&str, _>("tabular_delete_mode") {
        "soft" => TabularDeleteProfile::Soft {
            expiration_seconds: chrono::Duration::seconds(
                row.get::<Option<i64>, _>("tabular_expiration_seconds").ok_or_else(|| {
                    DatabaseIntegrityError::new(
                        "Did not find `expiration_seconds` for warehouse with soft deletion enabled.",
                    )
                })?,
            ),
        },
        _ => TabularDeleteProfile::Hard {},
    };
    let allowed_format_versions = json_from_db::<Vec<i16>>(row.get("allowed_format_versions"))?
        .into_iter()
        .map(format_version_from_db)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(ResolvedWarehouse {
        warehouse_id: row.get::<Hyphenated, _>("warehouse_id").into_uuid().into(),
        name: row.get("warehouse_name"),
        project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
        storage_profile: json_from_db(row.get("storage_profile"))?,
        storage_secret_id: row
            .get::<Option<Hyphenated>, _>("storage_secret_id")
            .map(|id| SecretId::from(id.into_uuid())),
        status: enum_from_db(row.get("status"))?,
        tabular_delete_profile,
        protected: row.get("protected"),
        managed_by: enum_from_db(row.get("managed_by"))?,
        allowed_format_versions: AllowedFormatVersions::try_new(allowed_format_versions).map_err(
            |_| {
                DatabaseIntegrityError::new(
                    "Stored allowed_format_versions for warehouse is empty.",
                )
            },
        )?,
        default_format_version: row
            .get::<Option<i16>, _>("default_format_version")
            .map(format_version_from_db)
            .transpose()?,
        updated_at: row
            .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
            .map(|t| t.and_utc()),
        version: WarehouseVersion::from(row.get::<i64, _>("version")),
    })
}

fn format_version_from_db(value: i16) -> Result<FormatVersion, DatabaseIntegrityError> {
    match value {
        1 => Ok(FormatVersion::V1),
        2 => Ok(FormatVersion::V2),
        3 => Ok(FormatVersion::V3),
        other => Err(DatabaseIntegrityError::new(format!(
            "Invalid table format version '{other}' stored for warehouse."
        ))),
    }
}

fn format_versions_to_db(allowed: &AllowedFormatVersions) -> String {
    let versions: Vec<i16> = allowed.as_slice().iter().map(|v| *v as i16).collect();
    serde_json::to_string(&versions).unwrap_or_else(|_| "[]".to_string())
}

fn delete_mode_to_db(profile: &TabularDeleteProfile) -> (&'static str, Option<i64>) {
    match profile {
        TabularDeleteProfile::Soft { expiration_seconds } => {
            ("soft", Some(expiration_seconds.num_seconds()))
        }
        TabularDeleteProfile::Hard {} => ("hard", None),
    }
}

/// Updates the warehouse and reads it back in the same transaction; "no row" is
/// [`WarehouseIdNotFound`]. `UPDATE ... RETURNING` is not used: MariaDB returns no row for
/// an update that changes nothing.
async fn update_warehouse(
    set: &str,
    bind: impl FnOnce(
        sqlx::query::Query<'_, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    ) -> sqlx::query::Query<'_, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    active_only: bool,
    warehouse_id: WarehouseId,
    connection: &mut MySqlConnection,
) -> Result<Result<ResolvedWarehouse, WarehouseIdNotFound>, lakekeeper::service::CatalogBackendError>
{
    let condition = if active_only {
        " AND status = 'active'"
    } else {
        ""
    };
    // `AssertSqlSafe`: only the caller's constant SET clause and `condition` are interpolated.
    bind(sqlx::query(AssertSqlSafe(format!(
        "UPDATE warehouse SET {set} WHERE warehouse_id = ?{condition}"
    ))))
    .bind(*warehouse_id)
    .execute(&mut *connection)
    .await
    .map_err(backend_error)?;
    let row = sqlx::query(AssertSqlSafe(format!(
        "SELECT {WAREHOUSE_COLUMNS} FROM warehouse WHERE warehouse_id = ?{condition}"
    )))
    .bind(*warehouse_id)
    .fetch_optional(connection)
    .await
    .map_err(backend_error)?;
    match row {
        Some(row) => Ok(Ok(warehouse_from_row(&row)
            .map_err(lakekeeper::service::CatalogBackendError::new_unexpected)?)),
        None => Ok(Err(WarehouseIdNotFound::new(warehouse_id))),
    }
}

pub(crate) async fn create_warehouse(
    project_id: &ProjectId,
    request: CatalogCreateWarehouseRequest,
    connection: &mut MySqlConnection,
) -> Result<ResolvedWarehouse, CatalogCreateWarehouseError> {
    let CatalogCreateWarehouseRequest {
        warehouse_name,
        warehouse_id,
        storage_profile,
        storage_secret_id,
        delete_profile,
        format_version_policy,
        managed_by,
    } = request;
    let storage_profile =
        serde_json::to_string(&storage_profile).map_err(StorageProfileSerializationError::from)?;
    let (delete_mode, expiration_seconds) = delete_mode_to_db(&delete_profile);

    let sql = format!(
        "INSERT INTO warehouse (warehouse_id, warehouse_name, project_id, storage_profile,
            storage_secret_id, status, tabular_expiration_seconds, tabular_delete_mode,
            allowed_format_versions, default_format_version, managed_by)
         VALUES (COALESCE(?, UUID_V7()), ?, ?, ?, ?, 'active', ?, ?, ?, ?, ?)
         RETURNING {WAREHOUSE_COLUMNS}"
    );
    let row = sqlx::query(AssertSqlSafe(sql))
        .bind(warehouse_id.map(|id| *id))
        .bind(&warehouse_name)
        .bind(project_id.as_str())
        .bind(storage_profile)
        .bind(storage_secret_id.map(|id| id.into_uuid()))
        .bind(expiration_seconds)
        .bind(delete_mode)
        .bind(format_versions_to_db(
            &format_version_policy.allowed_format_versions,
        ))
        .bind(
            format_version_policy
                .default_format_version
                .map(|v| v as i16),
        )
        .bind(managed_by.to_string())
        .fetch_all(&mut *connection)
        .await
        .map(crate::dbutils::first_row)
        .and_then(|row| row.ok_or(sqlx::Error::RowNotFound))
        .map_err(|e| match constraint(&e) {
            Some("unique_warehouse_name_in_project") => CatalogCreateWarehouseError::from(
                WarehouseAlreadyExists::new(warehouse_name.clone(), project_id.clone()),
            ),
            Some("PRIMARY") => match warehouse_id {
                Some(id) => WarehouseIdAlreadyExists::new(id).into(),
                None => backend_error(e).into(),
            },
            Some("warehouse_project_id_fk") => {
                ProjectIdNotFoundError::new(project_id.clone()).into()
            }
            _ => backend_error(e).into(),
        })?;
    let warehouse = warehouse_from_row(&row)?;

    sqlx::query(
        "INSERT INTO warehouse_statistics
             (number_of_views, number_of_tables, warehouse_id, `timestamp`)
         VALUES (0, 0, ?, get_stats_bucket(UTC_TIMESTAMP(6)))",
    )
    .bind(*warehouse.warehouse_id)
    .execute(connection)
    .await
    .map_err(backend_error)?;

    Ok(warehouse)
}

pub(crate) async fn list_warehouses(
    project_id: &ProjectId,
    include_status: Option<Vec<WarehouseStatus>>,
    pool: &MySqlPool,
) -> Result<Vec<ResolvedWarehouse>, CatalogListWarehousesError> {
    let statuses: Vec<String> = include_status
        .unwrap_or_else(|| vec![WarehouseStatus::Active])
        .iter()
        .map(ToString::to_string)
        .collect();
    let sql = format!(
        "SELECT {WAREHOUSE_COLUMNS} FROM warehouse WHERE project_id = ?
         AND status IN (SELECT s FROM JSON_TABLE(?, '$[*]' COLUMNS (s VARCHAR(16) PATH '$')) j)"
    );
    let rows = sqlx::query(AssertSqlSafe(sql))
        .bind(project_id.as_str())
        .bind(serde_json::to_string(&statuses).unwrap_or_else(|_| "[]".to_string()))
        .fetch_all(pool)
        .await
        .map_err(backend_error)?;
    rows.iter()
        .map(|row| warehouse_from_row(row).map_err(Into::into))
        .collect()
}

pub(crate) async fn get_warehouse_by_name(
    warehouse_name: &str,
    project_id: &ProjectId,
    pool: &MySqlPool,
) -> Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByNameError> {
    let sql = format!(
        "SELECT {WAREHOUSE_COLUMNS} FROM warehouse WHERE warehouse_name = ? AND project_id = ?"
    );
    let row = sqlx::query(AssertSqlSafe(sql))
        .bind(warehouse_name)
        .bind(project_id.as_str())
        .fetch_optional(pool)
        .await
        .map_err(backend_error)?;
    Ok(row.as_ref().map(warehouse_from_row).transpose()?)
}

pub(crate) async fn get_warehouse_by_id(
    warehouse_id: WarehouseId,
    pool: &MySqlPool,
) -> Result<Option<ResolvedWarehouse>, CatalogGetWarehouseByIdError> {
    let sql = format!("SELECT {WAREHOUSE_COLUMNS} FROM warehouse WHERE warehouse_id = ?");
    let row = sqlx::query(AssertSqlSafe(sql))
        .bind(*warehouse_id)
        .fetch_optional(pool)
        .await
        .map_err(backend_error)?;
    Ok(row.as_ref().map(warehouse_from_row).transpose()?)
}

pub(crate) async fn delete_warehouse(
    warehouse_id: WarehouseId,
    DeleteWarehouseQuery { force }: DeleteWarehouseQuery,
    connection: &mut MySqlConnection,
) -> Result<DeletedWarehouse, CatalogDeleteWarehouseError> {
    let unfinished = sqlx::query(
        "SELECT COUNT(*) AS task_count, queue_name FROM task WHERE warehouse_id = ? GROUP BY queue_name",
    )
    .bind(*warehouse_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(|e| backend_error(e).append_detail("Error fetching active tasks for warehouse"))?;
    if !unfinished.is_empty() {
        let task_descriptions = unfinished
            .iter()
            .map(|row| {
                format!(
                    "{} Tasks in queue '{}'",
                    row.get::<i64, _>("task_count"),
                    row.get::<String, _>("queue_name")
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        return Err(WarehouseHasUnfinishedTasks {
            stack: vec![format!("Unfinished tasks: {task_descriptions}")],
        }
        .into());
    }

    // The row stays locked until the transaction ends, so the protection checked here and
    // the project, name and secret the DELETE returns all describe the row it removes.
    let protected: bool =
        sqlx::query_scalar("SELECT protected FROM warehouse WHERE warehouse_id = ? FOR UPDATE")
            .bind(*warehouse_id)
            .fetch_optional(&mut *connection)
            .await
            .map_err(backend_error)?
            .ok_or_else(|| WarehouseIdNotFound::new(warehouse_id))?;
    if protected && !force {
        return Err(WarehouseProtected::new().into());
    }

    let deleted = sqlx::query(
        "DELETE FROM warehouse WHERE warehouse_id = ?
         RETURNING project_id, warehouse_name, storage_secret_id",
    )
    .bind(*warehouse_id)
    .fetch_all(connection)
    .await
    .map(crate::dbutils::first_row)
    .map_err(|e| match e.as_database_error() {
        Some(db) if db.is_foreign_key_violation() => {
            // A task inserted after the check above fails the DELETE on its foreign key and
            // gets the same error as that check.
            if constraint(&e) == Some("task_warehouse_id_fk") {
                WarehouseHasUnfinishedTasks::new().into()
            } else {
                WarehouseNotEmpty::new().into()
            }
        }
        _ => CatalogDeleteWarehouseError::from(backend_error(e)),
    })?
    .ok_or_else(|| WarehouseIdNotFound::new(warehouse_id))?;

    Ok(DeletedWarehouse {
        project_id: ProjectId::from_db_unchecked(deleted.get("project_id")),
        name: deleted.get("warehouse_name"),
        storage_secret_id: deleted
            .get::<Option<Hyphenated>, _>("storage_secret_id")
            .map(|id| SecretId::from(id.into_uuid())),
    })
}

pub(crate) async fn rename_warehouse(
    warehouse_id: WarehouseId,
    new_name: &str,
    connection: &mut MySqlConnection,
) -> Result<RenamedWarehouse, CatalogRenameWarehouseError> {
    let previous_name: String = sqlx::query_scalar(
        "SELECT warehouse_name FROM warehouse WHERE warehouse_id = ? AND status = 'active' FOR UPDATE",
    )
    .bind(*warehouse_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(backend_error)?
    .ok_or_else(|| WarehouseIdNotFound::new(warehouse_id))?;

    let warehouse = update_warehouse(
        "warehouse_name = ?",
        |q| q.bind(new_name),
        true,
        warehouse_id,
        connection,
    )
    .await??;
    Ok(RenamedWarehouse {
        warehouse,
        previous_name,
    })
}

pub(crate) async fn set_warehouse_deletion_profile(
    warehouse_id: WarehouseId,
    deletion_profile: &TabularDeleteProfile,
    connection: &mut MySqlConnection,
) -> Result<ResolvedWarehouse, SetWarehouseDeletionProfileError> {
    let (delete_mode, expiration_seconds) = delete_mode_to_db(deletion_profile);
    Ok(update_warehouse(
        "tabular_expiration_seconds = ?, tabular_delete_mode = ?",
        |q| q.bind(expiration_seconds).bind(delete_mode),
        true,
        warehouse_id,
        connection,
    )
    .await??)
}

pub(crate) async fn set_warehouse_status(
    warehouse_id: WarehouseId,
    status: WarehouseStatus,
    connection: &mut MySqlConnection,
) -> Result<ResolvedWarehouse, SetWarehouseStatusError> {
    Ok(update_warehouse(
        "status = ?",
        |q| q.bind(status.to_string()),
        false,
        warehouse_id,
        connection,
    )
    .await??)
}

pub(crate) async fn set_warehouse_protection(
    warehouse_id: WarehouseId,
    protected: bool,
    connection: &mut MySqlConnection,
) -> Result<ResolvedWarehouse, SetWarehouseProtectedError> {
    Ok(update_warehouse(
        "protected = ?",
        |q| q.bind(protected),
        false,
        warehouse_id,
        connection,
    )
    .await??)
}

pub(crate) async fn set_warehouse_managed_by(
    warehouse_id: WarehouseId,
    managed_by: ManagedBy,
    connection: &mut MySqlConnection,
) -> Result<ResolvedWarehouse, SetWarehouseManagedByError> {
    Ok(update_warehouse(
        "managed_by = ?",
        |q| q.bind(managed_by.to_string()),
        false,
        warehouse_id,
        connection,
    )
    .await??)
}

/// Re-reads `managed_by` with a row lock inside the write transaction and rejects the
/// spec mutation when the warehouse is externally managed and the caller has no bypass.
/// A missing warehouse is left to the mutation, which reports it.
pub(crate) async fn ensure_warehouse_spec_mutable(
    warehouse_id: WarehouseId,
    bypass: bool,
    connection: &mut MySqlConnection,
) -> Result<(), EnsureWarehouseSpecMutableError> {
    if bypass {
        return Ok(());
    }
    let managed_by: Option<String> =
        sqlx::query_scalar("SELECT managed_by FROM warehouse WHERE warehouse_id = ? FOR UPDATE")
            .bind(*warehouse_id)
            .fetch_optional(connection)
            .await
            .map_err(backend_error)?;
    if let Some(managed_by) = managed_by {
        let managed_by: ManagedBy = enum_from_db(&managed_by)?;
        if managed_by.is_externally_managed() {
            return Err(WarehouseSpecLocked::new(managed_by).into());
        }
    }
    Ok(())
}

pub(crate) async fn set_warehouse_format_version_policy(
    warehouse_id: WarehouseId,
    policy: &WarehouseFormatVersionPolicy,
    connection: &mut MySqlConnection,
) -> Result<ResolvedWarehouse, SetWarehouseFormatVersionPolicyError> {
    Ok(update_warehouse(
        "allowed_format_versions = ?, default_format_version = ?",
        |q| {
            q.bind(format_versions_to_db(&policy.allowed_format_versions))
                .bind(policy.default_format_version.map(|v| v as i16))
        },
        false,
        warehouse_id,
        connection,
    )
    .await??)
}

pub(crate) async fn update_storage_profile(
    warehouse_id: WarehouseId,
    storage_profile: StorageProfile,
    storage_secret_id: Option<SecretId>,
    connection: &mut MySqlConnection,
) -> Result<UpdatedWarehouseStorage, UpdateWarehouseStorageProfileError> {
    let storage_profile =
        serde_json::to_string(&storage_profile).map_err(StorageProfileSerializationError::from)?;

    let previous_secret_id: Option<Hyphenated> = sqlx::query_scalar::<_, Option<Hyphenated>>(
        "SELECT storage_secret_id FROM warehouse WHERE warehouse_id = ? AND status = 'active' FOR UPDATE",
    )
    .bind(*warehouse_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(backend_error)?
    .ok_or_else(|| WarehouseIdNotFound::new(warehouse_id))?;

    let warehouse = update_warehouse(
        "storage_profile = ?, storage_secret_id = ?",
        |q| {
            q.bind(storage_profile)
                .bind(storage_secret_id.map(|id| id.into_uuid()))
        },
        true,
        warehouse_id,
        connection,
    )
    .await??;
    Ok(UpdatedWarehouseStorage {
        warehouse,
        previous_secret_id: previous_secret_id.map(|id| SecretId::from(id.into_uuid())),
    })
}
