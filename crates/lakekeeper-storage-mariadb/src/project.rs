use std::{collections::HashSet, sync::Arc};

use lakekeeper::{
    ProjectId,
    api::ErrorModel,
    service::{
        GetProjectResponse, OnRoleConflict, Result, UserId, registered_system_roles,
        system_role_requests,
    },
};
use sqlx::{MySqlConnection, Row};

use crate::dbutils::user_id_from_db;

pub(crate) async fn create_project(
    project_id: &ProjectId,
    project_name: String,
    connection: &mut MySqlConnection,
) -> Result<()> {
    sqlx::query("INSERT INTO project (project_name, project_id) VALUES (?, ?)")
        .bind(project_name)
        .bind(project_id.as_str())
        .execute(&mut *connection)
        .await
        .map_err(|e| match e.as_database_error() {
            Some(db) if db.is_unique_violation() => ErrorModel::conflict(
                "Project with this id already exists",
                "ProjectIdAlreadyExists",
                None,
            ),
            _ => crate::dbutils::error_model(e, "Error creating Project"),
        })?;

    // Seeds the registered system roles with the project, from the same requests as the
    // post-migration backfill. The project is new, so no instance caches its roles.
    let specs = registered_system_roles();
    if !specs.is_empty() {
        let seeded = async {
            crate::role::create_roles(
                project_id,
                system_role_requests(specs)?,
                OnRoleConflict::UpdateMetadata,
                connection,
            )
            .await
        }
        .await;
        seeded.map_err(|e| {
            ErrorModel::internal(
                "Failed to seed registered system roles",
                "SystemRoleSeedFailed",
                Some(Box::new(e)),
            )
        })?;
    }
    Ok(())
}

pub(crate) async fn get_project(
    project_id: &ProjectId,
    connection: &mut MySqlConnection,
) -> Result<Option<GetProjectResponse>> {
    let project = sqlx::query("SELECT project_name, project_id FROM project WHERE project_id = ?")
        .bind(project_id.as_str())
        .fetch_optional(connection)
        .await
        .map_err(|e| {
            ErrorModel::internal(
                "Error fetching project",
                "ProjectFetchError",
                Some(Box::new(e)),
            )
        })?;
    Ok(project.map(|row| GetProjectResponse {
        project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
        name: row.get("project_name"),
    }))
}

pub(crate) async fn list_projects(
    project_ids: Option<HashSet<ProjectId>>,
    connection: &mut MySqlConnection,
) -> Result<Vec<GetProjectResponse>> {
    let ids: Vec<String> = project_ids
        .iter()
        .flatten()
        .map(ToString::to_string)
        .collect();
    let projects = sqlx::query(
        "SELECT project_id, project_name FROM project
         WHERE ? OR project_id IN (SELECT id FROM JSON_TABLE(?, '$[*]' COLUMNS (id VARCHAR(255) PATH '$')) ids)",
    )
    .bind(project_ids.is_none())
    .bind(serde_json::to_string(&ids).map_err(|e| ErrorModel::internal("Error encoding project ids", "ProjectFetchError", Some(Box::new(e))))?)
    .fetch_all(connection)
    .await
    .map_err(|e| crate::dbutils::error_model(e, "Error fetching projects"))?;

    Ok(projects
        .into_iter()
        .map(|row| GetProjectResponse {
            project_id: Arc::new(ProjectId::from_db_unchecked(row.get("project_id"))),
            name: row.get("project_name"),
        })
        .collect())
}

pub(crate) async fn rename_project(
    project_id: &ProjectId,
    new_name: &str,
    connection: &mut MySqlConnection,
) -> Result<()> {
    let found =
        sqlx::query_scalar::<_, i64>("SELECT 1 FROM project WHERE project_id = ? FOR UPDATE")
            .bind(project_id.as_str())
            .fetch_optional(&mut *connection)
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error renaming project"))?;
    if found.is_none() {
        return Err(ErrorModel::not_found("Project not found", "ProjectNotFound", None).into());
    }
    sqlx::query("UPDATE project SET project_name = ? WHERE project_id = ?")
        .bind(new_name)
        .bind(project_id.as_str())
        .execute(connection)
        .await
        .map_err(|e| crate::dbutils::error_model(e, "Error renaming project"))?;
    Ok(())
}

/// Deletes a project and returns the users whose role-provider sync records the delete
/// removed. Locks the project row first, so no sync record can be added for it meanwhile.
pub(crate) async fn delete_project(
    project_id: &ProjectId,
    connection: &mut MySqlConnection,
) -> Result<Vec<UserId>> {
    // Delete schedules before the project row is locked: the materializer holds a schedule row
    // while its task insert waits for the project row.
    sqlx::query("DELETE FROM task_schedule WHERE project_id = ?")
        .bind(project_id.as_str())
        .execute(&mut *connection)
        .await
        .map_err(|e| crate::dbutils::error_model(e, "Error deleting project task schedules"))?;

    let locked =
        sqlx::query_scalar::<_, i64>("SELECT 1 FROM project WHERE project_id = ? FOR UPDATE")
            .bind(project_id.as_str())
            .fetch_optional(&mut *connection)
            .await
            .map_err(|e| crate::dbutils::error_model(e, "Error deleting project"))?;
    if locked.is_none() {
        return Err(ErrorModel::not_found("Project not found", "ProjectNotFound", None).into());
    }

    let synced_users: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT user_id FROM role_assignment_sync WHERE project_id = ?",
    )
    .bind(project_id.as_str())
    .fetch_all(&mut *connection)
    .await
    .map_err(|e| crate::dbutils::error_model(e, "Error deleting project"))?;

    sqlx::query("DELETE FROM project WHERE project_id = ?")
        .bind(project_id.as_str())
        .execute(connection)
        .await
        .map_err(|e| match e.as_database_error() {
            Some(db) if db.is_foreign_key_violation() => {
                ErrorModel::conflict("Project is not empty", "ProjectNotEmpty", Some(Box::new(e)))
            }
            _ => crate::dbutils::error_model(e, "Error deleting project"),
        })?;

    synced_users
        .iter()
        .map(|user_id| user_id_from_db(user_id).map_err(|e| ErrorModel::from(e).into()))
        .collect()
}
