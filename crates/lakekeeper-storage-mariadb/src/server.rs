use iceberg_ext::catalog::rest::ErrorModel;
use lakekeeper::service::{Result, ServerId, ServerInfo};
use sqlx::{MySqlConnection, MySqlPool, Row};
use uuid::fmt::Hyphenated;

pub(crate) async fn get_or_set_server_id(conn: &mut MySqlConnection) -> anyhow::Result<ServerId> {
    sqlx::query(
        "INSERT INTO server (single_row, server_id, open_for_bootstrap, terms_accepted)
         VALUES (TRUE, ?, TRUE, FALSE)
         ON DUPLICATE KEY UPDATE single_row = single_row",
    )
    .bind(*ServerId::new_random())
    .execute(&mut *conn)
    .await?;
    let server_id: Hyphenated = sqlx::query_scalar("SELECT server_id FROM server")
        .fetch_one(&mut *conn)
        .await?;
    Ok(ServerId::from(server_id.into_uuid()))
}

pub(crate) async fn get_validation_data(
    pool: &MySqlPool,
) -> std::result::Result<ServerInfo, ErrorModel> {
    let server = sqlx::query("SELECT server_id, open_for_bootstrap, terms_accepted FROM server")
        .fetch_optional(pool)
        .await
        .map_err(|e| crate::dbutils::error_model(e, "Error fetching bootstrap data"))?;
    let Some(server) = server else {
        return Err(ErrorModel::failed_dependency(
            "No server_id found in database. Please run migration first.",
            "ServerIdMissing",
            None,
        ));
    };
    Ok(ServerInfo {
        server_id: server.get::<Hyphenated, _>("server_id").into_uuid().into(),
        open_for_bootstrap: server.get("open_for_bootstrap"),
        terms_accepted: server.get("terms_accepted"),
    })
}

pub(crate) async fn reopen_for_bootstrap(pool: &MySqlPool) -> Result<ServerId> {
    let server_id: Option<Hyphenated> = sqlx::query_scalar(
        "UPDATE server SET open_for_bootstrap = TRUE WHERE open_for_bootstrap = FALSE RETURNING server_id",
    )
    .fetch_all(pool)
    .await
    .map(crate::dbutils::first_row)
    .map_err(|e| crate::dbutils::error_model(e, "Error while re-opening catalog for bootstrap."))?;

    server_id.map(|id| ServerId::from(id.into_uuid())).ok_or_else(|| {
        ErrorModel::bad_request(
            "Catalog is already open for bootstrap, or no server row exists (did you run `lakekeeper migrate`?).",
            "CatalogAlreadyOpenForBootstrap",
            None,
        )
        .into()
    })
}

pub(crate) async fn bootstrap(
    terms_accepted: bool,
    connection: &mut MySqlConnection,
) -> Result<bool> {
    let updated: Option<Hyphenated> = sqlx::query_scalar(
        "UPDATE server SET open_for_bootstrap = FALSE, terms_accepted = ?
         WHERE open_for_bootstrap = TRUE RETURNING server_id",
    )
    .bind(terms_accepted)
    .fetch_all(connection)
    .await
    .map(crate::dbutils::first_row)
    .map_err(|e| {
        crate::dbutils::error_model(
            e,
            "Error while bootstrapping Server. No server found. Please run migration first.",
        )
    })?;
    Ok(updated.is_some())
}
