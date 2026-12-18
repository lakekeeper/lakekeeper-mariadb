//! The stored type kinds cover every kind the code can write, and the endpoint statistics
//! listing leaves out names this server does not serve, on every backend.

use lakekeeper::{
    DEFAULT_PROJECT_ID,
    api::{
        RequestMetadata,
        endpoints::{CatalogV1Endpoint, Endpoint},
        management::v1::{
            ApiServer,
            project::{
                GetEndpointStatisticsRequest, Service as _, TimeWindowSelector, WarehouseFilter,
            },
        },
    },
    service::authz::AllowAllAuthorizer,
};
use lakekeeper_integration_tests::{SetupTestCatalog, TestPool, memory_io_profile, migrate};
use lakekeeper_storage_mariadb::IcebergTypeKind;
use strum::VariantArray as _;

/// The stored enum of type kinds holds every kind the code writes. It is a superset: it already
/// holds the version 3 kinds that iceberg-rust does not have yet, so adding them needs no
/// migration.
#[sqlx::test]
async fn the_stored_type_kinds_cover_every_kind_the_code_writes(pool: TestPool) {
    migrate(&pool).await;
    #[cfg(not(lakekeeper_test_mariadb))]
    let labels: Vec<String> = sqlx::query_scalar(
        "SELECT enumlabel FROM pg_enum e JOIN pg_type t ON e.enumtypid = t.oid \
         WHERE t.typname = 'iceberg_type_kind'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    let labels: Vec<String> = {
        let column_type: String = sqlx::query_scalar(
            "SELECT COLUMN_TYPE FROM information_schema.COLUMNS
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'schema_field'
             AND COLUMN_NAME = 'type_kind'",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        // `enum('boolean','int',...)`
        column_type
            .trim_start_matches("enum(")
            .trim_end_matches(')')
            .split(',')
            .map(|label| label.trim_matches('\'').to_string())
            .collect()
    };

    for &kind in IcebergTypeKind::VARIANTS {
        assert!(
            labels.iter().any(|label| label == kind.as_str()),
            "the type kind enum is missing '{}'",
            kind.as_str()
        );
    }
    for version_3 in ["geometry", "geography", "unknown"] {
        assert!(
            labels.iter().any(|label| label == version_3),
            "the version 3 kind '{version_3}' is missing from the type kind enum"
        );
    }
}

/// A stored name of an endpoint this server does not serve is left out of the listing, and the
/// rest is listed.
#[sqlx::test]
async fn the_statistics_listing_skips_unknown_endpoint_names(pool: TestPool) {
    let (ctx, _warehouse) = SetupTestCatalog::builder()
        .pool(pool.clone())
        .storage_profile(memory_io_profile())
        .authorizer(AllowAllAuthorizer::default())
        .number_of_warehouses(1)
        .build()
        .setup()
        .await;
    let project = DEFAULT_PROJECT_ID.clone().unwrap();

    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        "INSERT INTO endpoint_statistics (project_id, matched_path, status_code, count)
         VALUES ($1, 'catalog-v1-create-table', 200, 4), ($1, 'ext-removed-endpoint', 200, 1)",
    )
    .bind(project.as_str())
    .execute(&pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        "INSERT INTO endpoint_statistics (project_id, matched_path, status_code, count, `timestamp`)
         VALUES (?, 'catalog-v1-create-table', 200, 4, get_stats_bucket(UTC_TIMESTAMP(6))),
                (?, 'ext-removed-endpoint', 200, 1, get_stats_bucket(UTC_TIMESTAMP(6)))",
    )
    .bind(project.as_str())
    .bind(project.as_str())
    .execute(&pool)
    .await
    .unwrap();

    let response = ApiServer::get_endpoint_statistics(
        ctx,
        GetEndpointStatisticsRequest {
            warehouse: WarehouseFilter::All,
            status_codes: None,
            range_specifier: Some(TimeWindowSelector::Window {
                end: chrono::Utc::now() + chrono::Duration::hours(2),
                interval: chrono::Duration::days(1),
            }),
        },
        RequestMetadata::new_unauthenticated(),
    )
    .await
    .unwrap();

    let stats = response
        .called_endpoints
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    assert_eq!(stats.len(), 1);
    assert_eq!(
        stats[0].http_route,
        Endpoint::from(CatalogV1Endpoint::CreateTable).as_http_route()
    );
    assert_eq!(stats[0].count, 4);
}
