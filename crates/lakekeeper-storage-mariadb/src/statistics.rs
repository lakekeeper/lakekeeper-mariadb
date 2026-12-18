//! Endpoint call statistics, in hourly buckets, and warehouse size statistics.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

use lakekeeper::{
    CONFIG, WarehouseId,
    api::{
        ErrorModel,
        endpoints::ServedEndpoint,
        iceberg::v1::PaginationQuery,
        management::v1::{
            project::{
                EndpointStatistic, EndpointStatisticsResponse, TimeWindowSelector, WarehouseFilter,
            },
            warehouse::{WarehouseStatistics, WarehouseStatisticsResponse},
        },
    },
    service::{
        ArcProjectId, IcebergErrorResponse,
        endpoint_statistics::{EndpointIdentifier, EndpointStatisticsSink},
    },
    utils::time_conversion::iso_8601_duration_to_chrono,
};
use sqlx::{MySql, MySqlPool, QueryBuilder, Row};
use uuid::{Uuid, fmt::Hyphenated};

use crate::{
    dbutils::error_model,
    pagination::{PaginateToken, V1PaginateToken},
};

/// The bucket a call at this moment counts in.
const CURRENT_BUCKET: &str = "get_stats_bucket(UTC_TIMESTAMP(6))";

#[derive(Debug)]
pub struct MariaDbStatisticsSink {
    read_pool: MySqlPool,
    write_pool: MySqlPool,
}

impl MariaDbStatisticsSink {
    #[must_use]
    pub fn new(read_pool: MySqlPool, write_pool: MySqlPool) -> Self {
        Self {
            read_pool,
            write_pool,
        }
    }

    /// Adds the calls of existing projects to their buckets. Calls by warehouse name count for
    /// the warehouse of that name in the project.
    async fn process_stats(
        &self,
        stats: Arc<HashMap<ArcProjectId, HashMap<EndpointIdentifier, i64>>>,
    ) -> lakekeeper::api::Result<()> {
        let projects: Vec<String> = stats.keys().map(ToString::to_string).collect();
        let existing: HashSet<String> = sqlx::query_scalar(
            "SELECT project_id FROM project WHERE project_id IN (SELECT p COLLATE utf8mb4_nopad_bin
                 FROM JSON_TABLE(?, '$[*]' COLUMNS (p VARCHAR(255) PATH '$')) j)",
        )
        .bind(serde_json::to_string(&projects).unwrap_or_default())
        .fetch_all(&self.read_pool)
        .await
        .map_err(|e| error_model(e, "failed to fetch project ids"))?
        .into_iter()
        .collect();
        let warehouse_ids: HashMap<(String, String), Uuid> = sqlx::query(
            "SELECT project_id, warehouse_name, warehouse_id FROM warehouse
             WHERE project_id IN (SELECT p COLLATE utf8mb4_nopad_bin
                 FROM JSON_TABLE(?, '$[*]' COLUMNS (p VARCHAR(255) PATH '$')) j)",
        )
        .bind(serde_json::to_string(&projects).unwrap_or_default())
        .fetch_all(&self.read_pool)
        .await
        .map_err(|e| error_model(e, "failed to fetch warehouse ids"))?
        .iter()
        .map(|row| {
            (
                (
                    row.get::<String, _>("project_id"),
                    row.get::<String, _>("warehouse_name"),
                ),
                row.get::<Hyphenated, _>("warehouse_id").into_uuid(),
            )
        })
        .collect();

        let mut aggregated: HashMap<(String, Option<Uuid>, &'static str, i32), i64> =
            HashMap::new();
        for (project, endpoints) in stats.iter() {
            let project = project.to_string();
            if !existing.contains(&project) {
                tracing::warn!(
                    "Skipping recording stats for project: '{project}' since we couldn't resolve it."
                );
                continue;
            }
            for (
                EndpointIdentifier {
                    uri,
                    status_code,
                    warehouse,
                    warehouse_name,
                },
                count,
            ) in endpoints
            {
                let warehouse = warehouse.as_ref().map(|w| **w).or_else(|| {
                    warehouse_name
                        .as_deref()
                        .and_then(|name| warehouse_ids.get(&(project.clone(), name.to_string())))
                        .copied()
                });
                *aggregated
                    .entry((
                        project.clone(),
                        warehouse,
                        uri.name(),
                        i32::from(status_code.as_u16()),
                    ))
                    .or_insert(0) += count;
            }
        }
        if aggregated.is_empty() {
            return Ok(());
        }
        // In a fixed order, so concurrent writers lock the bucket rows in the same sequence.
        let mut rows: Vec<_> = aggregated.into_iter().collect();
        rows.sort_unstable();
        let mut query = QueryBuilder::<MySql>::new(
            "INSERT INTO endpoint_statistics
                 (project_id, warehouse_id, matched_path, status_code, count, `timestamp`) ",
        );
        query.push_values(
            &rows,
            |mut row, ((project, warehouse, uri, status), count)| {
                row.push_bind(project.clone())
                    .push_bind(*warehouse)
                    .push_bind(*uri)
                    .push_bind(*status)
                    .push_bind(*count)
                    .push(CURRENT_BUCKET);
            },
        );
        query.push(" ON DUPLICATE KEY UPDATE count = count + VALUES(count)");
        query
            .build()
            .execute(&self.write_pool)
            .await
            .map_err(|e| error_model(e, "failed to insert stats"))?;
        Ok(())
    }
}

#[async_trait::async_trait]
impl EndpointStatisticsSink for MariaDbStatisticsSink {
    async fn consume_endpoint_statistics(
        &self,
        stats: HashMap<ArcProjectId, HashMap<EndpointIdentifier, i64>>,
    ) -> lakekeeper::api::Result<()> {
        const RETRIES: u32 = 5;
        let stats = Arc::new(stats);
        tryhard::retry_fn(async || self.process_stats(stats.clone()).await)
            .retries(RETRIES)
            .exponential_backoff(Duration::from_millis(125))
            .on_retry(|retry, next_delay, e: &IcebergErrorResponse| {
                if let Some(next_delay) = next_delay {
                    tracing::warn!(
                        "Failed to write endpoint statistics, retry {retry} of {RETRIES} in {next_delay:?}: {}",
                        e.error
                    );
                }
                std::future::ready(())
            })
            .await
    }

    fn sink_id(&self) -> &'static str {
        "mariadb"
    }
}

fn parse_token(
    token: &str,
) -> Result<(chrono::DateTime<chrono::Utc>, chrono::Duration), ErrorModel> {
    let parsed: PaginateToken<iso8601::Duration> = PaginateToken::try_from(token)?;
    let (created_at, id) = parsed.v1_parts()?;
    Ok((
        *created_at,
        iso_8601_duration_to_chrono(id).inspect_err(|e| {
            tracing::error!("Failed to parse duration from statistics page token: {e}");
        })?,
    ))
}

/// Stored names a newer server wrote, or of endpoints this server does not serve, are left out;
/// each is logged once.
fn warn_unknown_endpoint_name(name: &str) {
    static LOGGED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);
    let first = LOGGED
        .lock()
        .map_or(true, |mut logged| logged.insert(name.to_string()));
    if first {
        tracing::warn!(
            endpoint = name,
            "Endpoint statistics contain an endpoint this server does not serve. It is left out of the listing."
        );
    }
}

/// The project's endpoint statistics in the window, one entry per bucket, newest first.
pub(crate) async fn list_statistics(
    project: ArcProjectId,
    warehouse_filter: WarehouseFilter,
    status_codes: Option<&[u16]>,
    range_specifier: TimeWindowSelector,
    pool: &MySqlPool,
) -> lakekeeper::api::Result<EndpointStatisticsResponse> {
    let (until, interval) = match range_specifier {
        TimeWindowSelector::Window { end, interval } => (end, interval),
        TimeWindowSelector::PageToken { token } => parse_token(token.as_str())?,
    };
    let from = until - interval;

    let mut query = QueryBuilder::<MySql>::new(
        "SELECT es.`timestamp`, es.matched_path, es.status_code, es.count, es.warehouse_id,
             w.warehouse_name, es.created_at, es.updated_at
         FROM endpoint_statistics es
         LEFT JOIN warehouse w ON es.warehouse_id = w.warehouse_id
         WHERE es.project_id = ",
    );
    query.push_bind(project.to_string());
    match warehouse_filter {
        WarehouseFilter::WarehouseId { id } => {
            query.push(" AND es.warehouse_id = ").push_bind(id);
        }
        WarehouseFilter::Unmapped => {
            query.push(" AND es.warehouse_id IS NULL");
        }
        WarehouseFilter::All => {}
    }
    if let Some(status_codes) = status_codes {
        if status_codes.is_empty() {
            query.push(" AND FALSE");
        } else {
            query.push(" AND es.status_code IN (");
            let mut separated = query.separated(", ");
            for code in status_codes {
                separated.push_bind(i32::from(*code));
            }
            query.push(")");
        }
    }
    query
        .push(" AND es.`timestamp` > get_stats_bucket(")
        .push_bind(from.naive_utc())
        .push(") AND es.`timestamp` <= get_stats_bucket(")
        .push_bind(until.naive_utc())
        .push(")")
        .push(" ORDER BY es.`timestamp` DESC");
    let rows = query.build().fetch_all(pool).await.map_err(|e| {
        tracing::error!("Failed to list stats: {e}");
        error_model(e, "failed to list stats")
    })?;

    let mut timestamps: Vec<chrono::DateTime<chrono::Utc>> = Vec::new();
    let mut called_endpoints: Vec<Vec<EndpointStatistic>> = Vec::new();
    for row in &rows {
        let timestamp = row.get::<chrono::NaiveDateTime, _>("timestamp").and_utc();
        if timestamps.last() != Some(&timestamp) {
            timestamps.push(timestamp);
            called_endpoints.push(Vec::new());
        }
        let name: String = row.get("matched_path");
        let Some(endpoint) = ServedEndpoint::from_name(&name) else {
            warn_unknown_endpoint_name(&name);
            continue;
        };
        if let Some(bucket) = called_endpoints.last_mut() {
            bucket.push(EndpointStatistic {
                count: row.get("count"),
                http_route: endpoint.http_route().into_owned(),
                status_code: u16::try_from(
                    row.get::<i32, _>("status_code")
                        .clamp(0, i32::from(u16::MAX)),
                )
                .unwrap_or(u16::MAX),
                warehouse_id: row
                    .get::<Option<Hyphenated>, _>("warehouse_id")
                    .map(Hyphenated::into_uuid),
                warehouse_name: row.get("warehouse_name"),
                created_at: row.get::<chrono::NaiveDateTime, _>("created_at").and_utc(),
                updated_at: row
                    .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
                    .map(|t| t.and_utc()),
            });
        }
    }
    Ok(EndpointStatisticsResponse {
        timestamps,
        called_endpoints,
        previous_page_token: PaginateToken::V1(V1PaginateToken {
            created_at: from,
            id: interval,
        })
        .to_string(),
        next_page_token: PaginateToken::V1(V1PaginateToken {
            created_at: until + interval,
            id: interval,
        })
        .to_string(),
    })
}

/// The warehouse's current statistics and their history, newest first.
pub(crate) async fn get_warehouse_stats(
    pool: &MySqlPool,
    warehouse_id: WarehouseId,
    PaginationQuery {
        page_size,
        page_token,
    }: PaginationQuery,
) -> lakekeeper::api::Result<WarehouseStatisticsResponse> {
    let page_size = CONFIG.page_size_or_pagination_default(page_size);
    let token = page_token
        .as_option()
        .map(PaginateToken::try_from)
        .transpose()?;
    let (token_ts, _): (_, Option<&String>) = token
        .as_ref()
        .map(PaginateToken::v1_parts)
        .transpose()?
        .unzip();
    let token_ts = token_ts.map(|ts| ts.naive_utc());

    let rows = sqlx::query(
        "SELECT number_of_views, number_of_tables, created_at, updated_at, `timestamp` FROM (
             SELECT number_of_views, number_of_tables, created_at, updated_at, `timestamp`
             FROM warehouse_statistics
             WHERE warehouse_id = ? AND (? IS NULL OR `timestamp` < ?)
             UNION ALL
             SELECT number_of_views, number_of_tables, created_at, updated_at, `timestamp`
             FROM warehouse_statistics_history
             WHERE warehouse_id = ? AND (? IS NULL OR `timestamp` < ?)
         ) ww
         ORDER BY `timestamp` DESC
         LIMIT ?",
    )
    .bind(*warehouse_id)
    .bind(token_ts)
    .bind(token_ts)
    .bind(*warehouse_id)
    .bind(token_ts)
    .bind(token_ts)
    .bind(page_size)
    .fetch_all(pool)
    .await
    .map_err(|e| {
        tracing::error!(error=?e, "Error fetching warehouse stats");
        error_model(e, "failed to get stats")
    })?;

    let stats: Vec<WarehouseStatistics> = rows
        .iter()
        .map(|row| {
            let created_at = row.get::<chrono::NaiveDateTime, _>("created_at").and_utc();
            WarehouseStatistics {
                number_of_tables: row.get("number_of_tables"),
                number_of_views: row.get("number_of_views"),
                timestamp: row.get::<chrono::NaiveDateTime, _>("timestamp").and_utc(),
                updated_at: row
                    .get::<Option<chrono::NaiveDateTime>, _>("updated_at")
                    .map_or(created_at, |t| t.and_utc()),
            }
        })
        .collect();
    let next_page_token = stats.last().map(|s| {
        PaginateToken::V1(V1PaginateToken {
            created_at: s.timestamp,
            id: String::new(),
        })
        .to_string()
    });
    Ok(WarehouseStatisticsResponse {
        warehouse_ident: *warehouse_id,
        stats,
        next_page_token,
    })
}
