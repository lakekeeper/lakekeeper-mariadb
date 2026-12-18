//! Catalog rows created directly through the store, for tests that do not go through the API.

use std::{collections::HashMap, str::FromStr as _, sync::Arc, time::SystemTime};

use iceberg::{
    NamespaceIdent, TableIdent,
    spec::{Operation, Snapshot, SnapshotReference, SnapshotRetention, Summary, TableMetadata},
};
use iceberg_ext::catalog::rest::CreateNamespaceRequest;
use lakekeeper::{
    ProjectId, WarehouseId,
    api::management::v1::warehouse::TabularDeleteProfile,
    server::tables::create_table::create_table_request_into_table_metadata,
    service::{
        AllowedFormatVersions, CatalogNamespaceOps as _, CatalogStore as _, CatalogTableOps as _,
        CatalogWarehouseOps as _, NamespaceId, NamespaceWithParent, TableCreation, TableId,
        WriteTransaction,
        storage::{S3Flavor, S3Profile, StorageProfile},
    },
};
use lakekeeper_io::Location;
use uuid::Uuid;

use crate::{Backend, CatalogState, TestBackend, TestPool, create_table_request};

/// Migrates the test database.
pub async fn migrate(pool: &TestPool) {
    <Backend as TestBackend>::prepare_test_db(pool).await;
}

/// The catalog state over the test database.
pub fn test_state(pool: &TestPool) -> CatalogState {
    <Backend as TestBackend>::test_state(pool)
}

/// A warehouse named `test_warehouse` with a soft-delete profile of 5 seconds, in the nil
/// project or `project_id`. Without a profile, it uses an S3 profile no test reaches.
pub async fn initialize_warehouse(
    state: CatalogState,
    storage_profile: Option<StorageProfile>,
    project_id: Option<&ProjectId>,
    secret_id: Option<lakekeeper::SecretId>,
    create_project: bool,
) -> (lakekeeper::service::ArcProjectId, WarehouseId) {
    let project_id = Arc::new(project_id.cloned().unwrap_or(ProjectId::from(Uuid::nil())));
    let mut t = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    if create_project {
        Backend::create_project(
            &project_id,
            format!("Project {project_id}"),
            t.transaction(),
        )
        .await
        .unwrap();
    }
    let storage_profile = storage_profile.unwrap_or(StorageProfile::S3(
        S3Profile::builder()
            .bucket("test_bucket".to_string())
            .region("us-east-1".to_string())
            .flavor(S3Flavor::S3Compat)
            .sts_enabled(false)
            .build(),
    ));
    let warehouse = Backend::create_warehouse(
        &project_id,
        lakekeeper::service::CatalogCreateWarehouseRequest::builder()
            .warehouse_name("test_warehouse".to_string())
            .storage_profile(storage_profile)
            .storage_secret_id(secret_id)
            .delete_profile(TabularDeleteProfile::Soft {
                expiration_seconds: chrono::Duration::seconds(5),
            })
            .build(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    // Table writes need the post-migration steady state, which `#[sqlx::test]` does not reach.
    #[cfg(not(lakekeeper_test_mariadb))]
    lakekeeper_storage_postgres::warehouse::test::advance_to_steady_state(&state.write_pool())
        .await;
    (project_id, warehouse.warehouse_id)
}

pub async fn initialize_namespace(
    state: CatalogState,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
    properties: Option<HashMap<String, String>>,
) -> NamespaceWithParent {
    let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
    let response = Backend::create_namespace(
        warehouse_id,
        NamespaceId::new_random(),
        CreateNamespaceRequest {
            namespace: namespace.clone(),
            properties,
        },
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    response
}

#[derive(Debug)]
pub struct InitializedTable {
    pub namespace_id: NamespaceId,
    pub namespace: NamespaceIdent,
    pub table_id: TableId,
    pub table_ident: TableIdent,
}

/// A table with one snapshot, tagged `my_ref`, in `namespace` or a new namespace.
pub async fn initialize_table(
    warehouse_id: WarehouseId,
    state: CatalogState,
    staged: bool,
    namespace: Option<NamespaceIdent>,
    table_id: Option<TableId>,
    table_name: Option<String>,
) -> InitializedTable {
    let (namespace_id, namespace) = match namespace {
        Some(namespace) => {
            let found = Backend::get_namespace(warehouse_id, namespace.clone(), state.clone())
                .await
                .unwrap()
                .unwrap();
            (found.namespace_id(), namespace)
        }
        None => {
            let namespace =
                NamespaceIdent::from_vec(vec![format!("my_namespace_{}", Uuid::now_v7())]).unwrap();
            let created = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
            (created.namespace_id(), namespace)
        }
    };
    let location = format!("s3://my_bucket/my_table/{}", Uuid::now_v7());
    let mut request = create_table_request(table_name, Some(staged));
    request.location = Some(location.clone());
    let metadata_location = (!staged).then(|| {
        Location::from_str(&format!(
            "{location}/metadata/metadata-{}.json",
            Uuid::now_v7()
        ))
        .unwrap()
    });
    let table_ident = TableIdent {
        namespace: namespace.clone(),
        name: request.name.clone(),
    };
    let table_id = table_id.unwrap_or_else(|| Uuid::now_v7().into());
    let table_metadata = create_table_request_into_table_metadata(
        table_id,
        request,
        &AllowedFormatVersions::default(),
        None,
    )
    .unwrap();
    let table_metadata = with_tagged_snapshot(table_metadata);
    let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
    Backend::create_table(
        TableCreation {
            warehouse_id,
            namespace_id,
            table_ident: &table_ident,
            table_metadata: &table_metadata,
            metadata_location: metadata_location.as_ref(),
        },
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    InitializedTable {
        namespace_id,
        namespace,
        table_id,
        table_ident,
    }
}

fn with_tagged_snapshot(table_metadata: TableMetadata) -> TableMetadata {
    let schema = table_metadata.current_schema_id();
    let timestamp_ms = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_millis()
        .try_into()
        .unwrap();
    table_metadata
        .into_builder(None)
        .add_snapshot(
            Snapshot::builder()
                .with_manifest_list("a.txt")
                .with_parent_snapshot_id(None)
                .with_schema_id(schema)
                .with_sequence_number(1)
                .with_snapshot_id(1)
                .with_summary(Summary {
                    operation: Operation::Append,
                    additional_properties: HashMap::default(),
                })
                .with_timestamp_ms(timestamp_ms)
                .build(),
        )
        .unwrap()
        .set_ref(
            "my_ref",
            SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            },
        )
        .unwrap()
        .build()
        .unwrap()
        .metadata
}

/// Makes the statistics buckets one second long, so tests see them roll over.
pub async fn use_second_stats_buckets(pool: &TestPool) {
    #[cfg(not(lakekeeper_test_mariadb))]
    let statement = "CREATE OR REPLACE FUNCTION get_stats_interval_unit() RETURNS text AS
        $$
        BEGIN
            RETURN 'second';
        END;
        $$ LANGUAGE plpgsql;";
    #[cfg(lakekeeper_test_mariadb)]
    let statement = "CREATE OR REPLACE FUNCTION get_stats_interval_unit() RETURNS VARCHAR(16) \
        DETERMINISTIC RETURN 'second'";
    sqlx::query(statement).execute(pool).await.unwrap();
}

#[cfg(not(lakekeeper_test_mariadb))]
pub use lakekeeper_storage_postgres::test_utils::{
    change, change_log_head, changes_since, committed_changes,
};

/// The id of the last cache change-log row, 0 if there is none.
#[cfg(lakekeeper_test_mariadb)]
pub async fn change_log_head(pool: &TestPool) -> i64 {
    sqlx::query_scalar("SELECT COALESCE(MAX(id), 0) FROM cache_change_log")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// The change-log rows added after row `head`, as `(domain, sorted keys)`.
#[cfg(lakekeeper_test_mariadb)]
pub async fn changes_since(pool: &TestPool, head: i64) -> Vec<(String, Vec<String>)> {
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT domain, CAST(`keys` AS CHAR) FROM cache_change_log WHERE id > ? ORDER BY id",
    )
    .bind(head)
    .fetch_all(pool)
    .await
    .unwrap();
    rows.into_iter()
        .map(|(domain, keys)| {
            let mut keys: Vec<String> = serde_json::from_str(&keys).unwrap();
            keys.sort();
            (domain, keys)
        })
        .collect()
}

/// The change-log rows `transaction` adds when it commits, as `(domain, sorted keys)`.
#[cfg(lakekeeper_test_mariadb)]
pub async fn committed_changes(
    transaction: WriteTransaction<Backend>,
    pool: &TestPool,
) -> Vec<(String, Vec<String>)> {
    let head = change_log_head(pool).await;
    transaction.commit().await.unwrap();
    changes_since(pool, head).await
}

/// A change-log row as [`committed_changes`] returns it.
#[cfg(lakekeeper_test_mariadb)]
pub fn change(domain: &str, keys: &[&str]) -> (String, Vec<String>) {
    let mut keys: Vec<String> = keys.iter().map(ToString::to_string).collect();
    keys.sort();
    (domain.to_string(), keys)
}

/// The first bind parameters in the SQL of the backend under test, for statements a test runs
/// directly.
#[cfg(not(lakekeeper_test_mariadb))]
pub const BIND: [&str; 4] = ["$1", "$2", "$3", "$4"];
#[cfg(lakekeeper_test_mariadb)]
pub const BIND: [&str; 4] = ["?", "?", "?", "?"];

/// `task_data->>'tabular_location'` in the SQL of the backend under test.
#[cfg(not(lakekeeper_test_mariadb))]
pub const TASK_LOCATION: &str = "task_data->>'tabular_location'";
#[cfg(lakekeeper_test_mariadb)]
pub const TASK_LOCATION: &str = "JSON_UNQUOTE(JSON_EXTRACT(task_data, '$.tabular_location'))";

/// The id of the tabular named `name`, in any namespace and state.
pub async fn tabular_id_by_name(pool: &TestPool, name: &str) -> Uuid {
    #[cfg(not(lakekeeper_test_mariadb))]
    let column = "tabular_id::text";
    #[cfg(lakekeeper_test_mariadb)]
    let column = "CAST(tabular_id AS CHAR)";
    let id: String = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT {column} FROM tabular WHERE name = {}",
        BIND[0]
    )))
    .bind(name)
    .fetch_one(pool)
    .await
    .unwrap();
    Uuid::parse_str(&id).unwrap()
}

/// A table with the given current schema in a new namespace, created through the store's write
/// path. Returns its id and the persisted current schema: creating may reassign field ids, so
/// assertions use the returned schema, not the input.
pub async fn create_table_with_schema(
    state: CatalogState,
    warehouse_id: WarehouseId,
    schema: iceberg::spec::Schema,
) -> (TableId, iceberg::spec::Schema) {
    use iceberg::spec::{FormatVersion, UnboundPartitionSpec};
    use iceberg_ext::catalog::rest::CreateTableRequest;

    let namespace =
        NamespaceIdent::from_vec(vec![format!("my_namespace_{}", Uuid::now_v7())]).unwrap();
    let created = initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let table_id: TableId = Uuid::now_v7().into();
    let name = format!("my_table_{}", Uuid::now_v7());
    let location = format!("s3://my_bucket/{}", Uuid::now_v7());
    let metadata_location: Location =
        format!("{location}/metadata/metadata-{}.json", Uuid::now_v7())
            .parse()
            .unwrap();
    let request = CreateTableRequest {
        name: name.clone(),
        location: Some(location),
        schema,
        partition_spec: Some(UnboundPartitionSpec::builder().build()),
        write_order: None,
        stage_create: Some(false),
        properties: None,
    };
    let table_metadata = create_table_request_into_table_metadata(
        table_id,
        request,
        &AllowedFormatVersions::default(),
        // v3: test schemas may carry non-null column defaults, invalid before v3.
        Some(FormatVersion::V3),
    )
    .unwrap();
    let table_ident = TableIdent { namespace, name };
    let mut t = WriteTransaction::<Backend>::begin(state).await.unwrap();
    Backend::create_table(
        TableCreation {
            warehouse_id,
            namespace_id: created.namespace_id(),
            table_ident: &table_ident,
            table_metadata: &table_metadata,
            metadata_location: Some(&metadata_location),
        },
        t.transaction(),
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    (table_id, table_metadata.current_schema().as_ref().clone())
}

/// A view with two versions at `location`.
pub fn view_request(view_id: Option<Uuid>, location: &Location) -> iceberg::spec::ViewMetadata {
    serde_json::from_value(serde_json::json!({
      "format-version": 1,
      "view-uuid": view_id.unwrap_or_else(Uuid::now_v7).to_string(),
      "location": location.as_str(),
      "current-version-id": 2,
      "versions": [
    {
      "version-id": 1,
      "schema-id": 0,
      "timestamp-ms": 1_719_559_079_091_usize,
      "summary": {
        "engine-name": "spark",
        "iceberg-version": "Apache Iceberg 1.5.2 (commit cbb853073e681b4075d7c8707610dceecbee3a82)",
        "engine-version": "3.5.1",
        "app-id": "local-1719559068458"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "select id, strings from spark_demo.my_table",
          "dialect": "spark"
        }
      ],
      "default-namespace": []
    },
    {
      "version-id": 2,
      "schema-id": 1,
      "timestamp-ms": 1_719_559_081_510_usize,
      "summary": {
        "app-id": "local-1719559068458",
        "engine-version": "3.5.1",
        "iceberg-version": "Apache Iceberg 1.5.2 (commit cbb853073e681b4075d7c8707610dceecbee3a82)",
        "engine-name": "spark"
      },
      "representations": [
        {
          "type": "sql",
          "sql": "select id from spark_demo.my_table",
          "dialect": "spark"
        }
      ],
      "default-namespace": []
    }
      ],
      "version-log": [
    {
      "version-id": 1,
      "timestamp-ms": 1_719_559_079_095_usize
    }
      ],
      "schemas": [
    {
      "schema-id": 1,
      "type": "struct",
      "fields": [
        {
          "id": 0,
          "name": "id",
          "required": false,
          "type": "long",
          "doc": "id of thing"
        }
      ]
    },
    {
      "schema-id": 0,
      "type": "struct",
      "fields": [
        {
          "id": 0,
          "name": "id",
          "required": false,
          "type": "long"
        },
        {
          "id": 1,
          "name": "strings",
          "required": false,
          "type": "string"
        }
      ]
    }
      ],
      "properties": {
    "create_engine_version": "Spark 3.5.1",
    "spark.query-column-names": "id",
    "engine_version": "Spark 3.5.1"
      }
    }
     ))
    .unwrap()
}

/// # Errors
/// If the store fails.
pub async fn delete_warehouse<'a>(
    warehouse_id: lakekeeper::WarehouseId,
    query: lakekeeper::api::management::v1::DeleteWarehouseQuery,
    transaction: <<Backend as lakekeeper::service::CatalogStore>::Transaction as lakekeeper::service::Transaction<
        <Backend as lakekeeper::service::CatalogStore>::State,
    >>::Transaction<'a>,
) -> Result<lakekeeper::service::DeletedWarehouse, lakekeeper::service::CatalogDeleteWarehouseError>
{
    <Backend as lakekeeper::service::CatalogStore>::delete_warehouse_impl(
        warehouse_id,
        query,
        transaction,
    )
    .await
}

/// Records statistics history of the warehouse that is `hours` hours old, with `hours` tables and
/// views.
///
/// # Panics
/// If the insert fails.
pub async fn insert_statistics_history(
    transaction: &mut lakekeeper::service::WriteTransaction<Backend>,
    warehouse_id: WarehouseId,
    hours: i64,
) {
    let timestamp = chrono::Utc::now() - chrono::Duration::hours(hours);
    #[cfg(not(lakekeeper_test_mariadb))]
    let query = sqlx::query(
        "INSERT INTO warehouse_statistics_history \
         (number_of_views, number_of_tables, warehouse_id, timestamp) VALUES ($1, $1, $2, $3)",
    )
    .bind(hours)
    .bind(*warehouse_id)
    .bind(timestamp);
    #[cfg(lakekeeper_test_mariadb)]
    let query = sqlx::query(
        "INSERT INTO warehouse_statistics_history \
         (number_of_views, number_of_tables, warehouse_id, timestamp) VALUES (?, ?, ?, ?)",
    )
    .bind(hours)
    .bind(hours)
    .bind(*warehouse_id)
    .bind(timestamp.naive_utc());
    query
        .execute(&mut **transaction.transaction())
        .await
        .unwrap();
}

/// The namespace path stored with the tabular.
///
/// # Panics
/// If the tabular does not exist.
pub async fn stored_namespace_path(pool: &TestPool, tabular_id: Uuid) -> Vec<String> {
    #[cfg(not(lakekeeper_test_mariadb))]
    return sqlx::query_scalar("SELECT tabular_namespace_name FROM tabular WHERE tabular_id = $1")
        .bind(tabular_id)
        .fetch_one(pool)
        .await
        .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    {
        let path: String = sqlx::query_scalar(
            "SELECT CAST(tabular_namespace_name AS CHAR) FROM tabular WHERE tabular_id = ?",
        )
        .bind(tabular_id)
        .fetch_one(pool)
        .await
        .unwrap();
        serde_json::from_str(&path).unwrap()
    }
}

/// Queues a task of `queue_name` for the table, in a queue the soft-deletion listing does not
/// read.
///
/// # Panics
/// If the insert fails.
pub async fn insert_unrelated_task(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    table_id: Uuid,
    table_name: &str,
    queue_name: &str,
) {
    #[cfg(not(lakekeeper_test_mariadb))]
    sqlx::query(
        r"
        INSERT INTO task (task_id, warehouse_id, queue_name, status, scheduled_for,
                          task_data, entity_id, entity_type, entity_name, project_id)
        SELECT gen_random_uuid(), w.warehouse_id, $1, 'scheduled', now(), '{}'::jsonb,
               $2, 'table', ARRAY[$4], w.project_id
        FROM warehouse w WHERE w.warehouse_id = $3
        ",
    )
    .bind(queue_name)
    .bind(table_id)
    .bind(*warehouse_id)
    .bind(table_name)
    .execute(pool)
    .await
    .unwrap();
    #[cfg(lakekeeper_test_mariadb)]
    sqlx::query(
        r"
        INSERT INTO task (task_id, warehouse_id, queue_name, status, scheduled_for,
                          task_data, entity_id, entity_type, entity_name, project_id)
        SELECT UUID_V7(), w.warehouse_id, ?, 'scheduled', UTC_TIMESTAMP(6), '{}',
               ?, 'table', JSON_ARRAY(?), w.project_id
        FROM warehouse w WHERE w.warehouse_id = ?
        ",
    )
    .bind(queue_name)
    .bind(table_id)
    .bind(table_name)
    .bind(*warehouse_id)
    .execute(pool)
    .await
    .unwrap();
}
