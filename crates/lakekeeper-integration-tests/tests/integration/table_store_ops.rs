//! Table store behavior, on every backend.

use std::{collections::HashMap, default::Default, time::SystemTime};

use iceberg::{
    NamespaceIdent, TableIdent,
    spec::{
        NestedField, Operation, PrimitiveType, Schema, Snapshot, SnapshotReference,
        SnapshotRetention, Summary, UnboundPartitionSpec,
    },
};
use iceberg_ext::catalog::rest::CreateTableRequest;
use lakekeeper::{
    WarehouseId,
    api::{
        iceberg::{
            types::PageToken,
            v1::{PaginationQuery, tables::LoadTableFilters},
        },
        management::v1::{DeleteKind, warehouse::WarehouseStatus},
    },
    server::tables::create_table::create_table_request_into_table_metadata,
    service::{
        AllowedFormatVersions, CatalogNamespaceOps as _, CreateTableError, NamedEntity,
        NamespaceId, RenameTabularError, TableCreation, TableId, TabularIdentBorrowed,
        TabularListFlags, ViewOrTableInfo, WriteTransaction,
        tasks::{
            ScheduleTaskMetadata, TaskEntity, WarehouseTaskEntityId,
            tabular_expiration_queue::{TabularExpirationPayload, TabularExpirationTask},
        },
    },
};
use lakekeeper_integration_tests::{
    Backend, CatalogState, TestPool, create_table_in, drop_tabular, get_tabular_infos_by_idents,
    get_tabular_infos_by_ids, get_tabular_infos_by_s3_location, initialize_namespace,
    initialize_warehouse, list_tabulars, load_tables, mark_tabular_as_deleted, migrate,
    rename_tabular, set_warehouse_status, stored_namespace_path, test_state,
};
use lakekeeper_io::Location;
use uuid::Uuid;

// Desired behavior:
// - Stage-Create => Load fails with 404
// - No Stage-Create => Next create fails with 409, load succeeds
// - Stage-Create => Next stage-create works & overwrites
// - Stage-Create => Next regular create works & overwrites

fn create_request(
    stage_create: Option<bool>,
    table_name: Option<String>,
) -> (CreateTableRequest, Option<Location>) {
    let location = format!("s3://my_bucket/my_table/{}", Uuid::now_v7());

    let metadata_location = if let Some(stage_create) = stage_create {
        if stage_create {
            None
        } else {
            Some(
                format!("{location}/metadata/metadata-{}.json", Uuid::now_v7())
                    .parse()
                    .unwrap(),
            )
        }
    } else {
        Some(
            format!("{location}/metadata/metadata-{}.json", Uuid::now_v7())
                .parse()
                .unwrap(),
        )
    };

    (
        CreateTableRequest {
            name: table_name.unwrap_or("my_table".to_string()),
            location: Some(location),
            schema: Schema::builder()
                .with_fields(vec![
                    NestedField::required(
                        1,
                        "id",
                        iceberg::spec::Type::Primitive(PrimitiveType::Int),
                    )
                    .into(),
                    NestedField::required(
                        2,
                        "name",
                        iceberg::spec::Type::Primitive(PrimitiveType::String),
                    )
                    .into(),
                ])
                .build()
                .unwrap(),
            partition_spec: Some(UnboundPartitionSpec::builder().build()),
            write_order: None,
            stage_create,
            properties: None,
        },
        metadata_location,
    )
}

pub(crate) async fn get_namespace_id(
    state: CatalogState,
    warehouse_id: WarehouseId,
    namespace: &NamespaceIdent,
) -> NamespaceId {
    Backend::get_namespace(warehouse_id, namespace, state)
        .await
        .unwrap()
        .unwrap()
        .namespace_id()
}

pub struct InitializedTable {
    pub namespace_id: NamespaceId,
    pub namespace: NamespaceIdent,
    pub table_id: TableId,
    pub table_ident: TableIdent,
}

/// Creates a table in the given warehouse.
///
/// Parameters:
///
/// * `namespace`: If provided creates the table in that namespace, otherwise creates new one.
/// * `table_id`: If provided uses this as the table's id, otherwise creates a random id.
pub async fn initialize_table(
    warehouse_id: WarehouseId,
    state: CatalogState,
    staged: bool,
    namespace: Option<NamespaceIdent>,
    table_id: Option<TableId>,
    table_name: Option<String>,
) -> InitializedTable {
    // my_namespace_<uuid>
    let namespace = if let Some(namespace) = namespace {
        namespace
    } else {
        let namespace =
            NamespaceIdent::from_vec(vec![format!("my_namespace_{}", Uuid::now_v7())]).unwrap();
        initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
        namespace
    };
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    let (request, metadata_location) = create_request(Some(staged), table_name);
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
    let schema = table_metadata.current_schema_id();
    let table_metadata = table_metadata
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
                .with_timestamp_ms(
                    SystemTime::now()
                        .duration_since(SystemTime::UNIX_EPOCH)
                        .unwrap()
                        .as_millis()
                        .try_into()
                        .unwrap(),
                )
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
        .metadata;
    let create = TableCreation {
        warehouse_id,
        namespace_id,
        table_ident: &table_ident,
        table_metadata: &table_metadata,
        metadata_location: metadata_location.as_ref(),
    };
    let mut transaction = WriteTransaction::<Backend>::begin(state.clone())
        .await
        .unwrap();
    let _create_result = create_table_in(create, &mut transaction).await.unwrap();

    transaction.commit().await.unwrap();

    InitializedTable {
        namespace_id,
        namespace,
        table_id,
        table_ident,
    }
}

#[sqlx::test]
async fn test_final_create(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    let (request, metadata_location) = create_request(None, None);
    let table_ident = TableIdent {
        namespace: namespace.clone(),
        name: request.name.clone(),
    };
    assert!(metadata_location.is_some());

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let table_id = uuid::Uuid::now_v7().into();

    let table_metadata = create_table_request_into_table_metadata(
        table_id,
        request,
        &AllowedFormatVersions::default(),
        None,
    )
    .unwrap();

    let request = TableCreation {
        warehouse_id,
        namespace_id,
        table_ident: &table_ident,
        table_metadata: &table_metadata,
        metadata_location: metadata_location.as_ref(),
    };

    let original_table_metadata = request.table_metadata;
    let (tabular_info, staged) = create_table_in(request.clone(), &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(staged, None);
    assert_eq!(tabular_info.tabular_id, table_id);
    assert_eq!(tabular_info.metadata_location, metadata_location);

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    // Second create should fail
    let mut request = request;
    // exchange location else we fail on unique constraint there
    let location = format!("s3://my_bucket/my_table/other/{}", Uuid::now_v7())
        .as_str()
        .parse::<Location>()
        .unwrap();
    let build = (*request.table_metadata)
        .clone()
        .into_builder(None)
        .set_location(location.to_string())
        .assign_uuid(Uuid::now_v7())
        .build()
        .unwrap()
        .metadata;
    request.table_metadata = &build;
    let create_err = create_table_in(request, &mut transaction)
        .await
        .unwrap_err();

    assert!(matches!(
        create_err,
        CreateTableError::TabularAlreadyExists(_)
    ));

    // Load should succeed
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let load_result = load_tables(
        warehouse_id,
        vec![table_id],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    let load_result = load_result
        .into_iter()
        .map(|r| (r.table_id, r))
        .collect::<HashMap<_, _>>();
    assert_eq!(load_result.len(), 1);
    assert_eq!(
        &load_result.get(&table_id).unwrap().table_metadata,
        original_table_metadata
    );
}

#[sqlx::test]
async fn test_stage_create(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let namespace_id = get_namespace_id(state.clone(), warehouse_id, &namespace).await;

    let (request, metadata_location) = create_request(Some(true), None);
    let table_ident = TableIdent {
        namespace: namespace.clone(),
        name: request.name.clone(),
    };
    assert_eq!(metadata_location, None);

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let staged_table_id = uuid::Uuid::now_v7().into();
    let table_metadata = create_table_request_into_table_metadata(
        staged_table_id,
        request,
        &AllowedFormatVersions::default(),
        None,
    )
    .unwrap();

    let request = TableCreation {
        warehouse_id,
        namespace_id,
        table_ident: &table_ident,
        table_metadata: &table_metadata,
        metadata_location: metadata_location.as_ref(),
    };

    let _create_result = create_table_in(request.clone(), &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    // Its staged - should not have metadata_location
    let load = load_tables(
        warehouse_id,
        [staged_table_id],
        false,
        &LoadTableFilters::default(),
        &mut WriteTransaction::<Backend>::begin(test_state(&pool))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(load.len(), 1);
    let load = &load[0];
    assert!(load.metadata_location.is_none());

    // Second create should succeed, even with different id
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let mut request = request;
    let updated_metadata = (*request.table_metadata)
        .clone()
        .into_builder(None)
        .assign_uuid(Uuid::now_v7())
        .build()
        .unwrap()
        .metadata;
    request.table_metadata = &updated_metadata;

    let _create_result = create_table_in(request, &mut transaction).await.unwrap();
    transaction.commit().await.unwrap();

    // We can overwrite the table with a regular create
    let (request, metadata_location) = create_request(Some(false), None);

    let table_metadata = create_table_request_into_table_metadata(
        staged_table_id,
        request,
        &AllowedFormatVersions::default(),
        None,
    )
    .unwrap();

    let request = TableCreation {
        warehouse_id,
        namespace_id,
        table_ident: &table_ident,
        table_metadata: &table_metadata,
        metadata_location: metadata_location.as_ref(),
    };
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let (_create_result, previous_staged_table) =
        create_table_in(request, &mut transaction).await.unwrap();
    transaction.commit().await.unwrap();
    // New table get's new id
    assert!(previous_staged_table.unwrap().0 != staged_table_id);
    let load_result = load_tables(
        warehouse_id,
        [staged_table_id],
        false,
        &LoadTableFilters::default(),
        &mut WriteTransaction::<Backend>::begin(test_state(&pool))
            .await
            .unwrap(),
    )
    .await
    .unwrap();
    assert_eq!(load_result.len(), 1);
    let load_result = &load_result[0];
    let s1 = format!("{:#?}", load_result.table_metadata);
    let s2 = format!("{table_metadata:#?}");
    let diff = similar::TextDiff::from_lines(&s1, &s2);
    let diff = diff
        .unified_diff()
        .context_radius(15)
        .missing_newline_hint(false)
        .to_string();
    assert_eq!(load_result.table_metadata, table_metadata, "{diff}");
    assert_eq!(load_result.metadata_location, metadata_location);
}

#[sqlx::test]
async fn test_to_id(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let table_ident = TableIdent {
        namespace: namespace.clone(),
        name: "my_table".to_string(),
    };

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert!(infos.is_empty());
    drop(table_ident);

    let table = initialize_table(warehouse_id, state.clone(), true, None, None, None).await;

    // Table is staged - no result if include_staged is false
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table.table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert!(infos.is_empty());

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table.table_ident)],
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 1);
    let info = &infos[0];
    assert_eq!(info.tabular_id(), table.table_id.into());
}

#[sqlx::test]
async fn test_to_ids(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;

    let table_ident = TableIdent {
        namespace: namespace.clone(),
        name: "my_table".to_string(),
    };

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 0);

    let table_1 = initialize_table(warehouse_id, state.clone(), true, None, None, None).await;

    // Table is staged - no result if include_staged is false
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table_1.table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 0);

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table_1.table_ident)],
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].tabular_id(), table_1.table_id.into());

    // Second Table
    let table_2 = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[
            TabularIdentBorrowed::Table(&table_1.table_ident),
            TabularIdentBorrowed::Table(&table_2.table_ident),
        ],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    // Only table_2 should be returned (table_1 is staged)
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].tabular_id(), table_2.table_id.into());

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[
            TabularIdentBorrowed::Table(&table_1.table_ident),
            TabularIdentBorrowed::Table(&table_2.table_ident),
        ],
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    // Both tables should be returned
    assert_eq!(infos.len(), 2);
    let ids: std::collections::HashSet<_> = infos.iter().map(ViewOrTableInfo::tabular_id).collect();
    assert!(ids.contains(&table_1.table_id.into()));
    assert!(ids.contains(&table_2.table_id.into()));
}

#[sqlx::test]
async fn test_to_ids_case_insensitivity(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace_parent = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    let namespace_lower =
        NamespaceIdent::from_vec(vec!["my_namespace".to_string(), "child".to_string()]).unwrap();
    let namespace_upper =
        NamespaceIdent::from_vec(vec!["MY_NAMESPACE".to_string(), "CHILD".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace_parent, None).await;
    initialize_namespace(state.clone(), warehouse_id, &namespace_lower, None).await;

    let table_ident_lower = TableIdent {
        namespace: namespace_lower.clone(),
        name: "my_table".to_string(),
    };
    let table_ident_upper = TableIdent {
        namespace: namespace_upper.clone(),
        name: "MY_TABLE".to_string(),
    };

    let created = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace_lower.clone()),
        None,
        Some(table_ident_lower.name.clone()),
    )
    .await;
    let _ = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace_lower.clone()),
        None,
        Some("a_table_not_to_be_included_in_results".to_string()),
    )
    .await;

    // Lower idents are in db and we query upper.
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table_ident_upper)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 1);
    // Should find the table by case-insensitive match
    assert_eq!(infos[0].tabular_id(), created.table_id.into());

    // Verify behavior of querying the same table twice with different cases.
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[
            TabularIdentBorrowed::Table(&table_ident_lower),
            TabularIdentBorrowed::Table(&table_ident_upper),
        ],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();
    // Both queries should resolve to the same table, but keyed by the input casing
    assert_eq!(infos.len(), 2);
    assert!(infos.contains_key(&table_ident_lower));
    assert!(infos.contains_key(&table_ident_upper));
    let id_lower = infos[&table_ident_lower].tabular_id();
    let id_upper = infos[&table_ident_upper].tabular_id();
    assert_eq!(id_lower, id_upper);
    assert_eq!(id_lower, created.table_id.into());
}

#[sqlx::test]
async fn test_rename_without_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let new_table_ident = TableIdent {
        namespace: table.namespace.clone(),
        name: "new_table".to_string(),
    };

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        table.namespace_id,
        &table.table_ident,
        &new_table_ident,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table.table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 0);

    let exists = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&new_table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    // Table id should be the same
    assert_eq!(exists.len(), 1);
    assert_eq!(exists[0].tabular_id(), table.table_id.into());
}

#[sqlx::test]
async fn test_rename_with_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let new_namespace = NamespaceIdent::from_vec(vec!["new_namespace".to_string()]).unwrap();
    let new_namespace_id = initialize_namespace(state.clone(), warehouse_id, &new_namespace, None)
        .await
        .namespace_id();

    let new_table_ident = TableIdent {
        namespace: new_namespace.clone(),
        name: "new_table".to_string(),
    };

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        new_namespace_id,
        &table.table_ident,
        &new_table_ident,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table.table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 0);

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&new_table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].tabular_id(), table.table_id.into());
}

/// A rename must act on the tabular only while it is still in the namespace the caller
/// named.
///
/// The row is located by id, so without a namespace predicate a rename would follow the
/// tabular into whichever namespace a concurrent rename had already moved it to. That
/// matters beyond the lost update: the authorizer re-parents by detaching the *caller's*
/// source namespace, which is only the tabular's real parent while this holds. Losing
/// the race must fail, not silently move the tabular a second time.
#[sqlx::test]
async fn test_rename_from_a_namespace_the_tabular_has_left_fails(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let elsewhere = NamespaceIdent::from_vec(vec!["elsewhere".to_string()]).unwrap();
    let elsewhere_id = initialize_namespace(state.clone(), warehouse_id, &elsewhere, None)
        .await
        .namespace_id();
    // The loser's destination must exist, or the pre-existing "destination namespace
    // must exist" predicate would reject the call for the wrong reason and the
    // assertion below would hold with or without the namespace guard.
    let third = NamespaceIdent::from_vec(vec!["third".to_string()]).unwrap();
    let third_id = initialize_namespace(state.clone(), warehouse_id, &third, None)
        .await
        .namespace_id();

    // The move that wins the race.
    let moved_ident = TableIdent {
        namespace: elsewhere.clone(),
        name: table.table_ident.name.clone(),
    };
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        elsewhere_id,
        &table.table_ident,
        &moved_ident,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // The loser still names the original namespace as its source. Same id, same name —
    // only the namespace disagrees.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        third_id,
        &table.table_ident,
        &TableIdent {
            namespace: third.clone(),
            name: table.table_ident.name.clone(),
        },
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularNotFound(_)),
        "unexpected error: {rename_err:?}"
    );
    transaction.rollback().await.unwrap();

    // The same must hold for an in-place rename, which locates the row by id alone.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        table.namespace_id,
        &table.table_ident,
        &TableIdent {
            namespace: table.table_ident.namespace.clone(),
            name: "renamed".to_string(),
        },
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularNotFound(_)),
        "unexpected error: {rename_err:?}"
    );
    transaction.rollback().await.unwrap();
}

/// The in-place branch locates the row by id, so it must also require the name the
/// caller resolved — otherwise a rename that lost a race renames whatever the winner
/// left behind.
#[sqlx::test]
async fn test_in_place_rename_from_a_stale_name_fails(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    // The rename that wins the race.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        table.namespace_id,
        &table.table_ident,
        &TableIdent {
            namespace: table.table_ident.namespace.clone(),
            name: "winner".to_string(),
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // The loser still names the original table name as its source.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        table.namespace_id,
        &table.table_ident,
        &TableIdent {
            namespace: table.table_ident.namespace.clone(),
            name: "loser".to_string(),
        },
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularNotFound(_)),
        "unexpected error: {rename_err:?}"
    );
    transaction.rollback().await.unwrap();
}

/// A destination namespace id that no longer bears the destination name must be
/// refused, in both branches.
///
/// This is the shape the caller's namespace cache produces. The destination ident is
/// resolved to an id before the transaction, from a per-process `ident -> id` map with
/// no cross-replica invalidation, so a replica that did not serve a namespace move
/// keeps answering with the namespace that used to hold the name. Passing that id and
/// that name down here is then a contradiction, and this is the last place that can
/// see it: the caller's authorizer re-parenting is derived from the same pair, and a
/// tabular moved into a namespace nothing was checked against inherits grants nobody
/// granted.
///
/// Set up by actually vacating the name and giving it to another namespace, because the
/// two failures below are different code paths: a stale id that happens to equal the
/// source lands in the in-place branch, where nothing would otherwise notice that the
/// caller asked for a *move*, and any other stale id lands in the cross-namespace one.
#[sqlx::test]
async fn test_rename_into_a_namespace_that_no_longer_bears_the_destination_name_fails(
    pool: TestPool,
) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;

    // The namespace that will lose the name. The table lives in it, so once it is
    // renamed, a stale resolution of `after` yields the table's own namespace.
    let vacating = NamespaceIdent::from_vec(vec!["after".to_string()]).unwrap();
    let vacating_id = initialize_namespace(state.clone(), warehouse_id, &vacating, None)
        .await
        .namespace_id();
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(vacating.clone()),
        None,
        Some("tbl".to_string()),
    )
    .await;

    let renamed_to = NamespaceIdent::from_vec(vec!["before".to_string()]).unwrap();
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    Backend::move_namespace(
        warehouse_id,
        vacating_id,
        &renamed_to,
        false,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // A different namespace takes the freed name. This is the one a fresh resolution of
    // `after` would return, and the only namespace the tabular may legitimately land in.
    let taker_id = initialize_namespace(state.clone(), warehouse_id, &vacating, None)
        .await
        .namespace_id();
    assert_ne!(taker_id, vacating_id);

    let source_ident = TableIdent {
        namespace: renamed_to.clone(),
        name: table.table_ident.name.clone(),
    };
    let destination_ident = TableIdent {
        namespace: vacating.clone(),
        name: "moved".to_string(),
    };

    // Stale id equal to the source: without the destination-name guard this renames the
    // tabular where it stands instead of moving it, and reports success.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        vacating_id,
        vacating_id,
        &source_ident,
        &destination_ident,
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularNotFound(_)),
        "unexpected error: {rename_err:?}"
    );
    transaction.rollback().await.unwrap();

    // Stale id pointing at some third namespace: the destination name names `taker_id`,
    // so neither namespace may receive the tabular.
    let third = NamespaceIdent::from_vec(vec!["third".to_string()]).unwrap();
    let third_id = initialize_namespace(state.clone(), warehouse_id, &third, None)
        .await
        .namespace_id();
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        vacating_id,
        third_id,
        &source_ident,
        &destination_ident,
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularNotFound(_)),
        "unexpected error: {rename_err:?}"
    );
    transaction.rollback().await.unwrap();

    // The tabular has not moved, and the same rename with the id a fresh resolution
    // would return goes through — so the two refusals above are about the stale id, not
    // about the rename being impossible.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let renamed = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        vacating_id,
        taker_id,
        &source_ident,
        &destination_ident,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    assert_eq!(renamed.namespace_id(), taker_id);
}

/// A namespace difference that is only a difference of case is not a move.
///
/// Namespace names are matched under a case-insensitive collation, so `a.t -> A.t2`
/// names one namespace. Deciding that by comparing the two idents would call it a move:
/// the tabular would take the re-parenting branch, and its denormalized namespace name
/// would be rewritten to the caller's spelling, leaving the `tabular` row disagreeing
/// with the `namespace` row it points at — which `create_tabular` never does, since it
/// copies the name from that row. Comparing the two ids instead is also what the
/// caller's authorizer re-parenting compares, so the two cannot drift.
#[sqlx::test]
async fn test_case_only_namespace_difference_renames_in_place(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["case_ns".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("tbl".to_string()),
    )
    .await;

    let shouted = NamespaceIdent::from_vec(vec!["CASE_NS".to_string()]).unwrap();
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let renamed = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        namespace_id,
        namespace_id,
        &table.table_ident,
        &TableIdent {
            namespace: shouted,
            name: "renamed".to_string(),
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(renamed.namespace_id(), namespace_id);
    assert_eq!(
        renamed.tabular_ident().namespace,
        namespace,
        "the stored namespace name must stay the namespace's own spelling"
    );
}

/// A move must store the destination namespace's own spelling, not the caller's. The
/// destination is matched under a case-insensitive collation, so the two can differ, and the
/// denormalised path would then disagree with the namespace row it points at.
#[sqlx::test]
async fn test_rename_across_namespaces_stores_the_namespace_spelling(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let source = NamespaceIdent::from_vec(vec!["source_ns".to_string()]).unwrap();
    let source_id = initialize_namespace(state.clone(), warehouse_id, &source, None)
        .await
        .namespace_id();
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(source.clone()),
        None,
        Some("tbl".to_string()),
    )
    .await;

    let destination = NamespaceIdent::from_vec(vec!["Dest_NS".to_string()]).unwrap();
    let destination_id = initialize_namespace(state.clone(), warehouse_id, &destination, None)
        .await
        .namespace_id();
    let spelled_by_caller = NamespaceIdent::from_vec(vec!["dest_ns".to_string()]).unwrap();

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let renamed = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        source_id,
        destination_id,
        &table.table_ident,
        &TableIdent {
            namespace: spelled_by_caller,
            name: "moved".to_string(),
        },
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(renamed.namespace_id(), destination_id);
    assert_eq!(
        renamed.tabular_ident().namespace,
        destination,
        "the reported path must use the destination namespace's spelling"
    );

    let stored = stored_namespace_path(&pool, *table.table_id).await;
    assert_eq!(
        stored,
        vec!["Dest_NS".to_string()],
        "the stored path must match the namespace row it points at"
    );
}

/// The destination id is random because the namespace was never created: an id no row
/// carries is what the caller would have to pass for a namespace that does not exist.
#[sqlx::test]
async fn test_rename_to_non_existent_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let new_namespace = NamespaceIdent::from_vec(vec!["new_namespace".to_string()]).unwrap();

    let new_table_ident = TableIdent {
        namespace: new_namespace.clone(),
        name: "new_table".to_string(),
    };

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        NamespaceId::new_random(),
        &table.table_ident,
        &new_table_ident,
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularNotFound(_),),
        "unexpected error: {rename_err:?}"
    );

    transaction.rollback().await.unwrap();
}

#[sqlx::test]
async fn test_rename_onto_occupied_name_conflicts(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let source = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
    let occupant = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(source.namespace.clone()),
        None,
        Some("occupied".to_string()),
    )
    .await;

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        source.table_id.into(),
        source.namespace_id,
        source.namespace_id,
        &source.table_ident,
        &occupant.table_ident,
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularAlreadyExists(_)),
        "unexpected error: {rename_err:?}"
    );

    transaction.rollback().await.unwrap();
}

#[sqlx::test]
async fn test_rename_across_namespaces_onto_occupied_name_conflicts(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let source = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let new_namespace = NamespaceIdent::from_vec(vec!["new_namespace".to_string()]).unwrap();
    let new_namespace_id = initialize_namespace(state.clone(), warehouse_id, &new_namespace, None)
        .await
        .namespace_id();
    let occupant = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(new_namespace.clone()),
        None,
        Some("occupied".to_string()),
    )
    .await;

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let rename_err = rename_tabular(
        warehouse_id,
        source.table_id.into(),
        source.namespace_id,
        new_namespace_id,
        &source.table_ident,
        &occupant.table_ident,
        &mut transaction,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(rename_err, RenameTabularError::TabularAlreadyExists(_)),
        "unexpected error: {rename_err:?}"
    );

    transaction.rollback().await.unwrap();
}

#[sqlx::test]
async fn test_rename_onto_soft_deleted_name_succeeds(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let source = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
    let dropped = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(source.namespace.clone()),
        None,
        Some("reused_name".to_string()),
    )
    .await;

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    mark_tabular_as_deleted(
        warehouse_id,
        dropped.table_id.into(),
        false,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // A soft-deleted name is not occupied — `deleted_at` is part of the
    // uniqueness key, so create already reuses such names and rename must too.
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    rename_tabular(
        warehouse_id,
        source.table_id.into(),
        source.namespace_id,
        source.namespace_id,
        &source.table_ident,
        &dropped.table_ident,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&dropped.table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap()
    .into_values()
    .collect::<Vec<_>>();
    assert_eq!(infos.len(), 1);
    assert_eq!(infos[0].tabular_id(), source.table_id.into());
}

#[sqlx::test]
async fn test_by_ident_lookup_with_dropped_prefers_live_then_latest_dropped(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["ns".to_string()]).unwrap();
    initialize_namespace(state.clone(), warehouse_id, &namespace, None).await;
    let create = || {
        initialize_table(
            warehouse_id,
            state.clone(),
            false,
            Some(namespace.clone()),
            None,
            Some("reused_name".to_string()),
        )
    };
    let lookup = |ident: TableIdent| {
        let pool = pool.clone();
        async move {
            get_tabular_infos_by_idents(
                warehouse_id,
                &[TabularIdentBorrowed::Table(&ident)],
                TabularListFlags::all(),
                &pool,
            )
            .await
            .unwrap()
            .into_values()
            .map(|info| info.tabular_id())
            .collect::<Vec<_>>()
        }
    };

    let drop = |table_id: TableId| {
        let pool = pool.clone();
        async move {
            let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
                .await
                .unwrap();
            mark_tabular_as_deleted(warehouse_id, table_id.into(), false, &mut transaction)
                .await
                .unwrap();
            transaction.commit().await.unwrap();
        }
    };

    let mut last_dropped = None;
    for _ in 0..3 {
        let table = create().await;
        drop(table.table_id).await;
        assert_eq!(
            lookup(table.table_ident.clone()).await,
            vec![table.table_id.into()]
        );
        last_dropped = Some(table.table_id);
    }

    let live = create().await;
    assert_ne!(last_dropped, Some(live.table_id));
    assert_eq!(
        lookup(live.table_ident.clone()).await,
        vec![live.table_id.into()]
    );

    drop(live.table_id).await;
    assert_eq!(lookup(live.table_ident).await, vec![live.table_id.into()]);
}

#[sqlx::test]
async fn test_list_tables(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let tables = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 0);

    let table1 = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let tables = list_tabulars(
        warehouse_id,
        Some(table1.namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(
        tables.get(&table1.table_id.into()).unwrap().tabular_ident(),
        &table1.table_ident
    );

    let table2 = initialize_table(warehouse_id, state.clone(), true, None, None, None).await;
    let tables = list_tabulars(
        warehouse_id,
        Some(table2.namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 0);
    let tables = list_tabulars(
        warehouse_id,
        Some(table2.namespace_id),
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 1);
    assert_eq!(
        tables.get(&table2.table_id.into()).unwrap().tabular_ident(),
        &table2.table_ident
    );
}

#[sqlx::test]
async fn test_list_tables_pagination(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["my_namespace".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();
    let tables = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 0);

    let _ = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("t1".into()),
    )
    .await;
    let table2 = initialize_table(
        warehouse_id,
        state.clone(),
        true,
        Some(namespace.clone()),
        None,
        Some("t2".into()),
    )
    .await;
    let table3 = initialize_table(
        warehouse_id,
        state.clone(),
        true,
        Some(namespace.clone()),
        None,
        Some("t3".into()),
    )
    .await;

    let tables = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
        None,
        PaginationQuery {
            page_token: PageToken::NotSpecified,
            page_size: Some(2),
        },
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 2);

    assert_eq!(
        tables.get(&table2.table_id.into()).unwrap().tabular_ident(),
        &table2.table_ident
    );

    let tables = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
        None,
        PaginationQuery {
            page_token: PageToken::Present(tables.next_token().unwrap().to_string()),
            page_size: Some(2),
        },
    )
    .await
    .unwrap();

    assert_eq!(tables.len(), 1);
    assert_eq!(
        tables.get(&table3.table_id.into()).unwrap().tabular_ident(),
        &table3.table_ident
    );

    let tables = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags {
            include_staged: true,
            ..TabularListFlags::active()
        },
        &pool,
        None,
        PaginationQuery {
            page_token: PageToken::Present(tables.next_token().unwrap().to_string()),
            page_size: Some(2),
        },
    )
    .await
    .unwrap();
    assert_eq!(tables.len(), 0);
    assert!(tables.next_token().is_none());
}

#[sqlx::test]
#[cfg_attr(test, tracing_test::traced_test)]
async fn test_get_id_by_location(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let table_info = get_tabular_infos_by_ids(
        warehouse_id,
        &[table.table_id.into()],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();

    assert_eq!(table_info.len(), 1);
    let table_info = &table_info[0];
    assert_eq!(table_info.tabular_id(), table.table_id.into());
    // Exact path works
    let table_info_by_location = get_tabular_infos_by_s3_location(
        warehouse_id,
        table_info.location(),
        TabularListFlags::active(),
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    pretty_assertions::assert_eq!(table_info, &table_info_by_location);

    let mut subpath = table_info.metadata_location().unwrap().clone();
    subpath.push("data/foo.parquet");
    // Subpath works
    let table_info_by_location = get_tabular_infos_by_s3_location(
        warehouse_id,
        &subpath,
        TabularListFlags::active(),
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(table_info, &table_info_by_location);

    // Metadata path works
    let table_info_by_location = get_tabular_infos_by_s3_location(
        warehouse_id,
        table_info.metadata_location().unwrap(),
        TabularListFlags::active(),
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(table_info, &table_info_by_location);

    // Path without trailing slash works
    let mut metadata_location = table_info.metadata_location().unwrap().clone();
    metadata_location.without_trailing_slash();
    let table_info_by_location = get_tabular_infos_by_s3_location(
        warehouse_id,
        &metadata_location,
        TabularListFlags::active(),
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(table_info, &table_info_by_location);

    metadata_location.with_trailing_slash();
    // Path with trailing slash works
    let table_info_by_location = get_tabular_infos_by_s3_location(
        warehouse_id,
        &metadata_location,
        TabularListFlags::active(),
        state.clone(),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(table_info, &table_info_by_location);

    let table_location = table_info.location().to_string();
    let shorter = table_location.as_str()[0..table_location.len() - 2]
        .to_string()
        .parse()
        .unwrap();

    // Shorter path does not work
    let table_info_by_location = get_tabular_infos_by_s3_location(
        warehouse_id,
        &shorter,
        TabularListFlags::active(),
        state.clone(),
    )
    .await
    .unwrap();
    assert_eq!(table_info_by_location, None);
}

#[sqlx::test]
async fn test_cannot_get_table_of_inactive_warehouse(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .expect("Failed to start transaction");
    set_warehouse_status(warehouse_id, WarehouseStatus::Inactive, &mut transaction)
        .await
        .expect("Failed to set warehouse status");
    transaction.commit().await.unwrap();

    let r = get_tabular_infos_by_ids(
        warehouse_id,
        &[table.table_id.into()],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();
    assert!(r.is_empty());
}

#[sqlx::test]
async fn test_drop_table(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (project_id, warehouse_id) =
        initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(warehouse_id, state.clone(), false, None, None, None).await;

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();

    let _ = TabularExpirationTask::schedule_task::<Backend>(
        ScheduleTaskMetadata {
            resource_demand: None,
            project_id,
            parent_task_id: None,
            scheduled_for: Some(chrono::Utc::now() + chrono::Duration::seconds(1)),
            entity: TaskEntity::EntityInWarehouse {
                entity_id: WarehouseTaskEntityId::Table {
                    table_id: table.table_id,
                },
                warehouse_id,
                entity_name: table.table_ident.into_name_parts(),
            },
        },
        TabularExpirationPayload::new(DeleteKind::Purge),
        transaction.transaction(),
    )
    .await
    .unwrap();

    mark_tabular_as_deleted(warehouse_id, table.table_id.into(), false, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(
        get_tabular_infos_by_ids(
            warehouse_id,
            &[table.table_id.into()],
            TabularListFlags::active(),
            &pool,
        )
        .await
        .unwrap()
        .len(),
        0
    );

    let result = get_tabular_infos_by_ids(
        warehouse_id,
        &[table.table_id.into()],
        TabularListFlags {
            include_deleted: true,
            ..TabularListFlags::active()
        },
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(result.len(), 1);
    let result = &result[0];
    assert_eq!(result.tabular_id(), table.table_id.into());

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();

    drop_tabular(warehouse_id, table.table_id.into(), false, &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(
        get_tabular_infos_by_ids(
            warehouse_id,
            &[table.table_id.into()],
            TabularListFlags {
                include_deleted: true,
                ..TabularListFlags::active()
            },
            &pool,
        )
        .await
        .unwrap()
        .len(),
        0
    );
}

#[sqlx::test]
async fn test_rename_to_different_case(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let table = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        None,
        None,
        Some("my_table".to_string()),
    )
    .await;

    // Rename to a name that differs only in case
    let new_table_ident = TableIdent {
        namespace: table.namespace.clone(),
        name: "My_Table".to_string(),
    };

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    rename_tabular(
        warehouse_id,
        table.table_id.into(),
        table.namespace_id,
        table.namespace_id,
        &table.table_ident,
        &new_table_ident,
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();

    // Old name should still find it (case-insensitive)
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&table.table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(infos.len(), 1);
    let info = infos
        .get(&table.table_ident)
        .expect("old ident should match");
    assert_eq!(info.tabular_id(), table.table_id.into());

    // New name should also find it
    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[TabularIdentBorrowed::Table(&new_table_ident)],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(infos.len(), 1);
    let info = infos.get(&new_table_ident).expect("new ident should match");
    assert_eq!(info.tabular_id(), table.table_id.into());

    // The stored name should be the new case
    let listed = list_tabulars(
        warehouse_id,
        Some(table.namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 1);
    let (_, info, _) = listed.into_iter_with_page_tokens().next().unwrap();
    assert_eq!(info.tabular_ident().name, "My_Table");
}

#[sqlx::test]
async fn test_list_tables_case_insensitive_namespace(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);

    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace = NamespaceIdent::from_vec(vec!["My_Namespace".to_string()]).unwrap();
    let namespace_id = initialize_namespace(state.clone(), warehouse_id, &namespace, None)
        .await
        .namespace_id();

    let _ = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("table_one".to_string()),
    )
    .await;
    let _ = initialize_table(
        warehouse_id,
        state.clone(),
        false,
        Some(namespace.clone()),
        None,
        Some("table_two".to_string()),
    )
    .await;

    // Look up both tables using uppercase namespace
    let upper_ident_1 = TableIdent {
        namespace: NamespaceIdent::from_vec(vec!["MY_NAMESPACE".to_string()]).unwrap(),
        name: "TABLE_ONE".to_string(),
    };
    let upper_ident_2 = TableIdent {
        namespace: NamespaceIdent::from_vec(vec!["MY_NAMESPACE".to_string()]).unwrap(),
        name: "TABLE_TWO".to_string(),
    };

    let infos = get_tabular_infos_by_idents(
        warehouse_id,
        &[
            TabularIdentBorrowed::Table(&upper_ident_1),
            TabularIdentBorrowed::Table(&upper_ident_2),
        ],
        TabularListFlags::active(),
        &pool,
    )
    .await
    .unwrap();
    assert_eq!(infos.len(), 2);

    // Listing by namespace_id should return original case
    let listed = list_tabulars(
        warehouse_id,
        Some(namespace_id),
        TabularListFlags::active(),
        &pool,
        None,
        PaginationQuery::empty(),
    )
    .await
    .unwrap();
    assert_eq!(listed.len(), 2);
    let names: std::collections::HashSet<String> = listed
        .iter()
        .map(|(_, info)| info.tabular_ident().name.clone())
        .collect();
    assert!(names.contains("table_one"));
    assert!(names.contains("table_two"));
}
