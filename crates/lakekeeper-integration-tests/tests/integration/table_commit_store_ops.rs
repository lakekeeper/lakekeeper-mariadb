//! Table commits, on every backend.

use std::{collections::HashMap, str::FromStr as _, sync::Arc};

use iceberg::{
    NamespaceIdent,
    spec::{
        FormatVersion, NestedField, NullOrder, Operation, PrimitiveType, Schema, Snapshot,
        SnapshotReference, SnapshotRetention, SortDirection, SortField, SortOrder, Summary,
        TableMetadata, TableMetadataBuilder, Transform, Type, UnboundPartitionField,
        UnboundPartitionSpec,
    },
};
use lakekeeper::{
    WarehouseId,
    api::iceberg::v1::tables::LoadTableFilters,
    server::tables::calculate_diffs,
    service::{
        CommitTableTransactionError, TableCommit, TableCreation, TableId, TableInfo,
        WriteTransaction,
    },
};
use lakekeeper_integration_tests::{
    BIND, Backend, TestPool, commit_table_transaction_in, create_table_in, drop_tabular,
    initialize_namespace, initialize_warehouse, load_tables, mark_tabular_as_deleted, migrate,
    test_state,
};
use lakekeeper_io::Location;

const TEST_LOCATION: &str = "s3://bucket/test/location";

fn schema() -> Schema {
    Schema::builder()
        .with_fields(vec![
            NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "y", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(3, "z", Type::Primitive(PrimitiveType::Long)).into(),
        ])
        .build()
        .unwrap()
}

fn sort_order() -> SortOrder {
    let schema = schema();
    SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(SortField {
            source_id: 3,
            transform: Transform::Bucket(4),
            direction: SortDirection::Descending,
            null_order: NullOrder::First,
        })
        .build(&schema)
        .unwrap()
}

fn partition_spec() -> UnboundPartitionSpec {
    UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(
            UnboundPartitionField::builder()
                .source_ids(vec![2])
                .name("y")
                .transform(Transform::Identity)
                .build()
                .unwrap(),
        )
        .unwrap()
        .build()
}

fn builder_without_changes(format_version: FormatVersion) -> TableMetadataBuilder {
    builder_at(TEST_LOCATION, format_version)
}

fn builder_at(location: &str, format_version: FormatVersion) -> TableMetadataBuilder {
    TableMetadataBuilder::new(
        schema(),
        partition_spec(),
        sort_order(),
        location.to_string(),
        format_version,
        HashMap::new(),
    )
    .unwrap()
    .build()
    .unwrap()
    .metadata
    .into_builder(Some(format!("{location}/metadata/metadata1.json")))
}

async fn setup_table(pool: TestPool) -> (TableInfo, TableMetadata) {
    let metadata_location =
        Location::from_str("s3://bucket/test/location/metadata/metadata1.json").unwrap();
    let (table_info, metadata) = create_test_table(pool, Some(&metadata_location)).await;
    assert_eq!(table_info.metadata_location, Some(metadata_location));
    (table_info, metadata)
}

/// Creates a table at `metadata_location`, or a staged table without one.
async fn create_test_table(
    pool: TestPool,
    metadata_location: Option<&Location>,
) -> (TableInfo, TableMetadata) {
    let state = test_state(&pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace_ident = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
    let namespace = initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None).await;

    let metadata = builder_without_changes(FormatVersion::V2)
        .build()
        .unwrap()
        .metadata;

    let table_creation = TableCreation {
        warehouse_id,
        namespace_id: namespace.namespace_id(),
        table_ident: &iceberg::TableIdent {
            namespace: namespace.namespace_ident().clone(),
            name: format!("table_{}", uuid::Uuid::now_v7()),
        },
        metadata_location,
        table_metadata: &metadata,
    };

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let (table_info, _staged_table) = create_table_in(table_creation, &mut t).await.unwrap();
    t.commit().await.unwrap();

    (table_info, metadata)
}

/// Two tables in one warehouse and namespace, each at a location of its own. A table is created
/// at its `metadata1.json`, or staged when `created` is false for it.
async fn create_test_tables(
    pool: &TestPool,
    created: [bool; 2],
) -> [(TableInfo, TableMetadata); 2] {
    let state = test_state(pool);
    let (_, warehouse_id) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let namespace_ident = NamespaceIdent::from_vec(vec!["test".to_string()]).unwrap();
    let namespace = initialize_namespace(state.clone(), warehouse_id, &namespace_ident, None).await;

    let mut tables = Vec::new();
    for (i, created) in created.into_iter().enumerate() {
        let location = if i == 0 {
            TEST_LOCATION.to_string()
        } else {
            format!("s3://bucket/test-{i}/location")
        };
        let metadata = builder_at(&location, FormatVersion::V2)
            .build()
            .unwrap()
            .metadata;
        let metadata_location = created
            .then(|| Location::from_str(&format!("{location}/metadata/metadata1.json")).unwrap());
        let mut t = WriteTransaction::<Backend>::begin(test_state(pool))
            .await
            .unwrap();
        let (table_info, _staged_table) = create_table_in(
            TableCreation {
                warehouse_id,
                namespace_id: namespace.namespace_id(),
                table_ident: &iceberg::TableIdent {
                    namespace: namespace.namespace_ident().clone(),
                    name: format!("table_{}", uuid::Uuid::now_v7()),
                },
                metadata_location: metadata_location.as_ref(),
                table_metadata: &metadata,
            },
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        tables.push((table_info, metadata));
    }
    tables
        .try_into()
        .unwrap_or_else(|_| unreachable!("two tables"))
}

fn snapshot_1() -> Snapshot {
    Snapshot::builder()
        .with_snapshot_id(1)
        .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
        .with_sequence_number(0)
        .with_schema_id(0)
        .with_manifest_list("/snap-1.avro")
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::from_iter(vec![(
                "added-files-size".to_string(),
                "6001".to_string(),
            )]),
        })
        .build()
}

#[sqlx::test]
async fn test_commit_returns_updated_table_info(pool: TestPool) {
    migrate(&pool).await;
    let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
    let previous_metadata_location = previous_table_info.metadata_location.clone().unwrap();
    let warehouse_id = previous_table_info.warehouse_id;

    let snapshot = snapshot_1();

    let new_metadata_build_result = previous_metadata
        .clone()
        .into_builder(previous_table_info.metadata_location.map(|l| l.to_string()))
        .add_snapshot(snapshot)
        .unwrap()
        .set_properties(HashMap::from_iter(vec![(
            "new_property".to_string(),
            "new_value".to_string(),
        )]))
        .unwrap()
        .build()
        .unwrap();
    let new_metadata = new_metadata_build_result.metadata;
    let updates = new_metadata_build_result.changes;
    let new_metadata_location =
        Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();

    let commit = TableCommit {
        new_metadata: Arc::new(new_metadata.clone()),
        new_metadata_location: new_metadata_location.clone(),
        previous_metadata_location: Some(previous_metadata_location),
        updates: Arc::new(updates),
        diffs: calculate_diffs(&new_metadata, &previous_metadata, 1, 0),
    };

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let new_table_infos = commit_table_transaction_in(warehouse_id, vec![commit], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    assert_eq!(new_table_infos.len(), 1);
    let new_table_info = &new_table_infos[0];
    assert_eq!(new_table_info.tabular_id, previous_table_info.tabular_id);
    assert_eq!(
        new_table_info.metadata_location,
        Some(new_metadata_location)
    );
    assert_eq!(new_table_info.location, previous_table_info.location);
    assert_eq!(
        new_table_info.warehouse_id,
        previous_table_info.warehouse_id
    );
    assert_eq!(
        new_table_info.properties.get("new_property"),
        Some(&"new_value".to_string())
    );

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let new_metadata_loaded = load_tables(
        warehouse_id,
        [TableId::from(new_metadata.uuid())],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(new_metadata_loaded.len(), 1);
    let new_metadata_loaded = &new_metadata_loaded[0];
    pretty_assertions::assert_eq!(new_metadata_loaded.table_metadata, new_metadata);
}

/// Regression test: removing the last/only table property must persist after reload.
///
/// Previously, `set_table_properties` early-returned when the new property
/// map was empty, so the DELETE from `table_properties` never ran and the
/// stale row resurfaced on the next load.
#[sqlx::test]
async fn test_remove_last_property_persists_after_reload(pool: TestPool) {
    migrate(&pool).await;
    let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
    let warehouse_id = previous_table_info.warehouse_id;
    let table_id = TableId::from(previous_metadata.uuid());

    // Step 1: set a single property on the table.
    let prev_loc = previous_table_info
        .metadata_location
        .clone()
        .unwrap()
        .to_string();
    let set_build = previous_metadata
        .clone()
        .into_builder(Some(prev_loc.clone()))
        .set_properties(HashMap::from_iter(vec![(
            "lakekeeper.history.expire.enabled".to_string(),
            "true".to_string(),
        )]))
        .unwrap()
        .build()
        .unwrap();
    let after_set_metadata = set_build.metadata;
    let new_loc_1 =
        Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();
    let commit_1 = TableCommit {
        new_metadata: Arc::new(after_set_metadata.clone()),
        new_metadata_location: new_loc_1.clone(),
        previous_metadata_location: Some(previous_table_info.metadata_location.clone().unwrap()),
        updates: Arc::new(set_build.changes),
        diffs: calculate_diffs(&after_set_metadata, &previous_metadata, 1, 0),
    };
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit_1], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Sanity-check: property is visible after reload.
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [table_id],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert_eq!(
        loaded[0]
            .table_metadata
            .properties()
            .get("lakekeeper.history.expire.enabled"),
        Some(&"true".to_string()),
        "property should be set after the first commit"
    );

    // Step 2: remove that one property; the new property map is empty.
    let remove_build = after_set_metadata
        .clone()
        .into_builder(Some(new_loc_1.to_string()))
        .remove_properties(&["lakekeeper.history.expire.enabled".to_string()])
        .unwrap()
        .build()
        .unwrap();
    let after_remove_metadata = remove_build.metadata;
    assert!(
        after_remove_metadata.properties().is_empty(),
        "test precondition: new metadata properties must be empty to trigger the bug path"
    );
    let new_loc_2 =
        Location::from_str("s3://bucket/test/location/metadata/metadata3.json").unwrap();
    let commit_2 = TableCommit {
        new_metadata: Arc::new(after_remove_metadata.clone()),
        new_metadata_location: new_loc_2,
        previous_metadata_location: Some(new_loc_1),
        updates: Arc::new(remove_build.changes),
        diffs: calculate_diffs(&after_remove_metadata, &after_set_metadata, 1, 0),
    };
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit_2], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // The real test: reload from Postgres and verify the row is gone.
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [table_id],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    assert!(
        loaded[0].table_metadata.properties().is_empty(),
        "property must be gone after reload, found: {:?}",
        loaded[0].table_metadata.properties(),
    );
}

/// Removing the last ref (`main`) must persist after reload: the table keeps its
/// snapshot but has no refs and no current snapshot.
#[sqlx::test]
async fn test_remove_last_ref_persists_after_reload(pool: TestPool) {
    migrate(&pool).await;
    let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
    let warehouse_id = previous_table_info.warehouse_id;
    let table_id = TableId::from(previous_metadata.uuid());

    // Step 1: add a snapshot on `main`, the table's only ref.
    let prev_loc = previous_table_info.metadata_location.clone().unwrap();
    let set_build = previous_metadata
        .clone()
        .into_builder(Some(prev_loc.to_string()))
        .set_branch_snapshot(snapshot_1(), "main")
        .unwrap()
        .build()
        .unwrap();
    let after_set_metadata = set_build.metadata;
    let new_loc_1 =
        Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();
    let commit_1 = TableCommit {
        new_metadata: Arc::new(after_set_metadata.clone()),
        new_metadata_location: new_loc_1.clone(),
        previous_metadata_location: Some(prev_loc),
        updates: Arc::new(set_build.changes),
        diffs: calculate_diffs(&after_set_metadata, &previous_metadata, 1, 0),
    };
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit_1], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Step 2: remove `main`; the new metadata has no refs.
    let remove_build = after_set_metadata
        .clone()
        .into_builder(Some(new_loc_1.to_string()))
        .remove_ref("main")
        .build()
        .unwrap();
    let after_remove_metadata = remove_build.metadata;
    assert!(
        after_remove_metadata.refs().is_empty(),
        "test precondition: new metadata refs must be empty"
    );
    let new_loc_2 =
        Location::from_str("s3://bucket/test/location/metadata/metadata3.json").unwrap();
    let commit_2 = TableCommit {
        new_metadata: Arc::new(after_remove_metadata.clone()),
        new_metadata_location: new_loc_2,
        previous_metadata_location: Some(new_loc_1),
        updates: Arc::new(remove_build.changes),
        diffs: calculate_diffs(&after_remove_metadata, &after_set_metadata, 1, 0),
    };
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit_2], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [table_id],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    let loaded = &loaded[0].table_metadata;
    assert_eq!(loaded.refs(), &HashMap::new());
    assert_eq!(loaded.current_snapshot_id(), None);
    assert_eq!(
        loaded
            .snapshots()
            .map(|s| s.snapshot_id())
            .collect::<Vec<_>>(),
        vec![1]
    );
}

/// A marker of the row version of each `table_refs` row of a table, by ref name. On Postgres
/// it is `xmin`: every `UPDATE` writes a new row version, even if the values did not change.
/// On MariaDB it is `updated_at`, which an `UPDATE` sets only when it changes a value.
async fn table_ref_xmins(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    table_id: TableId,
) -> HashMap<String, String> {
    #[cfg(not(lakekeeper_test_mariadb))]
    let marker = "xmin::text";
    #[cfg(lakekeeper_test_mariadb)]
    let marker = "COALESCE(CAST(updated_at AS CHAR), 'never')";
    sqlx::query_as::<_, (String, String)>(sqlx::AssertSqlSafe(format!(
        "SELECT table_ref_name, {marker} FROM table_refs
         WHERE warehouse_id = {} AND table_id = {}",
        BIND[0], BIND[1]
    )))
    .bind(*warehouse_id)
    .bind(*table_id)
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .collect()
}

/// A commit that moves one ref must not rewrite the rows of refs that did not change.
#[sqlx::test]
async fn test_commit_rewrites_only_changed_refs(pool: TestPool) {
    migrate(&pool).await;
    let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
    let warehouse_id = previous_table_info.warehouse_id;
    let table_id = TableId::from(previous_metadata.uuid());

    // Step 1: `main`, branch `dev` and tag `v1`, all on snapshot 1.
    let prev_loc = previous_table_info.metadata_location.clone().unwrap();
    let set_build = previous_metadata
        .clone()
        .into_builder(Some(prev_loc.to_string()))
        .set_branch_snapshot(snapshot_1(), "main")
        .unwrap()
        .set_ref(
            "dev",
            SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::branch(None, None, None),
            },
        )
        .unwrap()
        .set_ref(
            "v1",
            SnapshotReference {
                snapshot_id: 1,
                retention: SnapshotRetention::Tag {
                    max_ref_age_ms: None,
                },
            },
        )
        .unwrap()
        .build()
        .unwrap();
    let after_set_metadata = set_build.metadata;
    let new_loc_1 =
        Location::from_str("s3://bucket/test/location/metadata/metadata2.json").unwrap();
    let commit_1 = TableCommit {
        new_metadata: Arc::new(after_set_metadata.clone()),
        new_metadata_location: new_loc_1.clone(),
        previous_metadata_location: Some(prev_loc),
        updates: Arc::new(set_build.changes),
        diffs: calculate_diffs(&after_set_metadata, &previous_metadata, 1, 0),
    };
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit_1], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let xmins_before = table_ref_xmins(&pool, warehouse_id, table_id).await;

    // Step 2: move only `main` to snapshot 2.
    let snapshot_2 = Snapshot::builder()
        .with_snapshot_id(2)
        .with_parent_snapshot_id(Some(1))
        .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
        .with_sequence_number(1)
        .with_schema_id(0)
        .with_manifest_list("/snap-2.avro")
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    let move_build = after_set_metadata
        .clone()
        .into_builder(Some(new_loc_1.to_string()))
        .set_branch_snapshot(snapshot_2, "main")
        .unwrap()
        .build()
        .unwrap();
    let after_move_metadata = move_build.metadata;
    let commit_2 = TableCommit {
        new_metadata: Arc::new(after_move_metadata.clone()),
        new_metadata_location: Location::from_str(
            "s3://bucket/test/location/metadata/metadata3.json",
        )
        .unwrap(),
        previous_metadata_location: Some(new_loc_1),
        updates: Arc::new(move_build.changes),
        diffs: calculate_diffs(&after_move_metadata, &after_set_metadata, 1, 0),
    };
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit_2], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let xmins_after = table_ref_xmins(&pool, warehouse_id, table_id).await;
    assert_ne!(xmins_after["main"], xmins_before["main"]);
    assert_eq!(xmins_after["dev"], xmins_before["dev"]);
    assert_eq!(xmins_after["v1"], xmins_before["v1"]);

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [table_id],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    pretty_assertions::assert_eq!(loaded[0].table_metadata.refs(), after_move_metadata.refs());
}

#[sqlx::test]
async fn exact_identity_table_refs_and_properties_keep_trailing_spaces(pool: TestPool) {
    migrate(&pool).await;
    let (previous_table_info, previous_metadata) = setup_table(pool.clone()).await;
    let warehouse_id = previous_table_info.warehouse_id;
    let table_id = TableId::from(previous_metadata.uuid());
    let prev_loc = previous_table_info.metadata_location.clone().unwrap();

    let snap2 = Snapshot::builder()
        .with_snapshot_id(2)
        .with_parent_snapshot_id(Some(1))
        .with_timestamp_ms(chrono::Utc::now().timestamp_millis())
        .with_sequence_number(1)
        .with_schema_id(0)
        .with_manifest_list("/snap-2.avro")
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .build();
    let commit = commit_on(&previous_metadata, Some(&prev_loc), "metadata2.json", |b| {
        b.set_branch_snapshot(snapshot_1(), "main")
            .unwrap()
            .set_branch_snapshot(snap2, "dev ")
            .unwrap()
            .set_ref(
                "dev",
                SnapshotReference {
                    snapshot_id: 1,
                    retention: SnapshotRetention::branch(None, None, None),
                },
            )
            .unwrap()
            .set_properties(HashMap::from([
                ("prop".to_string(), "one".to_string()),
                ("prop ".to_string(), "two".to_string()),
            ]))
            .unwrap()
    });
    let expected = commit.new_metadata.clone();
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [table_id],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();
    pretty_assertions::assert_eq!(loaded[0].table_metadata.refs(), expected.refs());
    pretty_assertions::assert_eq!(loaded[0].table_metadata.properties(), expected.properties());
}

/// A commit that applies `change` to `base`, read from `base_location` (`None` for a
/// staged table), and writes `file_name` in the table's metadata directory.
pub(crate) fn commit_on(
    base: &TableMetadata,
    base_location: Option<&Location>,
    file_name: &str,
    change: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
) -> TableCommit {
    let build = change(
        base.clone()
            .into_builder(base_location.map(ToString::to_string)),
    )
    .build()
    .unwrap();
    let added_log_entries = usize::from(base_location.is_some());
    let expired_log_entries = (base.metadata_log().len() + added_log_entries)
        .saturating_sub(build.metadata.metadata_log().len());
    TableCommit {
        diffs: calculate_diffs(
            &build.metadata,
            base,
            added_log_entries,
            expired_log_entries,
        ),
        new_metadata: Arc::new(build.metadata),
        new_metadata_location: Location::from_str(&format!("{TEST_LOCATION}/metadata/{file_name}"))
            .unwrap(),
        previous_metadata_location: base_location.cloned(),
        updates: Arc::new(build.changes),
    }
}

fn set_property(builder: TableMetadataBuilder) -> TableMetadataBuilder {
    builder
        .set_properties(HashMap::from([("k".to_string(), "v".to_string())]))
        .unwrap()
}

/// Concurrent commits to one table that change properties each rewrite the table's
/// full property set. Exactly one wins; the others must fail with the retryable
/// `ConcurrentUpdateError`, never deadlock on the property rows.
#[sqlx::test]
async fn test_concurrent_property_commits_do_not_deadlock(pool: TestPool) {
    migrate(&pool).await;
    const WRITERS: usize = 8;
    let (table_info, metadata) = setup_table(pool.clone()).await;
    let warehouse_id = table_info.warehouse_id;

    // Enough shared properties that two writers' row-lock orders almost always cross.
    let base = commit_on(
        &metadata,
        table_info.metadata_location.as_ref(),
        "metadata2.json",
        |b| {
            b.set_properties(
                (0..50)
                    .map(|i| (format!("p{i}"), "v".to_string()))
                    .collect(),
            )
            .unwrap()
        },
    );
    let base_location = base.new_metadata_location.clone();
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![base], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    // Each writer loads the table itself, as a request does: clones of one
    // `TableMetadata` share the property map's iteration order, so their lock orders
    // would never cross. Each writer also sets a property of its own.
    let mut commits = Vec::with_capacity(WRITERS);
    for i in 0..WRITERS {
        let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
            .await
            .unwrap();
        let loaded = load_tables(
            warehouse_id,
            [table_info.tabular_id],
            false,
            &LoadTableFilters::default(),
            &mut t,
        )
        .await
        .unwrap();
        t.commit().await.unwrap();
        commits.push(commit_on(
            &loaded[0].table_metadata,
            Some(&base_location),
            &format!("w{i}.json"),
            |b| {
                b.set_properties(HashMap::from([(format!("k{i}"), "v".to_string())]))
                    .unwrap()
            },
        ));
    }
    let outcomes = futures::future::join_all(commits.into_iter().map(|commit| {
        let pool = pool.clone();
        async move {
            let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
                .await
                .unwrap();
            let result = commit_table_transaction_in(warehouse_id, vec![commit], &mut t).await;
            if result.is_ok() {
                t.commit().await.unwrap();
            } else {
                t.rollback().await.unwrap();
            }
            result
        }
    }))
    .await;

    let mut winners = 0;
    for outcome in outcomes {
        match outcome {
            Ok(_) => winners += 1,
            Err(CommitTableTransactionError::ConcurrentUpdateError(_)) => {}
            Err(e) => panic!("expected a win or a ConcurrentUpdateError, got {e:?}"),
        }
    }
    assert_eq!(winners, 1);
}

/// A commit built on metadata another commit has replaced fails with the retryable
/// `ConcurrentUpdateError` before it writes anything, so its writes cannot collide
/// with the winner's: here both commits add schema 1.
#[sqlx::test]
async fn test_stale_commit_fails_with_concurrent_update_error(pool: TestPool) {
    migrate(&pool).await;
    let (table_info, metadata) = setup_table(pool.clone()).await;
    let warehouse_id = table_info.warehouse_id;
    let location = table_info.metadata_location.clone().unwrap();
    let add_schema = |b: TableMetadataBuilder| {
        let mut fields = schema().as_struct().fields().to_vec();
        fields.push(NestedField::optional(4, "w", Type::Primitive(PrimitiveType::Long)).into());
        b.add_current_schema(Schema::builder().with_fields(fields).build().unwrap())
            .unwrap()
    };
    let winner = commit_on(&metadata, Some(&location), "metadata2.json", add_schema);
    let stale = commit_on(&metadata, Some(&location), "metadata3.json", add_schema);

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![winner], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = commit_table_transaction_in(warehouse_id, vec![stale], &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CommitTableTransactionError::ConcurrentUpdateError(_)),
        "expected ConcurrentUpdateError, got {err:?}"
    );
}

/// A commit to a table dropped after the commit was built fails with `TabularNotFound`,
/// not with the retryable `ConcurrentUpdateError`.
#[sqlx::test]
async fn test_commit_to_dropped_table_fails_with_not_found(pool: TestPool) {
    migrate(&pool).await;
    let (table_info, metadata) = setup_table(pool.clone()).await;
    let commit = commit_on(
        &metadata,
        table_info.metadata_location.as_ref(),
        "metadata2.json",
        set_property,
    );

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    drop_tabular(
        table_info.warehouse_id,
        table_info.tabular_id.into(),
        false,
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = commit_table_transaction_in(table_info.warehouse_id, vec![commit], &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CommitTableTransactionError::TabularNotFound(_)),
        "expected TabularNotFound, got {err:?}"
    );
}

/// A commit to a table soft-dropped after the commit was built fails with
/// `TabularNotFound`, although a soft drop keeps the metadata location.
#[sqlx::test]
async fn test_commit_to_soft_dropped_table_fails_with_not_found(pool: TestPool) {
    migrate(&pool).await;
    let (table_info, metadata) = setup_table(pool.clone()).await;
    let commit = commit_on(
        &metadata,
        table_info.metadata_location.as_ref(),
        "metadata2.json",
        set_property,
    );

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    mark_tabular_as_deleted(
        table_info.warehouse_id,
        table_info.tabular_id.into(),
        false,
        &mut t,
    )
    .await
    .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = commit_table_transaction_in(table_info.warehouse_id, vec![commit], &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CommitTableTransactionError::TabularNotFound(_)),
        "expected TabularNotFound, got {err:?}"
    );
}

/// The first commit to a staged table, which has no metadata location yet, succeeds;
/// a second commit built on the staged table fails with `ConcurrentUpdateError`.
#[sqlx::test]
async fn test_staged_table_accepts_one_first_commit(pool: TestPool) {
    migrate(&pool).await;
    let (table_info, metadata) = create_test_table(pool.clone(), None).await;
    let warehouse_id = table_info.warehouse_id;
    let first = commit_on(&metadata, None, "metadata1.json", set_property);
    let second = commit_on(&metadata, None, "metadata2.json", set_property);

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![first], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = commit_table_transaction_in(warehouse_id, vec![second], &mut t)
        .await
        .unwrap_err();
    assert!(
        matches!(err, CommitTableTransactionError::ConcurrentUpdateError(_)),
        "expected ConcurrentUpdateError, got {err:?}"
    );
}

/// The members of the table metadata that are sets of entries with ids: a store returns them in
/// any order. Every other array is ordered, and its order is part of what the table says.
const UNORDERED_MEMBERS: [&str; 8] = [
    "schemas",
    "versions",
    "partition-specs",
    "sort-orders",
    "snapshots",
    "statistics",
    "partition-statistics",
    "encryption-keys",
];

/// `value`, the `member` of the table metadata, with object keys sorted and the unordered members
/// ordered, since maps and sets come back in any order.
pub(crate) fn canonical(member: &str, value: &serde_json::Value) -> String {
    canonical_member(value, Some(member))
}

/// A whole metadata document, as [`canonical`] sorts its members.
pub(crate) fn canonical_document(document: &serde_json::Value) -> String {
    canonical_member(document, None)
}

fn canonical_member(value: &serde_json::Value, member: Option<&str>) -> String {
    match value {
        serde_json::Value::Array(items) => {
            let mut items: Vec<String> = items.iter().map(|i| canonical_member(i, None)).collect();
            if member.is_some_and(|m| UNORDERED_MEMBERS.contains(&m)) {
                items.sort();
            }
            format!("[{}]", items.join(","))
        }
        serde_json::Value::Object(fields) => {
            let sorted: std::collections::BTreeMap<_, _> = fields
                .iter()
                .map(|(k, v)| (k.clone(), canonical_member(v, Some(k))))
                .collect();
            format!("{sorted:?}")
        }
        other => other.to_string(),
    }
}

/// Loads the table of `metadata` and checks that it is what the metadata says.
async fn assert_table_is_stored(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    metadata: &TableMetadata,
    label: &str,
) {
    let mut t = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [TableId::from(metadata.uuid())],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap()
    .remove(0);
    let (stored, committed) = (
        serde_json::to_value(&loaded.table_metadata).unwrap(),
        serde_json::to_value(metadata).unwrap(),
    );
    for (field, value) in committed.as_object().unwrap() {
        assert_eq!(
            canonical(field, &stored[field]),
            canonical(field, value),
            "{label}: {field}"
        );
    }
    // Format version 2 has no field for them, so they are compared on their own.
    let key_ids = |metadata: &TableMetadata| {
        let mut ids: Vec<String> = metadata
            .encryption_keys_iter()
            .map(|key| key.key_id().to_string())
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(
        key_ids(&loaded.table_metadata),
        key_ids(metadata),
        "{label}: encryption keys"
    );
}

/// Commits `change` over `base` and returns the metadata and location the commit stored.
async fn commit_and_load(
    pool: &TestPool,
    warehouse_id: WarehouseId,
    base: &TableMetadata,
    base_location: &Location,
    file_name: &str,
    change: impl FnOnce(TableMetadataBuilder) -> TableMetadataBuilder,
) -> (TableMetadata, Location) {
    let commit = commit_on(base, Some(base_location), file_name, change);
    let (metadata, location) = (
        commit.new_metadata.clone(),
        commit.new_metadata_location.clone(),
    );
    let mut t = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    let committed = commit_table_transaction_in(warehouse_id, vec![commit], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    assert_eq!(
        committed.len(),
        1,
        "{file_name}: tables returned by the commit"
    );
    assert_eq!(
        committed[0].metadata_location.as_ref(),
        Some(&location),
        "{file_name}"
    );

    assert_table_is_stored(pool, warehouse_id, &metadata, file_name).await;
    ((*metadata).clone(), location)
}

/// A commit adds a snapshot, its statistics and partition statistics, a partition spec, a sort
/// order, a schema and an encryption key. A second commit removes them again. After each commit
/// the stored table equals the metadata that was committed.
#[sqlx::test]
async fn test_commit_adds_and_removes_table_components(pool: TestPool) {
    use iceberg::spec::{
        EncryptedKey, PartitionStatisticsFile, SnapshotReference, SnapshotRetention, StatisticsFile,
    };

    migrate(&pool).await;
    let (table_info, base) = setup_table(pool.clone()).await;
    let warehouse_id = table_info.warehouse_id;
    let base_location = table_info.metadata_location.clone().unwrap();

    let second_spec = UnboundPartitionSpec::builder()
        .add_partition_field(
            UnboundPartitionField::builder()
                .source_ids(vec![1])
                .name("x")
                .transform(Transform::Identity)
                .build()
                .unwrap(),
        )
        .unwrap()
        .build();
    let second_order = SortOrder::builder()
        .with_order_id(2)
        .with_sort_field(SortField {
            source_id: 1,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::Last,
        })
        .build(&schema())
        .unwrap();
    let second_schema = Schema::builder()
        .with_schema_id(1)
        .with_fields(vec![
            NestedField::required(1, "x", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::optional(4, "w", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap();
    let key = EncryptedKey::builder()
        .key_id("key-1")
        .encrypted_key_metadata(vec![1_u8, 2, 3])
        .properties(HashMap::from([("k".to_string(), "v".to_string())]))
        .build();

    let (with_components, location) = commit_and_load(
        &pool,
        warehouse_id,
        &base,
        &base_location,
        "adds.json",
        |builder| {
            builder
                .set_branch_snapshot(snapshot_1(), "main")
                .unwrap()
                .add_schema(second_schema.clone())
                .unwrap()
                .add_partition_spec(second_spec.clone())
                .unwrap()
                .add_sort_order(second_order.clone())
                .unwrap()
                .add_encryption_key(key.clone())
                .set_statistics(StatisticsFile {
                    snapshot_id: 1,
                    statistics_path: "s3://bucket/test/location/metadata/stats-1.puffin"
                        .to_string(),
                    file_size_in_bytes: 100,
                    file_footer_size_in_bytes: 10,
                    key_metadata: None,
                    blob_metadata: Vec::new(),
                })
                .set_partition_statistics(PartitionStatisticsFile {
                    snapshot_id: 1,
                    statistics_path: "s3://bucket/test/location/metadata/pstats-1.parquet"
                        .to_string(),
                    file_size_in_bytes: 100,
                })
                .set_ref(
                    "tag-1",
                    SnapshotReference {
                        snapshot_id: 1,
                        retention: SnapshotRetention::Tag {
                            max_ref_age_ms: None,
                        },
                    },
                )
                .unwrap()
        },
    )
    .await;
    assert_eq!(with_components.partition_specs_iter().count(), 2);
    assert_eq!(with_components.sort_orders_iter().count(), 2);
    assert_eq!(with_components.schemas_iter().count(), 2);

    // Make the new components the defaults, so the old ones can go.
    let (defaults, location) = commit_and_load(
        &pool,
        warehouse_id,
        &with_components,
        &location,
        "defaults.json",
        |builder| {
            builder
                .set_current_schema(1)
                .unwrap()
                .set_branch_snapshot(
                    Snapshot::builder()
                        .with_snapshot_id(2)
                        .with_parent_snapshot_id(Some(1))
                        .with_timestamp_ms(chrono::Utc::now().timestamp_millis() + 1)
                        .with_sequence_number(1)
                        .with_schema_id(1)
                        .with_manifest_list("/snap-2.avro")
                        .with_summary(Summary {
                            operation: Operation::Append,
                            additional_properties: HashMap::new(),
                        })
                        .build(),
                    "main",
                )
                .unwrap()
                .set_default_partition_spec(1)
                .unwrap()
                .set_default_sort_order(2)
                .unwrap()
        },
    )
    .await;
    assert_eq!(defaults.default_partition_spec_id(), 1);
    assert_eq!(defaults.default_sort_order_id(), 2);

    // Removes what the first commit added and what the defaults left unused, except the
    // schema that the snapshot still uses.
    let (without_components, location) = commit_and_load(
        &pool,
        warehouse_id,
        &defaults,
        &location,
        "removes-components.json",
        |builder| {
            builder
                .remove_statistics(1)
                .remove_partition_statistics(1)
                .remove_partition_specs(&[0])
                .unwrap()
                .remove_encryption_key("key-1")
                .remove_ref("tag-1")
        },
    )
    .await;
    assert_eq!(without_components.partition_specs_iter().count(), 1);
    assert!(without_components.statistics_iter().next().is_none());
    assert!(
        without_components
            .partition_statistics_iter()
            .next()
            .is_none()
    );
    assert!(without_components.encryption_keys_iter().next().is_none());

    // The first snapshot goes first, then the schema it used.
    let (removed, _) = commit_and_load(
        &pool,
        warehouse_id,
        &without_components,
        &location,
        "removes-snapshot.json",
        |builder| builder.remove_snapshots(&[1]).remove_schemas(&[0]).unwrap(),
    )
    .await;
    assert_eq!(removed.schemas_iter().count(), 1);
    assert_eq!(removed.snapshots().count(), 1);

    // The builder has no way to remove a sort order, so the metadata loses it by its JSON.
    let mut json = serde_json::to_value(&removed).unwrap();
    json["sort-orders"]
        .as_array_mut()
        .unwrap()
        .retain(|order| order["order-id"] != 1);
    let without_order: TableMetadata = serde_json::from_value(json).unwrap();
    assert_eq!(without_order.sort_orders_iter().count(), 1);
    let location =
        Location::from_str(&format!("{TEST_LOCATION}/metadata/removes-order.json")).unwrap();
    let commit = TableCommit {
        diffs: calculate_diffs(&without_order, &removed, 0, 0),
        new_metadata: Arc::new(without_order.clone()),
        new_metadata_location: location,
        previous_metadata_location: Some(
            Location::from_str(&format!("{TEST_LOCATION}/metadata/removes-snapshot.json")).unwrap(),
        ),
        updates: Arc::new(Vec::new()),
    };
    assert_eq!(commit.diffs.removed_sort_orders, vec![1]);
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [TableId::from(without_order.uuid())],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap()
    .remove(0);
    assert_eq!(loaded.table_metadata.sort_orders_iter().count(), 1);
    assert_eq!(loaded.table_metadata.default_sort_order_id(), 2);
}

fn add_snapshot_and_statistics(builder: TableMetadataBuilder) -> TableMetadataBuilder {
    use iceberg::spec::{PartitionStatisticsFile, StatisticsFile};

    builder
        .set_branch_snapshot(snapshot_1(), "main")
        .unwrap()
        .set_statistics(StatisticsFile {
            snapshot_id: 1,
            statistics_path: "s3://bucket/test/location/metadata/stats-1.puffin".to_string(),
            file_size_in_bytes: 100,
            file_footer_size_in_bytes: 10,
            key_metadata: None,
            blob_metadata: Vec::new(),
        })
        .set_partition_statistics(PartitionStatisticsFile {
            snapshot_id: 1,
            statistics_path: "s3://bucket/test/location/metadata/pstats-1.parquet".to_string(),
            file_size_in_bytes: 100,
        })
}

/// Removing the statistics of one table leaves the statistics of the other tables of its
/// warehouse.
#[sqlx::test]
async fn test_removing_statistics_of_one_table_keeps_those_of_another(pool: TestPool) {
    migrate(&pool).await;
    let [(first, first_base), (second, second_base)] =
        create_test_tables(&pool, [true, true]).await;
    let warehouse_id = first.warehouse_id;
    let first_location = first.metadata_location.clone().unwrap();
    let second_location = second.metadata_location.clone().unwrap();

    let (first_with, first_location) = commit_and_load(
        &pool,
        warehouse_id,
        &first_base,
        &first_location,
        "first-adds.json",
        add_snapshot_and_statistics,
    )
    .await;
    let (_, _) = commit_and_load(
        &pool,
        warehouse_id,
        &second_base,
        &second_location,
        "second-adds.json",
        add_snapshot_and_statistics,
    )
    .await;

    let (first_without, _) = commit_and_load(
        &pool,
        warehouse_id,
        &first_with,
        &first_location,
        "first-removes.json",
        |builder| builder.remove_statistics(1).remove_partition_statistics(1),
    )
    .await;
    assert!(first_without.statistics_iter().next().is_none());
    assert!(first_without.partition_statistics_iter().next().is_none());

    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let loaded = load_tables(
        warehouse_id,
        [TableId::from(second_base.uuid())],
        false,
        &LoadTableFilters::default(),
        &mut t,
    )
    .await
    .unwrap()
    .remove(0)
    .table_metadata;
    assert_eq!(loaded.statistics_iter().count(), 1);
    assert_eq!(loaded.partition_statistics_iter().count(), 1);
}

/// A commit that sets the statistics of a snapshot that has some already replaces them: a reload
/// returns the new files.
#[cfg(lakekeeper_test_mariadb)] // Postgres keeps the statistics of the first commit
#[sqlx::test]
async fn test_replacing_the_statistics_of_a_snapshot_is_stored(pool: TestPool) {
    use iceberg::spec::{PartitionStatisticsFile, StatisticsFile};

    migrate(&pool).await;
    let [(table, base), _] = create_test_tables(&pool, [true, true]).await;
    let warehouse_id = table.warehouse_id;
    let location = table.metadata_location.clone().unwrap();

    let (with_stats, location) = commit_and_load(
        &pool,
        warehouse_id,
        &base,
        &location,
        "adds.json",
        add_snapshot_and_statistics,
    )
    .await;
    let (replaced, _) = commit_and_load(
        &pool,
        warehouse_id,
        &with_stats,
        &location,
        "replaces.json",
        |builder| {
            builder
                .set_statistics(StatisticsFile {
                    snapshot_id: 1,
                    statistics_path: "s3://bucket/test/location/metadata/stats-1b.puffin"
                        .to_string(),
                    file_size_in_bytes: 200,
                    file_footer_size_in_bytes: 20,
                    key_metadata: None,
                    blob_metadata: Vec::new(),
                })
                .set_partition_statistics(PartitionStatisticsFile {
                    snapshot_id: 1,
                    statistics_path: "s3://bucket/test/location/metadata/pstats-1b.parquet"
                        .to_string(),
                    file_size_in_bytes: 300,
                })
        },
    )
    .await;

    let statistics: Vec<_> = replaced
        .statistics_iter()
        .map(|s| (s.statistics_path.clone(), s.file_size_in_bytes))
        .collect();
    assert_eq!(
        statistics,
        vec![(
            "s3://bucket/test/location/metadata/stats-1b.puffin".to_string(),
            200
        )]
    );
    let partition_statistics: Vec<_> = replaced
        .partition_statistics_iter()
        .map(|s| (s.statistics_path.clone(), s.file_size_in_bytes))
        .collect();
    assert_eq!(
        partition_statistics,
        vec![(
            "s3://bucket/test/location/metadata/pstats-1b.parquet".to_string(),
            300
        )]
    );
}

/// The first commit of a staged table gives its metadata location to that table only, not to
/// the other tables that have none yet.
#[sqlx::test]
async fn test_a_first_commit_does_not_give_its_location_to_other_staged_tables(pool: TestPool) {
    migrate(&pool).await;
    let [(first, first_base), (second, second_base)] =
        create_test_tables(&pool, [false, false]).await;
    let warehouse_id = first.warehouse_id;

    let commit = commit_on(&first_base, None, "first-1.json", set_property);
    let mut t = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    commit_table_transaction_in(warehouse_id, vec![commit], &mut t)
        .await
        .unwrap();
    t.commit().await.unwrap();

    let [warehouse, tabular, ..] = BIND;
    let location_of = async |metadata: &TableMetadata| -> Option<String> {
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT metadata_location FROM tabular
             WHERE warehouse_id = {warehouse} AND tabular_id = {tabular}"
        )))
        .bind(*warehouse_id)
        .bind(metadata.uuid())
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    assert_eq!(
        location_of(&first_base).await.as_deref(),
        Some("s3://bucket/test/location/metadata/first-1.json")
    );
    assert_eq!(location_of(&second_base).await, None);
    let _ = second;
}

/// Commits to one table of a warehouse, adding and removing properties, encryption keys,
/// statistics and metadata log entries, leave the other tables as they were stored.
#[sqlx::test]
async fn test_commits_to_one_table_leave_the_other_tables_as_stored(pool: TestPool) {
    use iceberg::spec::EncryptedKey;

    migrate(&pool).await;
    let [(first, first_base), (second, second_base)] =
        create_test_tables(&pool, [true, true]).await;
    let warehouse_id = first.warehouse_id;
    let first_location = first.metadata_location.clone().unwrap();
    let second_location = second.metadata_location.clone().unwrap();
    let key = || {
        EncryptedKey::builder()
            .key_id("key-1")
            .encrypted_key_metadata(vec![1_u8, 2, 3])
            .properties(HashMap::new())
            .build()
    };
    let properties = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    };

    // The second table gets properties, a key, a snapshot with statistics and log entries.
    let (second_one, second_location) = commit_and_load(
        &pool,
        warehouse_id,
        &second_base,
        &second_location,
        "second-1.json",
        |builder| {
            add_snapshot_and_statistics(builder)
                .set_properties(properties(&[("keep", "1"), ("drop", "2")]))
                .unwrap()
                .add_encryption_key(key())
        },
    )
    .await;
    let (second_two, second_location) = commit_and_load(
        &pool,
        warehouse_id,
        &second_one,
        &second_location,
        "second-2.json",
        |builder| {
            builder
                .set_properties(properties(&[("more", "3")]))
                .unwrap()
        },
    )
    .await;
    let (second_three, _) = commit_and_load(
        &pool,
        warehouse_id,
        &second_two,
        &second_location,
        "second-3.json",
        |builder| {
            builder
                .set_properties(properties(&[("again", "4")]))
                .unwrap()
        },
    )
    .await;

    // The first table does the same, then removes it all and moves on, so its metadata log
    // is cut short.
    let (first_one, first_location) = commit_and_load(
        &pool,
        warehouse_id,
        &first_base,
        &first_location,
        "first-1.json",
        |builder| {
            add_snapshot_and_statistics(builder)
                .set_properties(properties(&[
                    ("keep", "1"),
                    ("drop", "2"),
                    ("write.metadata.previous-versions-max", "1"),
                ]))
                .unwrap()
                .add_encryption_key(key())
        },
    )
    .await;
    let (first_two, first_location) = commit_and_load(
        &pool,
        warehouse_id,
        &first_one,
        &first_location,
        "first-2.json",
        |builder| {
            builder
                .remove_properties(&["keep".to_string(), "drop".to_string()])
                .unwrap()
                .remove_encryption_key("key-1")
                .remove_statistics(1)
                .remove_partition_statistics(1)
                .set_branch_snapshot(
                    Snapshot::builder()
                        .with_snapshot_id(2)
                        .with_parent_snapshot_id(Some(1))
                        .with_timestamp_ms(chrono::Utc::now().timestamp_millis() + 1)
                        .with_sequence_number(1)
                        .with_schema_id(0)
                        .with_manifest_list("/snap-2.avro")
                        .with_summary(Summary {
                            operation: Operation::Append,
                            additional_properties: HashMap::new(),
                        })
                        .build(),
                    "main",
                )
                .unwrap()
        },
    )
    .await;
    let (_, _) = commit_and_load(
        &pool,
        warehouse_id,
        &first_two,
        &first_location,
        "first-3.json",
        |builder| {
            builder
                .set_properties(properties(&[("last", "5")]))
                .unwrap()
        },
    )
    .await;

    assert_table_is_stored(&pool, warehouse_id, &second_three, "second table").await;
}
