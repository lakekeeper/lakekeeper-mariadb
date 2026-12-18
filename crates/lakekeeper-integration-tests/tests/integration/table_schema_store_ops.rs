//! The schemas of a table are stored as normalized field rows: loading assembles them, and
//! removing a schema frees the field identities that no other schema references.

use std::sync::Arc;

use iceberg::spec::{
    ListType, MapType, NestedField, NestedFieldRef, PrimitiveType, Schema, StructType, Type,
};
use lakekeeper::{
    WarehouseId,
    api::iceberg::v1::tables::LoadTableFilters,
    service::{TableCommit, TableId, WriteTransaction},
};
use lakekeeper_integration_tests::{
    BIND, Backend, TestPool, commit_table_transaction_in, create_table_with_schema,
    initialize_warehouse, load_tables, migrate, test_state,
};

use crate::table_commit_store_ops::commit_on;

/// Two required primitive columns; field 1 is the identifier.
fn two_col() -> Schema {
    Schema::builder()
        .with_schema_id(0)
        .with_identifier_field_ids(vec![1])
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Int)).into(),
            NestedField::required(2, "name", Type::Primitive(PrimitiveType::String)).into(),
        ])
        .build()
        .unwrap()
}

/// A schema with a struct, a list, a map, a decimal, a uuid, an identifier field and a column
/// with an `initial_default`.
fn nested_corpus_schema() -> Schema {
    let address_struct = Type::Struct(StructType::new(vec![
        NestedField::required(3, "street", Type::Primitive(PrimitiveType::String)).into(),
        NestedField::optional(4, "city", Type::Primitive(PrimitiveType::String)).into(),
    ]));
    let tag_list = Type::List(ListType::new(
        NestedField::list_element(6, Type::Primitive(PrimitiveType::String), true).into(),
    ));
    let props_map = Type::Map(MapType::new(
        NestedField::map_key_element(8, Type::Primitive(PrimitiveType::String)).into(),
        NestedField::map_value_element(9, Type::Primitive(PrimitiveType::Long), false).into(),
    ));
    let count_with_default =
        NestedField::required(10, "count", Type::Primitive(PrimitiveType::Int))
            .with_initial_default(iceberg::spec::Literal::Primitive(
                iceberg::spec::PrimitiveLiteral::Int(7),
            ));

    Schema::builder()
        .with_schema_id(0)
        .with_identifier_field_ids(vec![1])
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "address", address_struct).into(),
            NestedField::required(5, "tags", tag_list).into(),
            NestedField::required(7, "props", props_map).into(),
            NestedField::required(
                11,
                "amount",
                Type::Primitive(PrimitiveType::Decimal {
                    precision: 10,
                    scale: 2,
                }),
            )
            .into(),
            NestedField::required(12, "uid", Type::Primitive(PrimitiveType::Uuid)).into(),
            Arc::new(count_with_default),
        ])
        .build()
        .unwrap()
}

/// `s0` with one more column `extra`, as schema `s0.schema_id() + 1`.
fn with_extra_column(s0: &Schema) -> Schema {
    let mut fields: Vec<NestedFieldRef> = s0.as_struct().fields().to_vec();
    let next_id = fields.iter().map(|f| f.id).max().unwrap() + 1;
    fields.push(NestedField::optional(next_id, "age", Type::Primitive(PrimitiveType::Int)).into());
    Schema::builder()
        .with_schema_id(s0.schema_id() + 1)
        .with_identifier_field_ids(s0.identifier_field_ids().collect::<Vec<_>>())
        .with_fields(fields)
        .build()
        .unwrap()
}

/// Rows of `table` for one warehouse and table.
async fn row_count(pool: &TestPool, table: &str, wh: WarehouseId, table_id: TableId) -> i64 {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM {table} WHERE warehouse_id = {} AND tabular_id = {}",
        BIND[0], BIND[1]
    )))
    .bind(*wh)
    .bind(*table_id)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn load(
    pool: &TestPool,
    wh: WarehouseId,
    table_id: TableId,
) -> lakekeeper::service::LoadTableResponse {
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    let mut loaded = load_tables(
        wh,
        vec![table_id],
        false,
        &LoadTableFilters::default(),
        &mut transaction,
    )
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    loaded.pop().unwrap()
}

/// Commits the change `change` makes to the table as it is stored.
async fn commit_change(
    pool: &TestPool,
    wh: WarehouseId,
    table_id: TableId,
    file_name: &str,
    change: impl FnOnce(iceberg::spec::TableMetadataBuilder) -> iceberg::spec::TableMetadataBuilder,
) {
    let loaded = load(pool, wh, table_id).await;
    let commit: TableCommit = commit_on(
        &loaded.table_metadata,
        Some(&loaded.metadata_location.clone().unwrap()),
        file_name,
        change,
    );
    let mut transaction = WriteTransaction::<Backend>::begin(test_state(pool))
        .await
        .unwrap();
    commit_table_transaction_in(wh, vec![commit], &mut transaction)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
}

#[sqlx::test]
async fn load_returns_assembled_nested_schema(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, persisted) =
        create_table_with_schema(state.clone(), wh, nested_corpus_schema()).await;

    let loaded = load(&pool, wh, table_id).await;

    assert_eq!(loaded.table_metadata.current_schema().as_ref(), &persisted);
}

#[sqlx::test]
async fn load_returns_all_schema_versions(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, s0) = create_table_with_schema(state.clone(), wh, two_col()).await;
    let s1 = with_extra_column(&s0);

    commit_change(&pool, wh, table_id, "add-schema.json", |builder| {
        builder.add_schema(s1.clone()).unwrap()
    })
    .await;

    let md = load(&pool, wh, table_id).await.table_metadata;
    assert_eq!(md.schemas_iter().count(), 2);
    assert!(md.schema_by_id(s0.schema_id()).is_some());
    assert_eq!(md.schema_by_id(s1.schema_id()).unwrap().as_ref(), &s1);
}

/// A retained non-current schema without columns keeps its anchor row and loads again.
#[sqlx::test]
async fn empty_non_current_schema_reloads_present(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, s0) = create_table_with_schema(state.clone(), wh, two_col()).await;
    let empty = Schema::builder()
        .with_schema_id(s0.schema_id() + 1)
        .build()
        .unwrap();

    commit_change(&pool, wh, table_id, "add-empty-schema.json", |builder| {
        builder.add_schema(empty.clone()).unwrap()
    })
    .await;

    let md = load(&pool, wh, table_id).await.table_metadata;
    assert_eq!(md.schemas_iter().count(), 2);
    let empty_loaded = md
        .schema_by_id(empty.schema_id())
        .expect("an empty non-current schema must reload, not vanish");
    assert!(empty_loaded.as_struct().fields().is_empty());
}

/// A current schema that lost its field rows fails to load rather than loading empty.
#[sqlx::test]
async fn empty_current_schema_fails_loud(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, s0) = create_table_with_schema(state.clone(), wh, two_col()).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM schema_field WHERE warehouse_id = {} AND tabular_id = {} AND schema_id = {}",
        BIND[0], BIND[1], BIND[2]
    )))
    .bind(*wh)
    .bind(*table_id)
    .bind(s0.schema_id())
    .execute(&pool)
    .await
    .unwrap();

    let mut transaction = WriteTransaction::<Backend>::begin(test_state(&pool))
        .await
        .unwrap();
    let err = load_tables(
        wh,
        vec![table_id],
        false,
        &LoadTableFilters::default(),
        &mut transaction,
    )
    .await
    .expect_err("a current schema with no field rows must fail to load");

    assert!(
        format!("{err:?}").contains("has no fields"),
        "expected a 'current schema has no fields' error, got: {err:?}"
    );
}

/// Removing a schema frees the identities no remaining schema references.
#[sqlx::test]
async fn gc_reaps_identity_when_last_schema_referencing_it_is_removed(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, s0) = create_table_with_schema(state.clone(), wh, two_col()).await;
    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 2);
    assert_eq!(row_count(&pool, "schema_field", wh, table_id).await, 2);

    // A second schema with other fields, made current so the first can go.
    let s1 = Schema::builder()
        .with_schema_id(s0.schema_id() + 1)
        .with_fields(vec![
            NestedField::optional(3, "city", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::optional(4, "zip", Type::Primitive(PrimitiveType::Int)).into(),
        ])
        .build()
        .unwrap();
    commit_change(&pool, wh, table_id, "second-schema.json", |builder| {
        builder
            .add_schema(s1.clone())
            .unwrap()
            .set_current_schema(s1.schema_id())
            .unwrap()
    })
    .await;
    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 4);

    commit_change(&pool, wh, table_id, "remove-first-schema.json", |builder| {
        builder.remove_schemas(&[s0.schema_id()]).unwrap()
    })
    .await;

    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 2);
    assert_eq!(row_count(&pool, "schema_field", wh, table_id).await, 2);
}

/// An identity that another schema still references stays after one schema is removed.
#[sqlx::test]
async fn gc_keeps_identity_referenced_by_another_schema(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, s0) = create_table_with_schema(state.clone(), wh, two_col()).await;
    let s1 = with_extra_column(&s0);

    commit_change(&pool, wh, table_id, "second-schema.json", |builder| {
        builder
            .add_schema(s1.clone())
            .unwrap()
            .set_current_schema(s1.schema_id())
            .unwrap()
    })
    .await;
    // id, name and age: three identities once both schemas exist.
    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 3);

    // s1 still references id and name, so the identities stay.
    commit_change(&pool, wh, table_id, "remove-first-schema.json", |builder| {
        builder.remove_schemas(&[s0.schema_id()]).unwrap()
    })
    .await;
    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 3);
}

#[sqlx::test]
async fn gc_whole_table_drop_cascades(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, _) = create_table_with_schema(state.clone(), wh, two_col()).await;
    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 2);

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DELETE FROM tabular WHERE warehouse_id = {} AND tabular_id = {}",
        BIND[0], BIND[1]
    )))
    .bind(*wh)
    .bind(*table_id)
    .execute(&pool)
    .await
    .unwrap();

    assert_eq!(row_count(&pool, "schema_field", wh, table_id).await, 0);
    assert_eq!(row_count(&pool, "tabular_field", wh, table_id).await, 0);
}

/// A field row needs the identity row it belongs to.
#[sqlx::test]
async fn schema_field_requires_tabular_field_anchor(pool: TestPool) {
    migrate(&pool).await;
    let state = test_state(&pool);
    let (_, wh) = initialize_warehouse(state.clone(), None, None, None, true).await;
    let (table_id, _) = create_table_with_schema(state.clone(), wh, two_col()).await;

    // Field 9999 has no anchor; the table and the schema id are valid and the pair
    // (schema 0, field 9999) is free, so only the anchor can refuse the row.
    let err = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO schema_field
            (warehouse_id, tabular_id, schema_id, field_id, ordinal, name, required,
             type_kind, is_identifier)
         VALUES ({}, {}, 0, 9999, 0, 'ghost', false, 'int', false)",
        BIND[0], BIND[1]
    )))
    .bind(*wh)
    .bind(*table_id)
    .execute(&pool)
    .await
    .expect_err("a field row without an identity row must be refused");

    assert!(
        err.as_database_error()
            .expect("a database error")
            .is_foreign_key_violation(),
        "expected a foreign key violation, got: {err:?}"
    );
}
