use std::{
    collections::BTreeMap,
    sync::Arc,
};

use datafusion::arrow::{
    array::{
        Array as _,
        ArrayRef,
        FixedSizeListArray,
        Float64Array,
        Int64Array,
        ListArray,
        MapArray,
        RecordBatch,
        StringArray,
        StructArray,
        cast::AsArray as _,
    },
    buffer::OffsetBuffer,
    compute::cast,
    datatypes::{
        DataType,
        Field,
        Float64Type,
        Int64Type,
    },
    util::display::array_value_to_string,
};
use zoubun_file_store::meta::Seq;
use zoubun_table_zail::{
    Batch,
    Settled,
    Table,
    TableDeclaration,
};

use super::shared::{
    Recording,
    Row,
    append,
    appender,
    at,
    columns,
    open,
    owned,
    parallel,
    query,
    rows,
    transfers,
    transfers_with,
    weighted,
};
use crate::zail::{
    Snapshot,
    Version,
};

const COMMITS: [&[Row]; 3] = [
    &[(103, "alice", 5, 1)],
    &[(104, "bob", 2, 1), (104, "bob", 2, 1)],
    &[
        (104, "bob", 2, -1),
        (104, "bob", 2, -1),
        (104, "carol", 9, 1),
    ],
];

/// A quiet `NaN` with another payload than [`f64::NAN`].
const OTHER_NAN: f64 = f64::from_bits(f64::NAN.to_bits() + 1);

#[tokio::test]
async fn scan_with_a_duplicate_returns_it_once_with_its_weight() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let snapshot = at_version(&table, 3);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t ORDER BY 2").await;

    //* Then
    let batches = result.expect("the query should succeed");
    let expected = owned(&[(103, "alice", 5, 1), (104, "bob", 2, 2)]);
    assert_eq!(rows(&batches), expected);
    for batch in &batches {
        assert_eq!(batch.schema_ref(), table.schema(), "schemas should match");
    }
}

#[tokio::test]
async fn scan_with_a_retraction_returns_only_what_is_left() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let snapshot = at_version(&table, 4);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t ORDER BY 2").await;

    //* Then
    let batches = result.expect("the query should succeed");
    let expected = owned(&[(103, "alice", 5, 1), (104, "carol", 9, 1)]);
    assert_eq!(rows(&batches), expected);
}

#[tokio::test]
async fn scan_with_more_retractions_than_insertions_returns_the_negative_weight() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &[&[(1, "bob", 2, 1)], &[(1, "bob", 2, -3)]]).await;
    let snapshot = at_version(&table, 3);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(&[(1, "bob", 2, -2)]));
}

#[tokio::test]
async fn scan_with_a_limit_returns_a_row_of_the_snapshot() {
    //* Given
    // A limit on the stored rows would end the scan at bob's insertion.
    let backend = Arc::new(Recording::default());
    let commits: [&[Row]; 3] = [
        &[(1, "bob", 2, 1)],
        &[(1, "bob", 2, -1)],
        &[(2, "carol", 9, 1)],
    ];
    let table = transfers_with(&backend, &commits).await;
    let snapshot = at_version(&table, 4);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t LIMIT 1").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(&[(2, "carol", 9, 1)]));
}

#[tokio::test]
async fn scan_with_a_projection_keeps_rows_apart_that_differ_elsewhere() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &[&[(1, "bob", 2, 1), (1, "bob", 3, -1)]]).await;
    let snapshot = at_version(&table, 2);

    //* When
    let result = query(
        snapshot,
        parallel(),
        r#"SELECT "to", _weight FROM t ORDER BY 2"#,
    )
    .await;

    //* Then
    let batches = result.expect("the query should succeed");
    let weights = batches.iter().flat_map(|batch| {
        let weights = batch.column(1).as_primitive::<Int64Type>();
        weights.values().to_vec()
    });
    assert_eq!(
        weights.collect::<Vec<_>>(),
        [-1, 1],
        "neither cancels the other"
    );
}

#[tokio::test]
async fn scan_with_a_filter_on_the_weight_filters_the_sums() {
    //* Given
    let backend = Arc::new(Recording::default());
    let commits: [&[Row]; 2] = [
        &[(1, "alice", 5, 1), (1, "bob", 2, 1), (1, "bob", 2, 1)],
        &[(2, "carol", 9, 3), (2, "carol", 9, -2)],
    ];
    let table = transfers_with(&backend, &commits).await;
    let snapshot = at_version(&table, 3);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t WHERE _weight > 1").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(&[(1, "bob", 2, 2)]));
}

#[tokio::test]
async fn scan_with_a_later_commit_returns_the_same_rows() {
    //* Given
    let backend = Arc::new(Recording::default());
    let declared = transfers();
    let mut writer = appender(&backend, declared.clone()).await;
    append(&mut writer, &declared.schema, vec![columns(COMMITS[1])]).await;
    let table = open(&backend).await;
    let snapshot = Snapshot::try_new(&table, Version::Head).expect("the head should exist");
    append(&mut writer, &declared.schema, vec![columns(COMMITS[2])]).await;

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(&[(104, "bob", 2, 2)]));
}

#[tokio::test]
async fn scan_with_the_settled_version_leaves_out_what_can_be_undone() {
    //* Given
    let backend = Arc::new(Recording::default());
    let declared = transfers();
    let mut writer = appender(&backend, declared.clone()).await;
    let final_rows = RecordBatch::try_new(Arc::clone(&declared.schema), columns(COMMITS[0]))
        .expect("the columns should fit");
    let settled = writer.append(Batch {
        start: at(0),
        end: at(1),
        cut: None,
        rows: vec![final_rows],
        settled: Settled::ThisCommit,
    });
    settled.await.expect("the commit should count");
    append(&mut writer, &declared.schema, vec![columns(COMMITS[1])]).await;
    let table = open(&backend).await;
    let snapshot = Snapshot::try_new(&table, Version::Settled).expect("the version should exist");

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(COMMITS[0]));
}

#[tokio::test]
async fn scan_with_floats_groups_them_by_their_bits() {
    //* Given
    // Each value is there twice, so a row is right only if it has the weight 2.
    let values = [
        Some(0.0),
        Some(-0.0),
        Some(f64::NAN),
        Some(OTHER_NAN),
        None,
        Some(1.5),
    ];
    let twice = || values.iter().chain(&values).copied();
    let column = Arc::new(Float64Array::from_iter(twice()));
    let table = with_column(column).await;
    let snapshot = at_version(&table, 2);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t").await;

    //* Then
    let mut weights = BTreeMap::new();
    for batch in result.expect("the query should succeed") {
        assert_eq!(batch.schema_ref(), table.schema(), "schemas should match");
        let floats = batch.column(0).as_primitive::<Float64Type>();
        let sums = batch.column(1).as_primitive::<Int64Type>();
        for (value, sum) in floats.iter().zip(sums.values()) {
            let earlier = weights.insert(value.map(f64::to_bits), *sum);
            assert_eq!(earlier, None, "{value:?} should be returned once");
        }
    }
    let expected = values.map(|value| (value.map(f64::to_bits), 2));
    assert_eq!(weights, BTreeMap::from(expected));
}

#[tokio::test]
async fn scan_with_floats_in_lists_groups_them_by_their_bits() {
    //* Given
    let values = [0.0, -0.0, f64::NAN, OTHER_NAN];
    let twice: Vec<f64> = values.iter().chain(&values).copied().collect();
    let column = ListArray::new(
        Arc::new(Field::new_list_field(DataType::Float64, true)),
        OffsetBuffer::from_lengths(vec![1; twice.len()]),
        Arc::new(Float64Array::from(twice)),
        None,
    );
    let table = with_column(Arc::new(column)).await;
    let snapshot = at_version(&table, 2);

    //* When
    let result = query(snapshot, parallel(), "SELECT * FROM t").await;

    //* Then
    let mut weights = BTreeMap::new();
    for batch in result.expect("the query should succeed") {
        assert_eq!(batch.schema_ref(), table.schema(), "schemas should match");
        let lists = batch.column(0).as_list::<i32>();
        let sums = batch.column(1).as_primitive::<Int64Type>();
        for (list, sum) in lists.iter().zip(sums.values()) {
            let list = list.expect("no list should be null");
            let value = list.as_primitive::<Float64Type>().value(0);
            let earlier = weights.insert(value.to_bits(), *sum);
            assert_eq!(earlier, None, "{value:?} should be returned once");
        }
    }
    let expected = values.map(|value| (value.to_bits(), 2));
    assert_eq!(weights, BTreeMap::from(expected));
}

#[tokio::test]
async fn scan_with_both_zeros_in_any_type_keeps_the_rows_apart() {
    for zeros in both_zeros() {
        //* Given
        let data_type = zeros.data_type().clone();
        let expected = [(text(&zeros, 0), 1), (text(&zeros, 1), -1)];
        let table = with_weights(zeros, vec![1, -1]).await;
        let snapshot = at_version(&table, 2);

        //* When
        let result = query(snapshot, parallel(), "SELECT * FROM t").await;

        //* Then
        let mut weights = Vec::new();
        for batch in result.expect("the query should succeed") {
            assert_eq!(batch.schema_ref(), table.schema(), "schemas should match");
            let sums = batch.column(1).as_primitive::<Int64Type>().values();
            let sums = sums.iter().enumerate();
            weights.extend(sums.map(|(row, sum)| (text(batch.column(0), row), *sum)));
        }
        weights.sort_by_key(|(_, weight)| -weight);
        assert_eq!(weights, expected, "neither {data_type} cancels the other");
    }
}

/// `-0.0` and `0.0` in each type that holds floats, besides those of the tests above.
fn both_zeros() -> [ArrayRef; 5] {
    let doubles: ArrayRef = Arc::new(Float64Array::from(vec![-0.0, 0.0]));
    let to = |data_type| cast(&doubles, &data_type).expect("zeros should fit every float");
    let field = |name| Arc::new(Field::new(name, DataType::Float64, true));

    let structs = StructArray::from(vec![(field("x"), Arc::clone(&doubles))]);
    let keys: ArrayRef = Arc::new(StringArray::from(vec!["k", "k"]));
    let key = Arc::new(Field::new("key", DataType::Utf8, false));
    let entries = StructArray::from(vec![(key, keys), (field("value"), Arc::clone(&doubles))]);
    let maps = MapArray::new(
        Arc::new(Field::new("entries", entries.data_type().clone(), false)),
        OffsetBuffer::from_lengths([1, 1]),
        entries,
        None,
        false,
    );
    let lists = FixedSizeListArray::new(field("item"), 1, Arc::clone(&doubles), None);
    [
        to(DataType::Float32),
        to(DataType::Float16),
        Arc::new(structs),
        Arc::new(maps),
        Arc::new(lists),
    ]
}

/// A value as text, which shows the sign of a zero in every type.
fn text(values: &ArrayRef, row: usize) -> String {
    array_value_to_string(values, row).expect("the value should have a text form")
}

fn at_version(table: &Table, version: u64) -> Snapshot {
    let version = Version::At(Seq::new(version));
    Snapshot::try_new(table, version).expect("the version should exist")
}

/// A table of one column, whose rows were inserted by one commit.
async fn with_column(values: ArrayRef) -> Table {
    let weights = vec![1; values.len()];
    with_weights(values, weights).await
}

/// A table of one column, whose rows were written by one commit with these weights.
async fn with_weights(values: ArrayRef, weights: Vec<i64>) -> Table {
    let backend = Arc::new(Recording::default());
    let declared = TableDeclaration {
        name: "values".to_owned(),
        schema: weighted(vec![Field::new("value", values.data_type().clone(), true)]),
        stats_columns: Vec::new(),
    };
    let mut writer = appender(&backend, declared.clone()).await;
    let weights = Arc::new(Int64Array::from(weights));
    append(&mut writer, &declared.schema, vec![vec![values, weights]]).await;
    open(&backend).await
}
