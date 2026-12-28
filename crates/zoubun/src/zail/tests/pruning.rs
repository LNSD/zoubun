use std::{
    collections::BTreeSet,
    sync::Arc,
};

use datafusion::{
    arrow::{
        array::{
            Float64Array,
            Int64Array,
            RecordBatch,
            cast::AsArray as _,
        },
        compute::cast,
        datatypes::{
            DataType,
            Field,
            Float64Type,
            Int64Type,
            TimeUnit,
        },
        util::pretty::pretty_format_batches,
    },
    prelude::SessionConfig,
};
use zoubun_table_zail::{
    Table,
    TableDeclaration,
    entry::FIRST,
};

use super::shared::{
    Recording,
    Row,
    append,
    appender,
    columns,
    open,
    parallel,
    query,
    rows,
    transfers,
    transfers_with,
    weighted,
};
use crate::zail::{
    Changes,
    Snapshot,
    Version,
};

/// Bounds of `block`: 1 to 3, 3 to 5, 6 to 8 and 3.
const COMMITS: [&[Row]; 4] = [
    &[(1, "alice", 5, 1), (3, "bob", 2, 1)],
    &[(3, "carol", 7, 1), (5, "alice", 1, 1)],
    &[(6, "bob", 4, 1), (8, "carol", 2, 1)],
    &[(3, "bob", 2, -1)],
];

/// The literal has the narrowest type, so the column is compared without a cast in every type.
const ABOVE_TWO: &str = "value > CAST(2.0 AS REAL)";

const UNITS: [TimeUnit; 4] = [
    TimeUnit::Second,
    TimeUnit::Millisecond,
    TimeUnit::Microsecond,
    TimeUnit::Nanosecond,
];

const FILTERED: &str = "SELECT * FROM t WHERE block = 3 ORDER BY 1, 2, 3, 4";

#[tokio::test]
async fn scan_of_changes_with_a_filter_reads_only_files_whose_bounds_overlap() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    backend.take();
    let expected = rows(
        &query(changes(&table), unpruned(), FILTERED)
            .await
            .expect("the query without pruning should succeed"),
    );
    assert_eq!(files_read(&backend), 4, "without pruning all are read");

    //* When
    let result = query(changes(&table), parallel(), FILTERED).await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), expected);
    assert_eq!(expected.len(), 3);
    assert_eq!(files_read(&backend), 3);
}

#[tokio::test]
async fn scan_of_a_snapshot_with_a_filter_reads_only_files_whose_bounds_overlap() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    backend.take();
    let expected = rows(
        &query(snapshot(&table), unpruned(), FILTERED)
            .await
            .expect("the query without pruning should succeed"),
    );
    assert_eq!(files_read(&backend), 4, "without pruning all are read");

    //* When
    let result = query(snapshot(&table), parallel(), FILTERED).await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), expected);
    assert_eq!(expected.len(), 1, "bob's transfer was retracted");
    assert_eq!(files_read(&backend), 3);
}

#[tokio::test]
async fn scan_with_a_filter_on_a_column_without_bounds_reads_every_file() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let sql = "SELECT * FROM t WHERE amount = 4";
    backend.take();

    //* When
    let result = query(changes(&table), parallel(), sql).await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), [(6, "bob".to_owned(), 4, 1)]);
    assert_eq!(files_read(&backend), 4);
}

#[tokio::test]
async fn scan_with_files_without_bounds_reads_every_file() {
    //* Given
    let backend = Arc::new(Recording::default());
    let declared = TableDeclaration {
        stats_columns: Vec::new(),
        ..transfers()
    };
    let mut writer = appender(&backend, declared.clone()).await;
    for commit in COMMITS {
        append(&mut writer, &declared.schema, vec![columns(commit)]).await;
    }
    let table = open(&backend).await;
    backend.take();

    //* When
    let result = query(changes(&table), parallel(), FILTERED).await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches).len(), 3);
    assert_eq!(files_read(&backend), 4);
}

#[tokio::test]
async fn scan_with_a_filter_that_no_file_matches_returns_no_rows() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let sql = "SELECT * FROM t WHERE block > 8";
    backend.take();

    //* When
    let result = query(snapshot(&table), parallel(), sql).await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), []);
    assert_eq!(files_read(&backend), 0);
}

#[tokio::test]
async fn scan_with_a_filter_on_a_subquery_returns_the_matching_rows() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let sql = "SELECT * FROM t WHERE block = (SELECT max(block) FROM t)";

    //* When
    let result = query(changes(&table), parallel(), sql).await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), [(8, "carol".to_owned(), 2, 1)]);
}

#[tokio::test]
async fn scan_of_a_snapshot_with_a_filter_on_floats_reads_every_row_that_is_nan() {
    for data_type in [DataType::Float64, DataType::Float32] {
        //* Given
        let table = nan_beside_other_values(&data_type).await;
        let sql = format!("SELECT * FROM t WHERE {ABOVE_TWO}");

        //* When
        let result = query(snapshot(&table), parallel(), &sql).await;

        //* Then
        let batches = result.expect("the query should succeed");
        let expected = [("5".to_owned(), 1)];
        assert_eq!(floats(&batches), expected, "{data_type} NaN was retracted");
    }
}

#[tokio::test]
async fn scan_of_changes_with_a_filter_on_floats_reads_every_row_that_is_nan() {
    for data_type in [DataType::Float64, DataType::Float32] {
        //* Given
        let table = nan_beside_other_values(&data_type).await;
        let sql = format!("SELECT * FROM t WHERE {ABOVE_TWO} ORDER BY 1, 2");

        //* When
        let result = query(changes(&table), parallel(), &sql).await;

        //* Then
        let batches = result.expect("the query should succeed");
        let expected = [("5", 1), ("NaN", -1), ("NaN", 1)];
        assert_eq!(
            floats(&batches),
            expected.map(|(value, weight)| (value.to_owned(), weight)),
            "every {data_type} NaN should be read"
        );
    }
}

#[tokio::test]
async fn scan_with_a_limit_after_a_sort_by_floats_reads_every_row_that_is_nan() {
    //* Given
    // The sort tells the scan which values can no longer be among the first ones.
    let table = nan_beside_other_values(&DataType::Float64).await;
    let config = parallel().with_target_partitions(1);
    let sql = "SELECT * FROM t ORDER BY value DESC, _weight LIMIT 2";

    //* When
    let result = query(changes(&table), config, sql).await;

    //* Then
    let batches = result.expect("the query should succeed");
    let expected = [("NaN", -1), ("NaN", 1)];
    assert_eq!(
        floats(&batches),
        expected.map(|(value, weight)| (value.to_owned(), weight))
    );
}

#[tokio::test]
async fn scan_with_a_filter_on_a_timestamp_reads_only_the_file_that_has_it() {
    for unit in UNITS {
        //* Given
        let backend = Arc::new(Recording::default());
        let table = timestamps(&backend, unit).await;
        let data_type = DataType::Timestamp(unit, None);
        let wanted = 100 * per_second(unit);
        let sql = format!("SELECT * FROM t WHERE ts = arrow_cast({wanted}, '{data_type}')");
        backend.take();

        //* When
        let result = query(changes(&table), parallel(), &sql).await;

        //* Then
        let batches = result.expect("the query should succeed");
        assert_eq!(instants(&batches), [Some(wanted)], "{data_type}");
        assert_eq!(files_read(&backend), 1, "{data_type}");
    }
}

#[tokio::test]
async fn scan_with_a_filter_for_null_reads_only_the_file_that_has_one() {
    for unit in UNITS {
        //* Given
        let backend = Arc::new(Recording::default());
        let table = timestamps(&backend, unit).await;
        let sql = "SELECT * FROM t WHERE ts IS NULL";
        backend.take();

        //* When
        let result = query(changes(&table), parallel(), sql).await;

        //* Then
        let batches = result.expect("the query should succeed");
        assert_eq!(instants(&batches), [None], "{unit:?}");
        assert_eq!(files_read(&backend), 1, "{unit:?}");
    }
}

#[tokio::test]
async fn scan_with_a_float_column_beside_the_filter_skips_row_groups() {
    //* Given
    // Commits have no bounds here, so only the footers can tell which file has the value.
    let backend = Arc::new(Recording::default());
    let declared = TableDeclaration {
        name: "prices".to_owned(),
        schema: weighted(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("price", DataType::Float64, false),
        ]),
        stats_columns: Vec::new(),
    };
    let mut writer = appender(&backend, declared.clone()).await;
    for k in 0..4 {
        let k = Arc::new(Int64Array::from(vec![k]));
        let price = Arc::new(Float64Array::from(vec![1.0]));
        let weight = Arc::new(Int64Array::from(vec![1]));
        append(&mut writer, &declared.schema, vec![vec![k, price, weight]]).await;
    }
    let table = open(&backend).await;
    let sql = "EXPLAIN ANALYZE SELECT * FROM t WHERE k = 2";

    //* When
    let result = query(changes(&table), parallel(), sql).await;

    //* Then
    let plan = pretty_format_batches(&result.expect("the query should succeed"))
        .expect("the plan should have a text form")
        .to_string();
    assert!(
        plan.contains("row_groups_pruned_statistics=4 total → 1 matched"),
        "three of four row groups should be skipped: {plan}"
    );
}

/// 100 seconds and a null in one file, 200 and 300 seconds in another, with bounds.
async fn timestamps(backend: &Arc<Recording>, unit: TimeUnit) -> Table {
    let data_type = DataType::Timestamp(unit, None);
    let declared = TableDeclaration {
        name: "instants".to_owned(),
        schema: weighted(vec![Field::new("ts", data_type.clone(), true)]),
        stats_columns: vec!["ts".to_owned()],
    };
    let mut writer = appender(backend, declared.clone()).await;
    for seconds in [[Some(100), None], [Some(200), Some(300)]] {
        let values = seconds.map(|seconds| Some(seconds? * per_second(unit)));
        let values = Int64Array::from(values.to_vec());
        let values = cast(&values, &data_type).expect("an integer should be a timestamp");
        let weights = Arc::new(Int64Array::from(vec![1, 1]));
        append(&mut writer, &declared.schema, vec![vec![values, weights]]).await;
    }
    open(backend).await
}

fn per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// The rows of [`timestamps`], in their unit.
fn instants(batches: &[RecordBatch]) -> Vec<Option<i64>> {
    let values = batches.iter().flat_map(|batch| {
        let values = cast(batch.column(0), &DataType::Int64).expect("a timestamp is an integer");
        values
            .as_primitive::<Int64Type>()
            .iter()
            .collect::<Vec<_>>()
    });
    values.collect()
}

/// Inserts `NaN` beside a low value, and retracts it beside a high one. The bounds in the footers
/// are 1 and 5: they leave `NaN` out, which is above every number in a filter and in a sort.
async fn nan_beside_other_values(data_type: &DataType) -> Table {
    let backend = Arc::new(Recording::default());
    let declared = TableDeclaration {
        name: "values".to_owned(),
        schema: weighted(vec![Field::new("value", data_type.clone(), true)]),
        stats_columns: Vec::new(),
    };
    let mut writer = appender(&backend, declared.clone()).await;
    for (values, weights) in [([f64::NAN, 5.0], [-1, 1]), ([f64::NAN, 1.0], [1, 1])] {
        let values = Float64Array::from(values.to_vec());
        let values = cast(&values, data_type).expect("the values should fit every float");
        let weights = Arc::new(Int64Array::from(weights.to_vec()));
        append(&mut writer, &declared.schema, vec![vec![values, weights]]).await;
    }
    open(&backend).await
}

/// The rows of [`nan_beside_other_values`]. The values are text, because `NaN` is not equal to itself.
fn floats(batches: &[RecordBatch]) -> Vec<(String, i64)> {
    let rows = batches.iter().flat_map(|batch| {
        let values = cast(batch.column(0), &DataType::Float64).expect("a double holds any float");
        let values = values.as_primitive::<Float64Type>().values().to_vec();
        let weights = batch.column(1).as_primitive::<Int64Type>().values();
        let rows = values.into_iter().zip(weights);
        rows.map(|(value, weight)| (value.to_string(), *weight))
            .collect::<Vec<_>>()
    });
    rows.collect()
}

fn changes(table: &Table) -> Changes {
    Changes::try_new(table, FIRST, Version::Head).expect("the head should exist")
}

fn snapshot(table: &Table) -> Snapshot {
    Snapshot::try_new(table, Version::Head).expect("the head should exist")
}

fn unpruned() -> SessionConfig {
    let mut config = parallel().with_parquet_pruning(false);
    config.options_mut().execution.parquet.enable_page_index = false;
    config
}

/// How many files were read since the last time.
fn files_read(backend: &Recording) -> usize {
    let calls = backend.take().into_iter();
    let files = calls.filter(|location| location.ends_with(".parquet"));
    files.collect::<BTreeSet<_>>().len()
}
