use std::sync::Arc;

use datafusion::{
    arrow::datatypes::{
        DataType,
        Field,
    },
    object_store::{
        ObjectStore,
        ObjectStoreExt as _,
        PutPayload,
        path::Path,
    },
};
use futures::TryStreamExt as _;
use zoubun_file_store::meta::Seq;
use zoubun_table_zail::{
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
    owned,
    parallel,
    query,
    rows,
    transfers,
    transfers_with,
    weighted,
};
use crate::zail::{
    Changes,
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

#[tokio::test]
async fn scan_with_every_commit_returns_the_rows_in_the_order_of_the_log() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let changes = Changes::try_new(&table, FIRST, Version::Head).expect("the head should exist");

    //* When
    let result = query(changes, parallel(), "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(&COMMITS.concat()));
    for batch in &batches {
        assert_eq!(batch.schema_ref(), table.schema(), "schemas should match");
    }
}

#[tokio::test]
async fn scan_with_files_that_can_be_split_returns_the_rows_in_the_order_of_the_log() {
    //* Given
    let backend = Arc::new(Recording::default());
    let commits: Vec<Vec<Row>> = (0..20)
        .map(|block| (0..50).map(|amount| (block, "bob", amount, 1)).collect())
        .collect();
    let commits: Vec<&[Row]> = commits.iter().map(Vec::as_slice).collect();
    let table = transfers_with(&backend, &commits).await;
    let changes = Changes::try_new(&table, FIRST, Version::Head).expect("the head should exist");
    // By default only files of several megabytes are split.
    let mut config = parallel();
    config.options_mut().optimizer.repartition_file_min_size = 0;

    //* When
    let result = query(changes, config, "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(&commits.concat()));
}

#[tokio::test]
async fn scan_with_a_range_excludes_its_start_and_includes_its_end() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS).await;
    let to = Version::At(Seq::new(3));
    let changes = Changes::try_new(&table, Seq::new(2), to).expect("the versions should exist");

    //* When
    let result = query(changes, parallel(), "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(COMMITS[1]));
}

#[tokio::test]
async fn scan_with_a_later_commit_returns_the_same_rows() {
    //* Given
    let backend = Arc::new(Recording::default());
    let declared = transfers();
    let mut writer = appender(&backend, declared.clone()).await;
    append(&mut writer, &declared.schema, vec![columns(COMMITS[0])]).await;
    let table = open(&backend).await;
    let changes = Changes::try_new(&table, FIRST, Version::Head).expect("the head should exist");
    append(&mut writer, &declared.schema, vec![columns(COMMITS[1])]).await;

    //* When
    let result = query(changes, parallel(), "SELECT * FROM t").await;

    //* Then
    let batches = result.expect("the query should succeed");
    assert_eq!(rows(&batches), owned(COMMITS[0]));
}

#[tokio::test]
async fn scan_with_a_file_of_another_size_fails_with_both_sizes() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS[..1]).await;
    let (location, mut content) = only_file(&backend).await;
    let recorded = content.len();
    content.push(0);
    let replaced = backend.put(&location, PutPayload::from(content)).await;
    replaced.expect("the file should be replaced");
    let changes = Changes::try_new(&table, FIRST, Version::Head).expect("the head should exist");

    //* When
    let result = query(changes, parallel(), "SELECT * FROM t").await;

    //* Then
    let message = result.expect_err("the query should fail").to_string();
    let expected = format!("The commit records {recorded} bytes for the file");
    assert!(message.contains(&expected), "{message}");
    let actual = format!("and it has {}", recorded + 1);
    assert!(message.contains(&actual), "{message}");
}

#[tokio::test]
async fn scan_with_a_file_of_another_schema_fails_with_both_schemas() {
    //* Given
    let backend = Arc::new(Recording::default());
    let table = transfers_with(&backend, &COMMITS[..1]).await;
    let (location, content) = only_file(&backend).await;
    // A name of the same length, so that the file has the size that the commit records.
    let other = TableDeclaration {
        schema: weighted(vec![
            Field::new("block", DataType::UInt64, false),
            Field::new("by", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
        ]),
        ..transfers()
    };
    let elsewhere = Arc::new(Recording::default());
    let mut writer = appender(&elsewhere, other.clone()).await;
    append(&mut writer, &other.schema, vec![columns(COMMITS[0])]).await;
    let (_, replacement) = only_file(&elsewhere).await;
    assert_eq!(replacement.len(), content.len(), "only the name may differ");
    let replaced = backend.put(&location, PutPayload::from(replacement)).await;
    replaced.expect("the file should be replaced");
    let changes = Changes::try_new(&table, FIRST, Version::Head).expect("the head should exist");

    //* When
    let result = query(changes, parallel(), "SELECT * FROM t").await;

    //* Then
    let message = result.expect_err("the query should fail").to_string();
    assert!(message.contains("The table has the schema"), "{message}");
    assert!(message.contains("\"to\""), "{message}");
    assert!(message.contains("\"by\""), "{message}");
}

async fn only_file(backend: &Recording) -> (Path, Vec<u8>) {
    let objects: Vec<_> = backend
        .list(None)
        .map_ok(|object| object.location)
        .try_filter(|location| std::future::ready(location.as_ref().ends_with(".parquet")))
        .try_collect()
        .await
        .expect("the objects should be listed");
    let [location] = objects.as_slice() else {
        panic!("one file should exist: {objects:?}");
    };
    let content = backend.get(location).await.expect("the file should exist");
    let content = content.bytes().await.expect("the file should be readable");
    (location.clone(), content.to_vec())
}
