//! A derived record over the shared types: its schema, its rows, and the batches it refuses.

use std::sync::Arc;

use arrow_array::{
    ArrayRef,
    FixedSizeBinaryArray,
    RecordBatch,
    TimestampNanosecondArray,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    TimeUnit,
};
use typed_arrow::{
    AsViewsIterator as _,
    List,
    error::ViewAccessError,
    schema::{
        BuildRows,
        IntoRecordBatch as _,
        RowBuilder as _,
        SchemaMeta as _,
    },
};

use crate::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Timestamp,
        TxHash,
        Word,
        block_hash,
        block_num,
        timestamp,
    },
    weight::{
        self,
        Weight,
    },
};

/// The shared columns, and the nullable form of the types that chains leave out.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
#[schema_metadata(k = "chain", v = "test")]
struct Event {
    block_num: BlockNum,
    block_hash: BlockHash,
    timestamp: Timestamp,
    tx_hash: Option<TxHash>,
    to: Option<Address>,
    sealed_at: Option<Timestamp>,
    replaces: Option<BlockNum>,
    #[metadata(k = "reserved", v = "true")]
    _weight: Weight,
}

#[derive(typed_arrow::Record)]
struct Topics {
    topics: List<Word>,
}

#[derive(Debug, typed_arrow::Record)]
struct At {
    timestamp: Timestamp,
}

#[derive(Debug, typed_arrow::Record)]
struct Hashed {
    block_hash: BlockHash,
}

#[test]
fn schema_with_derived_record_returns_the_shared_fields() {
    //* Given
    let utc = DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()));
    let expected = Schema::new_with_metadata(
        vec![
            Arc::clone(&block_num::FIELD),
            Arc::clone(&block_hash::FIELD),
            Arc::clone(&timestamp::FIELD),
            Arc::new(Field::new("tx_hash", DataType::FixedSizeBinary(32), true)),
            Arc::new(Field::new("to", DataType::FixedSizeBinary(20), true)),
            Arc::new(Field::new("sealed_at", utc, true)),
            Arc::new(Field::new("replaces", DataType::UInt64, true)),
            Arc::clone(&weight::FIELD),
        ],
        [("chain".to_owned(), "test".to_owned())],
    );

    //* When
    let schema = Event::schema();

    //* Then
    assert_eq!(
        *schema, expected,
        "a derived column should be the shared one"
    );
}

#[test]
fn iter_views_with_built_batch_returns_the_rows() {
    //* Given
    let full = Event {
        block_num: BlockNum::new(u64::MAX),
        block_hash: BlockHash::new([0xab; 32]),
        timestamp: Timestamp::from_unix_nanos(1_700_000_000_123_456_789),
        tx_hash: Some(TxHash::new([0xcd; 32])),
        to: Some(Address::new([0xef; 20])),
        sealed_at: Some(Timestamp::from_unix_nanos(i64::MIN)),
        replaces: Some(BlockNum::new(0)),
        _weight: Weight::new(-3),
    };
    let sparse = Event {
        tx_hash: None,
        to: None,
        sealed_at: None,
        replaces: None,
        _weight: Weight::INSERT,
        ..full.clone()
    };
    let rows = vec![full, sparse];
    let batch = build(rows.clone());

    //* When
    let views = batch.iter_views::<Event>();

    //* Then
    let read = views
        .expect("the batch should match the record")
        .map(|view| view.and_then(Event::try_from))
        .collect::<Result<Vec<_>, _>>()
        .expect("every row should be readable");
    assert_eq!(read, rows, "a row should survive the batch unchanged");
}

#[test]
fn into_record_batch_with_no_rows_returns_an_empty_batch() {
    //* Given
    let arrays = Event::new_builders(0).finish();

    //* When
    let batch = arrays.into_record_batch();

    //* Then
    assert_eq!(batch.num_rows(), 0, "no row was added");
    assert_eq!(
        batch.schema(),
        Event::schema(),
        "the schema should be whole"
    );
}

#[test]
fn iter_views_with_list_of_words_returns_the_words() {
    //* Given
    let words = [Word::new([1; 32]), Word::new([2; 32])];
    let batch = build(vec![Topics {
        topics: List::new(words.to_vec()),
    }]);

    //* When
    let views = batch.iter_views::<Topics>();

    //* Then
    let row = views
        .expect("the batch should match the record")
        .next()
        .expect("the batch should have a row")
        .and_then(Topics::try_from)
        .expect("the row should be readable");
    assert_eq!(row.topics.into_inner(), words, "each word should survive");
}

#[test]
fn iter_views_with_other_time_zone_refuses_the_row() {
    //* Given
    // Arrow holds both to be other types than `UTC`, though the first names the same instants.
    let batches = [Some("+00:00"), None].map(|zone| {
        let instants = TimestampNanosecondArray::from(vec![1]).with_timezone_opt(zone);
        batch_of(timestamp::NAME, Arc::new(instants))
    });

    for batch in batches {
        //* When
        let views = batch.iter_views::<At>();

        //* Then
        let error = views
            .expect("the array class is the same")
            .next()
            .expect("the batch should have a row")
            .map(|_| ())
            .expect_err("another time zone should be refused");
        assert!(
            matches!(error, ViewAccessError::TypeMismatch { .. }),
            "expected TypeMismatch, got {error:?}"
        );
    }
}

#[test]
fn iter_views_with_other_width_refuses_the_row() {
    //* Given
    let addresses = FixedSizeBinaryArray::try_from_iter([[7u8; 20]].into_iter())
        .expect("one address should form an array");
    let batch = batch_of(block_hash::NAME, Arc::new(addresses));

    //* When
    let views = batch.iter_views::<Hashed>();

    //* Then
    let error = views
        .expect("the array class is the same")
        .next()
        .expect("the batch should have a row")
        .map(|_| ())
        .expect_err("an address should not be read as a hash");
    assert!(
        matches!(
            error,
            ViewAccessError::TypeMismatch {
                expected: DataType::FixedSizeBinary(32),
                actual: DataType::FixedSizeBinary(20),
                ..
            }
        ),
        "expected TypeMismatch, got {error:?}"
    );
}

#[test]
fn iter_views_with_null_in_required_column_refuses_the_row() {
    //* Given
    let instants = TimestampNanosecondArray::from(vec![None]).with_timezone("UTC");
    let batch = batch_of(timestamp::NAME, Arc::new(instants));

    //* When
    let views = batch.iter_views::<At>();

    //* Then
    let error = views
        .expect("the array class is the same")
        .next()
        .expect("the batch should have a row")
        .map(|_| ())
        .expect_err("a null should not become a value");
    assert!(
        matches!(error, ViewAccessError::UnexpectedNull { index: 0, .. }),
        "expected UnexpectedNull, got {error:?}"
    );
}

fn build<R: BuildRows>(rows: Vec<R>) -> RecordBatch {
    let mut builders = R::new_builders(rows.len());
    builders.append_rows(rows);
    builders.finish().into_record_batch()
}

fn batch_of(name: &str, column: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter([(name, column)]).expect("one column should form a batch")
}
