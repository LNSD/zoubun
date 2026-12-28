//! Rows of each table through a batch and back.

use arrow_array::RecordBatch;
use zoubun_schema::typed_arrow::{
    AsViewsIterator as _,
    error::ViewAccessError,
    schema::SchemaMeta as _,
};

use super::fixtures;
use crate::records::{
    Block,
    Log,
    Transaction,
    to_batch,
};

#[test]
fn to_batch_with_blocks_keeps_every_value() {
    //* Given
    let rows = fixtures::blocks();

    //* When
    let batch = to_batch(rows.clone());

    //* Then
    assert_eq!(batch.schema(), Block::schema(), "the schema is the table's");
    assert_eq!(read_blocks(&batch), rows, "each row should be unchanged");
}

#[test]
fn to_batch_with_transactions_keeps_every_value() {
    //* Given
    let rows = fixtures::transactions();

    //* When
    let batch = to_batch(rows.clone());

    //* Then
    assert_eq!(
        batch.schema(),
        Transaction::schema(),
        "the schema is the table's"
    );
    assert_eq!(
        read_transactions(&batch),
        rows,
        "each row should be unchanged"
    );
}

#[test]
fn to_batch_with_logs_keeps_every_value() {
    //* Given
    let rows = fixtures::logs();

    //* When
    let batch = to_batch(rows.clone());

    //* Then
    assert_eq!(batch.schema(), Log::schema(), "the schema is the table's");
    assert_eq!(read_logs(&batch), rows, "each row should be unchanged");
}

#[test]
fn to_batch_with_no_blocks_returns_an_empty_batch() {
    //* Given
    let rows = Vec::<Block>::new();

    //* When
    let batch = to_batch(rows);

    //* Then
    assert_eq!(batch.num_rows(), 0, "no row was given");
    assert_eq!(batch.schema(), Block::schema(), "the schema is whole");
}

#[test]
fn to_batch_with_no_transactions_returns_an_empty_batch() {
    //* Given
    let rows = Vec::<Transaction>::new();

    //* When
    let batch = to_batch(rows);

    //* Then
    assert_eq!(batch.num_rows(), 0, "no row was given");
    assert_eq!(batch.schema(), Transaction::schema(), "the schema is whole");
}

#[test]
fn to_batch_with_no_logs_returns_an_empty_batch() {
    //* Given
    let rows = Vec::<Log>::new();

    //* When
    let batch = to_batch(rows);

    //* Then
    assert_eq!(batch.num_rows(), 0, "no row was given");
    assert_eq!(batch.schema(), Log::schema(), "the schema is whole");
}

fn read_blocks(batch: &RecordBatch) -> Vec<Block> {
    batch
        .iter_views::<Block>()
        .expect("the batch should match the record")
        .map(|view| view.and_then(Block::try_from))
        .collect::<Result<_, ViewAccessError>>()
        .expect("every row should be readable")
}

fn read_transactions(batch: &RecordBatch) -> Vec<Transaction> {
    batch
        .iter_views::<Transaction>()
        .expect("the batch should match the record")
        .map(|view| view.and_then(Transaction::try_from))
        .collect::<Result<_, ViewAccessError>>()
        .expect("every row should be readable")
}

fn read_logs(batch: &RecordBatch) -> Vec<Log> {
    batch
        .iter_views::<Log>()
        .expect("the batch should match the record")
        .map(|view| view.and_then(Log::try_from))
        .collect::<Result<_, ViewAccessError>>()
        .expect("every row should be readable")
}
