//! The schema of each table, written out by hand.
//!
//! Names and types are literals on purpose. Taken from the shared crate, they would follow a change
//! there, and files that are already stored would not.

use arrow_schema::{
    DataType,
    Field,
    Schema,
    TimeUnit,
};
use zoubun_schema::typed_arrow::schema::SchemaMeta as _;

use crate::records::{
    Block,
    Log,
    Transaction,
};

const HASH: DataType = DataType::FixedSizeBinary(32);
const WORD: DataType = DataType::FixedSizeBinary(32);
const ADDRESS: DataType = DataType::FixedSizeBinary(20);
const QUANTITY: DataType = DataType::Decimal128(38, 0);

#[test]
fn schema_with_block_returns_the_blocks_table() {
    //* Given
    let expected = Schema::new(vec![
        Field::new("block_num", DataType::UInt64, false),
        Field::new("timestamp", utc_nanos(), false),
        Field::new("hash", HASH, false),
        Field::new("parent_hash", HASH, false),
        Field::new("ommers_hash", HASH, false),
        Field::new("miner", ADDRESS, false),
        Field::new("state_root", HASH, false),
        Field::new("transactions_root", HASH, false),
        Field::new("receipt_root", HASH, false),
        Field::new("logs_bloom", DataType::Binary, false),
        Field::new("difficulty", QUANTITY, false),
        Field::new("total_difficulty", QUANTITY, true),
        Field::new("gas_limit", DataType::UInt64, false),
        Field::new("gas_used", DataType::UInt64, false),
        Field::new("extra_data", DataType::Binary, false),
        Field::new("mix_hash", HASH, false),
        Field::new("nonce", DataType::UInt64, false),
        Field::new("base_fee_per_gas", QUANTITY, true),
        Field::new("withdrawals_root", HASH, true),
        Field::new("blob_gas_used", DataType::UInt64, true),
        Field::new("excess_blob_gas", DataType::UInt64, true),
        Field::new("parent_beacon_root", HASH, true),
        Field::new("requests_hash", HASH, true),
    ]);

    //* When
    let schema = Block::schema();

    //* Then
    assert_eq!(*schema, expected, "the blocks table should not change");
}

#[test]
fn schema_with_transaction_returns_the_transactions_table() {
    //* Given
    let access_list = list(DataType::Struct(
        vec![
            Field::new("address", ADDRESS, false),
            Field::new("storage_keys", list(WORD), false),
        ]
        .into(),
    ));
    let authorization_list = list(DataType::Struct(
        vec![
            Field::new("chain_id", DataType::Utf8, false),
            Field::new("address", ADDRESS, false),
            Field::new("nonce", DataType::UInt64, false),
            Field::new("y_parity", DataType::UInt8, false),
            Field::new("r", WORD, false),
            Field::new("s", WORD, false),
        ]
        .into(),
    ));
    let expected = Schema::new(vec![
        Field::new("block_hash", HASH, false),
        Field::new("block_num", DataType::UInt64, false),
        Field::new("timestamp", utc_nanos(), false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("tx_hash", HASH, false),
        Field::new("to", ADDRESS, true),
        Field::new("nonce", DataType::UInt64, false),
        Field::new("gas_price", QUANTITY, true),
        Field::new("gas_limit", DataType::UInt64, false),
        Field::new("value", DataType::Utf8, false),
        Field::new("input", DataType::Binary, false),
        Field::new("r", WORD, false),
        Field::new("s", WORD, false),
        Field::new("v_parity", DataType::Boolean, false),
        Field::new("chain_id", DataType::UInt64, true),
        Field::new("gas_used", DataType::UInt64, false),
        Field::new("type", DataType::Int32, false),
        Field::new("max_fee_per_gas", QUANTITY, true),
        Field::new("max_priority_fee_per_gas", QUANTITY, true),
        Field::new("max_fee_per_blob_gas", QUANTITY, true),
        Field::new("from", ADDRESS, false),
        Field::new("status", DataType::Boolean, true),
        Field::new("state_root", HASH, true),
        Field::new("access_list", access_list, true),
        Field::new("blob_versioned_hashes", list(HASH), true),
        Field::new("authorization_list", authorization_list, true),
    ]);

    //* When
    let schema = Transaction::schema();

    //* Then
    assert_eq!(
        *schema, expected,
        "the transactions table should not change"
    );
}

#[test]
fn schema_with_log_returns_the_logs_table() {
    //* Given
    let expected = Schema::new(vec![
        Field::new("block_hash", HASH, false),
        Field::new("block_num", DataType::UInt64, false),
        Field::new("timestamp", utc_nanos(), false),
        Field::new("tx_hash", HASH, false),
        Field::new("tx_index", DataType::UInt32, false),
        Field::new("log_index", DataType::UInt32, false),
        Field::new("address", ADDRESS, false),
        Field::new("topic0", WORD, true),
        Field::new("topic1", WORD, true),
        Field::new("topic2", WORD, true),
        Field::new("topic3", WORD, true),
        Field::new("data", DataType::Binary, false),
    ]);

    //* When
    let schema = Log::schema();

    //* Then
    assert_eq!(*schema, expected, "the logs table should not change");
}

fn utc_nanos() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

/// A list whose items are never null.
fn list(item: DataType) -> DataType {
    DataType::List(Field::new("item", item, false).into())
}
