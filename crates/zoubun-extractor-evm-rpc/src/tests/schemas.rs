//! The default schema of each kind of row, written out by hand.
//!
//! Names and types are literals on purpose. Taken from the shared crate, they would follow a change
//! there, and files that are already stored would not.

use arrow_schema::{
    DataType,
    Field,
    Schema,
    TimeUnit,
};

use crate::{
    catalog::Method,
    table::RowKind,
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
        Field::new("block_hash", HASH, false),
        Field::new("timestamp", utc_nanos(), false),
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
        Field::new("size", DataType::UInt64, true),
        Field::new("ommers", list(HASH), false),
        Field::new("tx_count", DataType::UInt32, false),
    ]);

    //* When
    let schema = RowKind::Block.schema();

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
        Field::new("block_num", DataType::UInt64, false),
        Field::new("block_hash", HASH, false),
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
        Field::new("cumulative_gas_used", DataType::UInt64, false),
        Field::new("effective_gas_price", QUANTITY, true),
        Field::new("contract_address", ADDRESS, true),
        Field::new("blob_gas_used", DataType::UInt64, true),
        Field::new("blob_gas_price", QUANTITY, true),
    ]);

    //* When
    let schema = RowKind::Transaction.schema();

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
        Field::new("block_num", DataType::UInt64, false),
        Field::new("block_hash", HASH, false),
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
    let schema = RowKind::Log.schema();

    //* Then
    assert_eq!(*schema, expected, "the logs table should not change");
}

#[test]
fn schema_with_trace_returns_the_traces_table() {
    //* Given
    let expected = Schema::new(vec![
        Field::new("block_num", DataType::UInt64, false),
        Field::new("block_hash", HASH, false),
        Field::new("timestamp", utc_nanos(), false),
        Field::new("tx_hash", HASH, true),
        Field::new("tx_index", DataType::UInt32, true),
        Field::new("trace_index", DataType::UInt32, false),
        Field::new("trace_address", list(DataType::UInt32), false),
        Field::new("subtraces", DataType::UInt32, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("call_type", DataType::Utf8, true),
        Field::new("from", ADDRESS, true),
        Field::new("to", ADDRESS, true),
        Field::new("value", DataType::Utf8, false),
        Field::new("gas", DataType::UInt64, true),
        Field::new("gas_used", DataType::UInt64, true),
        Field::new("input", DataType::Binary, true),
        Field::new("init", DataType::Binary, true),
        Field::new("output", DataType::Binary, true),
        Field::new("code", DataType::Binary, true),
        Field::new("created_address", ADDRESS, true),
        Field::new("creation_method", DataType::Utf8, true),
        Field::new("reward_type", DataType::Utf8, true),
        Field::new("error", DataType::Utf8, true),
        Field::new("status", DataType::Boolean, false),
    ]);

    //* When
    let schema = RowKind::Trace.schema();

    //* Then
    assert_eq!(*schema, expected, "the traces table should not change");
}

fn utc_nanos() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
}

/// A list whose items are never null.
fn list(item: DataType) -> DataType {
    DataType::List(Field::new("item", item, false).into())
}

#[test]
fn fields_with_every_kind_of_row_are_as_documented() {
    //* Given
    let documented = include_str!("../catalog.md").lines();
    let documented = documented.filter(|line| line.starts_with("| `"));
    let documented = documented.map(|line| {
        let cells: Vec<_> = line.split(" | ").take(4).collect();
        cells.join(" | ")
    });

    //* When
    let kinds = [
        RowKind::Block,
        RowKind::Transaction,
        RowKind::Log,
        RowKind::Trace,
    ];
    let fields = kinds.map(RowKind::fields);

    //* Then
    let fields = fields.into_iter().flatten().map(|field| {
        let null = if field.nullable { "yes" } else { "no" };
        let method = match field.method {
            Method::GetBlock => "block",
            Method::GetReceipts => "receipts",
            Method::TraceBlock => "traces",
        };
        let data_type = documented_type(&field.data_type());
        format!("| `{}` | {data_type} | {null} | {method}", field.name)
    });
    assert_eq!(
        documented.collect::<Vec<_>>(),
        fields.collect::<Vec<_>>(),
        "the documentation should show the catalog"
    );
}

fn documented_type(data_type: &DataType) -> String {
    let DataType::List(item) = data_type else {
        return data_type.to_string();
    };
    match item.data_type() {
        DataType::Struct(fields) if fields.len() == 2 => {
            "list of [`AccessListItem`](nested::AccessListItem)".to_owned()
        }
        DataType::Struct(_) => "list of [`Authorization`](nested::Authorization)".to_owned(),
        item => format!("list of {item}"),
    }
}
