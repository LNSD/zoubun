//! What of a node's JSON is refused, and for which reason.

use arrow_array::{
    RecordBatch,
    cast::AsArray as _,
    types::{
        Decimal128Type,
        Int32Type,
        UInt32Type,
        UInt64Type,
    },
};
use serde_json::{
    Value,
    json,
};
use zoubun_schema::block::{
    Address,
    BlockHash,
    TxHash,
};

use super::plan::with_columns;
use crate::{
    decode::{
        Contradiction,
        Extracted,
        match_receipts,
        match_transactions,
    },
    plan::Plan,
    table::{
        RowKind,
        TableConfig,
    },
    wire::{
        RawBlock,
        RawReceipt,
        RawTransaction,
        RawTransactions,
    },
};

pub const BLOCK: [u8; 32] = [0xb0; 32];
pub const TRANSACTIONS: [[u8; 32]; 2] = [[0xc0; 32], [0xc1; 32]];

pub fn hex(bytes: [u8; 32]) -> String {
    BlockHash::new(bytes).to_string()
}

fn number(number: usize) -> String {
    format!("{number:#x}")
}

fn log(transaction: usize, index: usize) -> Value {
    json!({
        "blockHash": hex(BLOCK),
        "transactionHash": hex(TRANSACTIONS[transaction]),
        "transactionIndex": number(transaction),
        "logIndex": number(index),
        "address": format!("{:#042x}", 1),
        "topics": [],
        "data": "0x",
    })
}

/// Two receipts. The first has the logs 0 and 1, the second has log 2.
fn receipts() -> Value {
    let receipt = |index: usize, logs: Value| {
        json!({
            "blockHash": hex(BLOCK),
            "transactionHash": hex(TRANSACTIONS[index]),
            "transactionIndex": number(index),
            "gasUsed": "0x5208",
            "cumulativeGasUsed": "0x5208",
            "effectiveGasPrice": "0x1",
            "blobGasPrice": "0x1",
            "status": "0x1",
            "logs": logs,
        })
    };
    json!([
        receipt(0, json!([log(0, 0), log(0, 1)])),
        receipt(1, json!([log(1, 2)])),
    ])
}

/// Two legacy transactions of one block.
fn transactions() -> Value {
    let transaction = |index: usize| {
        json!({
            "blockHash": hex(BLOCK),
            "transactionIndex": number(index),
            "hash": hex(TRANSACTIONS[index]),
            "from": format!("{:#042x}", 2),
            "to": null,
            "nonce": "0x0",
            "gas": "0x5208",
            "gasPrice": "0x1",
            "value": "0x0",
            "input": "0x",
            "r": "0x1",
            "s": "0x1",
            "v": "0x1b",
            "type": "0x0",
            "authorizationList": null,
        })
    };
    json!([transaction(0), transaction(1)])
}

/// A block with those transactions.
pub fn block_json() -> Value {
    let hash = hex([1; 32]);
    json!({
        "number": "0x7",
        "hash": hex(BLOCK),
        "parentHash": hash,
        "timestamp": "0x1",
        "sha3Uncles": hash,
        "miner": format!("{:#042x}", 3),
        "stateRoot": hash,
        "transactionsRoot": hash,
        "receiptsRoot": hash,
        "logsBloom": "0x",
        "difficulty": "0x0",
        "gasLimit": "0x0",
        "gasUsed": "0x0",
        "extraData": "0x",
        "mixHash": hash,
        "nonce": "0x0",
        "uncles": [],
        "transactions": transactions(),
    })
}

pub fn decode<T: serde::de::DeserializeOwned>(json: Value) -> T {
    serde_json::from_value(json).expect("the JSON should have the fields")
}

fn matched(receipts: Value) -> Result<Vec<RawReceipt>, Contradiction> {
    let transactions = TRANSACTIONS.map(TxHash::new);
    match_receipts(BlockHash::new(BLOCK), &transactions, decode(receipts))
}

#[test]
fn match_receipts_with_receipts_out_of_order_sorts_them() {
    //* Given
    let mut receipts = receipts();
    let list = receipts.as_array_mut().expect("there should be a list");
    list.reverse();

    //* When
    let result = matched(receipts);

    //* Then
    let sorted = result.expect("the receipts should match");
    let hashes = sorted.iter().map(|receipt| receipt.transaction_hash.0);
    assert!(
        hashes.eq(TRANSACTIONS.map(TxHash::new)),
        "they follow the block"
    );
}

#[test]
fn match_receipts_with_one_that_belongs_elsewhere_fails() {
    let elsewhere = json!(hex([0xee; 32]));
    let changes = [
        (
            "/1/blockHash",
            elsewhere.clone(),
            Contradiction::Receipt { index: 1 },
        ),
        (
            "/1/transactionHash",
            elsewhere.clone(),
            Contradiction::Receipt { index: 1 },
        ),
        (
            "/1/transactionIndex",
            json!("0x2"),
            Contradiction::Receipt { index: 1 },
        ),
        (
            "/1/transactionIndex",
            json!("0x0"),
            Contradiction::Receipt { index: 1 },
        ),
        (
            "/1/logs/0/blockHash",
            elsewhere.clone(),
            Contradiction::Log { index: 2 },
        ),
        (
            "/1/logs/0/transactionHash",
            elsewhere,
            Contradiction::Log { index: 2 },
        ),
        (
            "/1/logs/0/transactionIndex",
            json!("0x0"),
            Contradiction::Log { index: 2 },
        ),
        // The log before it is missing.
        (
            "/1/logs/0/logIndex",
            json!("0x3"),
            Contradiction::Log { index: 2 },
        ),
        // The same log twice.
        (
            "/0/logs/1/logIndex",
            json!("0x0"),
            Contradiction::Log { index: 1 },
        ),
        (
            "/0/logs",
            json!([log(0, 0)]),
            Contradiction::Log { index: 1 },
        ),
    ];
    for (field, value, expected) in changes {
        //* Given
        let mut receipts = receipts();
        *receipts.pointer_mut(field).expect("the field should exist") = value;

        //* When
        let result = matched(receipts);

        //* Then
        let err = result
            .err()
            .unwrap_or_else(|| panic!("{field} should be refused"));
        assert_eq!(err, expected, "for {field}");
    }
}

#[test]
fn match_receipts_with_a_removed_log_fails() {
    //* Given
    let mut receipts = receipts();
    receipts[0]["logs"][0]["removed"] = json!(true);

    //* When
    let result = matched(receipts);

    //* Then
    let err = result.expect_err("a removed log should be refused");
    assert_eq!(
        err,
        Contradiction::Log { index: 0 },
        "the first log is refused"
    );
}

#[test]
fn match_transactions_with_one_that_is_elsewhere_fails() {
    let changes = [
        ("blockHash", json!(hex([0xee; 32]))),
        ("transactionIndex", json!("0x0")),
    ];
    for (field, value) in changes {
        //* Given
        let mut transactions = transactions();
        transactions[1][field] = value;
        let transactions: Vec<RawTransaction> = decode(transactions);

        //* When
        let result = match_transactions(BlockHash::new(BLOCK), &transactions);

        //* Then
        let err = result.expect_err("the transaction should be refused");
        assert_eq!(err, Contradiction::Transaction { index: 1 }, "for {field}");
    }
}

#[test]
fn rows_with_a_value_that_no_column_holds_fails_only_for_its_field() {
    let too_many_digits = json!(format!("0x{}", "f".repeat(64)));
    let delegation = json!([{
        "chainId": "0x1",
        "address": format!("{:#042x}", 1),
        "nonce": "0x0",
        "yParity": "0x100",
        "r": "0x1",
        "s": "0x1",
    }]);
    let (block, transaction, log) = (RowKind::Block, RowKind::Transaction, RowKind::Log);
    let topics = json!(vec![hex([1; 32]); 5]);
    // A chain ID of 65 bits, and an even `v`.
    let long_chain = json!("0x20000000000000024");
    let cases = [
        (
            block,
            "difficulty",
            "/block/difficulty",
            too_many_digits.clone(),
            "'difficulty' is out",
        ),
        (
            transaction,
            "gas_price",
            "/block/transactions/1/gasPrice",
            too_many_digits.clone(),
            "'gasPrice' is out",
        ),
        (
            transaction,
            "effective_gas_price",
            "/receipts/1/effectiveGasPrice",
            too_many_digits.clone(),
            "'effectiveGasPrice' is out",
        ),
        (
            transaction,
            "blob_gas_price",
            "/receipts/1/blobGasPrice",
            too_many_digits,
            "'blobGasPrice' is out",
        ),
        (
            transaction,
            "type",
            "/block/transactions/1/type",
            json!("0x80000000"),
            "not a transaction type",
        ),
        (
            transaction,
            "v_parity",
            "/block/transactions/1/v",
            json!("0x2"),
            "signature",
        ),
        (
            transaction,
            "v_parity",
            "/block/transactions/1/v",
            Value::Null,
            "signature",
        ),
        (
            transaction,
            "chain_id",
            "/block/transactions/1/v",
            Value::Null,
            "signature",
        ),
        (
            transaction,
            "chain_id",
            "/block/transactions/1/v",
            long_chain,
            "signature",
        ),
        // No legacy transaction, so the chain has to be named, and `v` can only be 0 or 1.
        (
            transaction,
            "chain_id",
            "/block/transactions/1/type",
            json!("0x2"),
            "signature",
        ),
        (
            transaction,
            "v_parity",
            "/block/transactions/1/type",
            json!("0x2"),
            "signature",
        ),
        (
            transaction,
            "authorization_list",
            "/block/transactions/1/authorizationList",
            delegation,
            "parity of a delegation",
        ),
        (
            transaction,
            "status",
            "/receipts/1/status",
            json!("0x2"),
            "status of a receipt",
        ),
        (
            log,
            "topic0",
            "/receipts/1/logs/0/topics",
            topics.clone(),
            "5 topics",
        ),
        (
            log,
            "topic3",
            "/receipts/1/logs/0/topics",
            topics,
            "5 topics",
        ),
    ];
    for (kind, column, place, value, message) in cases {
        //* Given
        let mut answers = json!({ "block": block_json(), "receipts": receipts() });
        *answers.pointer_mut(place).expect("the field should exist") = value;
        let block: RawBlock<_> = decode(answers["block"].take());
        let block = Extracted::new(
            block.header,
            RawTransactions::Whole(block.transactions),
            Some(decode(answers["receipts"].take())),
            None,
        );
        let block = block.expect("the parts should agree");
        let rows = |columns: &[&str]| {
            let table = with_columns(kind, columns);
            let plan = Plan::new(&[table]).expect("the fields should be known");
            plan.rows(&block)
        };

        //* When
        let results = [
            rows(&["block_num", "block_hash", "timestamp", column]),
            rows(&["block_num", "block_hash", "timestamp"]),
        ];

        //* Then
        let [named, unnamed] = results;
        let err = named.expect_err("the value should be refused");
        assert!(
            err.to_string().contains(message),
            "got '{err}' for {column} at {place}"
        );
        assert!(
            unnamed.is_ok(),
            "{place} is of no other column, got {unnamed:?}"
        );
    }
}

#[test]
fn new_with_a_transaction_elsewhere_and_no_receipts_fails() {
    for (field, value) in [
        ("blockHash", json!(hex([0xee; 32]))),
        ("transactionIndex", json!("0x0")),
    ] {
        //* Given
        let mut block = block_json();
        block["transactions"][1][field] = value;
        let block: RawBlock<RawTransaction> = decode(block);
        let transactions = RawTransactions::Whole(block.transactions);

        //* When
        let result = Extracted::new(block.header, transactions, None, None);

        //* Then
        let err = result.expect_err("the transaction should be refused");
        assert_eq!(err, Contradiction::Transaction { index: 1 }, "for {field}");
    }
}

#[test]
fn rows_with_fields_that_older_nodes_leave_out_reads_type_and_parity() {
    // Without a type it is a legacy transaction. Without `yParity` the parity is `v`.
    let legacy = json!({ "v": "0x1c" });
    let typed = json!({ "type": "0x2", "chainId": "0x1", "v": "0x1" });
    for (set, left_out, expected) in [(legacy, "type", 0), (typed, "yParity", 2)] {
        //* Given
        let mut block = block_json();
        let raw = block["transactions"][1].as_object_mut();
        let raw = raw.expect("a transaction should be an object");
        raw.extend(set.as_object().expect("it should be an object").clone());
        raw.remove(left_out);
        let block: RawBlock<RawTransaction> = decode(block);
        let transactions = RawTransactions::Whole(block.transactions);
        let block = Extracted::new(block.header, transactions, None, None);
        let block = block.expect("the block should agree");
        let columns = ["block_num", "block_hash", "timestamp", "type", "v_parity"];
        let table = with_columns(RowKind::Transaction, &columns);
        let plan = Plan::new(&[table]).expect("the fields should be known");

        //* When
        let rows = plan.rows(&block).expect("the rows should be made");

        //* Then
        let rows = rows.of(0).rows.expect("there should be rows");
        let types = rows.column(3).as_primitive::<Int32Type>();
        assert_eq!(types.value(1), expected, "without {left_out}");
        let parity = rows.column(4).as_boolean();
        assert!(parity.value(1), "the parity is odd without {left_out}");
    }
}

#[test]
fn rows_with_uncles_a_creation_and_a_blob_reads_each_value_from_its_field() {
    //* Given
    let (created, uncles) = ([0xaa; 20], [[0xd1; 32], [0xd2; 32]]);
    let hash = |bytes| BlockHash::new(bytes).to_string();
    let mut whole = block_json();
    whole["size"] = json!("0x2a1");
    whole["uncles"] = json!([hash(uncles[0]), hash(uncles[1])]);
    let mut outcomes = receipts();
    // The first creates a contract, and the second carries a blob.
    let creation = json!({
        "gasUsed": "0x65",
        "cumulativeGasUsed": "0x66",
        "effectiveGasPrice": "0x67",
        "contractAddress": Address::new(created).to_string(),
        "blobGasPrice": null,
    });
    let blob = json!({
        "gasUsed": "0xc9",
        "cumulativeGasUsed": "0xca",
        "effectiveGasPrice": null,
        "contractAddress": null,
        "blobGasUsed": "0xcb",
        "blobGasPrice": "0xcc",
    });
    for (receipt, set) in [(0, creation), (1, blob)] {
        let fields = set.as_object().expect("it should be an object").clone();
        let receipt = outcomes[receipt].as_object_mut();
        receipt
            .expect("a receipt should be an object")
            .extend(fields);
    }
    let block: RawBlock<_> = decode(whole);
    let transactions = RawTransactions::Whole(block.transactions);
    let block = Extracted::new(block.header, transactions, Some(decode(outcomes)), None);
    let block = block.expect("the parts should agree");
    let prefix = ["block_num", "block_hash", "timestamp"];
    let table = |name: &str, kind, columns: &[&str]| TableConfig {
        name: name.parse().expect("the name should be valid"),
        ..with_columns(kind, &[&prefix[..], columns].concat())
    };
    let outcome = [
        "gas_used",
        "cumulative_gas_used",
        "effective_gas_price",
        "contract_address",
        "blob_gas_used",
        "blob_gas_price",
    ];
    let tables = [
        table("blocks", RowKind::Block, &["size", "ommers", "tx_count"]),
        table("transactions", RowKind::Transaction, &outcome),
    ];
    let plan = Plan::new(&tables).expect("the fields should be known");

    //* When
    let rows = plan.rows(&block).expect("the rows should be made");

    //* Then
    let blocks = rows.of(0).rows.expect("there should be a block");
    let transactions = rows.of(1).rows.expect("there should be transactions");
    assert_eq!(numbers(&blocks, "size"), [Some(0x2a1)]);
    let ommers = blocks["ommers"].as_list::<i32>().value(0);
    let ommers = ommers.as_fixed_size_binary().iter().flatten();
    assert!(
        ommers.eq(uncles.iter().map(<[u8; 32]>::as_slice)),
        "both, in order"
    );
    let count = blocks["tx_count"].as_primitive::<UInt32Type>().value(0);
    assert_eq!(count as usize, transactions.num_rows(), "one row for each");
    let expected = [
        ("gas_used", [Some(0x65), Some(0xc9)]),
        ("cumulative_gas_used", [Some(0x66), Some(0xca)]),
        ("effective_gas_price", [Some(0x67), None]),
        ("blob_gas_used", [None, Some(0xcb)]),
        ("blob_gas_price", [None, Some(0xcc)]),
    ];
    for (column, values) in expected {
        assert_eq!(numbers(&transactions, column), values, "for {column}");
    }
    let contracts = transactions["contract_address"].as_fixed_size_binary();
    let contracts: Vec<_> = contracts.iter().collect();
    assert_eq!(
        contracts,
        [Some(created.as_slice()), None],
        "only one creates"
    );
}

/// A column of whole numbers, of either type that holds an amount.
fn numbers(rows: &RecordBatch, column: &str) -> Vec<Option<i128>> {
    let column = &rows[column];
    match column.as_primitive_opt::<UInt64Type>() {
        Some(numbers) => numbers.iter().map(|value| value.map(i128::from)).collect(),
        None => column.as_primitive::<Decimal128Type>().iter().collect(),
    }
}
