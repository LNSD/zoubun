//! What of a node's JSON is refused, and for which reason.

use serde_json::{
    Value,
    json,
};
use zoubun_schema::block::{
    BlockHash,
    BlockNum,
    Timestamp,
    TxHash,
};

use crate::{
    link::Link,
    rpc::{
        ContentError,
        Contradiction,
        decode::{
            log_rows,
            match_receipts,
            match_transactions,
            transaction_rows,
        },
        wire::{
            RawReceipt,
            RawTransaction,
        },
    },
};

const BLOCK: [u8; 32] = [0xb0; 32];
const TRANSACTIONS: [[u8; 32]; 2] = [[0xc0; 32], [0xc1; 32]];

fn hex(bytes: [u8; 32]) -> String {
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
            "status": "0x1",
            "logs": logs,
        })
    };
    json!([
        receipt(0, json!([log(0, 0), log(0, 1)])),
        receipt(1, json!([log(1, 2)])),
    ])
}

fn link() -> Link {
    Link {
        number: BlockNum::new(7),
        hash: BlockHash::new(BLOCK),
        parent_hash: BlockHash::new([0; 32]),
    }
}

fn time() -> Timestamp {
    let time = Timestamp::from_block_secs(1, link().number);
    time.expect("the time should be in range")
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
        })
    };
    json!([transaction(0), transaction(1)])
}

fn decode<T: serde::de::DeserializeOwned>(json: Value) -> T {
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
fn transaction_rows_with_a_value_that_no_row_holds_fails() {
    let too_many_digits = format!("0x{}", "f".repeat(64));
    let changes = [
        ("v", json!("0x2"), "signature"),
        ("v", Value::Null, "signature"),
        // No legacy transaction, so the chain has to be named.
        ("type", json!("0x2"), "signature"),
        ("type", json!("0x80000000"), "not a transaction type"),
        (
            "gasPrice",
            json!(too_many_digits),
            "'gasPrice' is out of range",
        ),
    ];
    for (field, value, message) in changes {
        //* Given
        let mut transactions = transactions();
        transactions[1][field] = value;
        let transactions: Vec<RawTransaction> = decode(transactions);
        let receipts = matched(receipts()).expect("the receipts should match");

        //* When
        let result = transaction_rows(link(), time(), transactions, &receipts);

        //* Then
        let err = result.expect_err("the transaction should be refused");
        assert!(err.to_string().contains(message), "got '{err}' for {field}");
    }
}

#[test]
fn log_rows_with_more_than_4_topics_fails() {
    //* Given
    let mut receipts = receipts();
    receipts[1]["logs"][0]["topics"] = json!(vec![hex([1; 32]); 5]);
    let receipts = matched(receipts).expect("the receipts should match");

    //* When
    let result = log_rows(link(), time(), receipts);

    //* Then
    let err = result.expect_err("the log should be refused");
    assert!(matches!(err, ContentError::Topics(5)), "got {err:?}");
}
