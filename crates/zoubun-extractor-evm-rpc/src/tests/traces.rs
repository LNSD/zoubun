//! What becomes of the answer to `trace_block`, and which one is refused.

use arrow_array::{
    Array as _,
    RecordBatch,
    cast::AsArray as _,
    types::{
        UInt32Type,
        UInt64Type,
    },
};
use serde_json::{
    Value,
    json,
};

use super::{
    decode::{
        BLOCK,
        TRANSACTIONS,
        block_json,
        decode,
        hex,
    },
    plan::with_columns,
};
use crate::{
    decode::{
        Contradiction,
        Extracted,
    },
    plan::Plan,
    table::RowKind,
    wire::{
        RawBlock,
        RawTransactions,
    },
};

fn address(last: u8) -> String {
    format!("{last:#042x}")
}

/// An entry of the transaction at `transaction`, with what every kind of entry has.
fn entry(transaction: usize, path: &[u32], subtraces: u32, rest: Value) -> Value {
    let mut entry = json!({
        "blockHash": hex(BLOCK),
        "blockNumber": 7,
        "transactionHash": hex(TRANSACTIONS[transaction]),
        "transactionPosition": transaction,
        "traceAddress": path,
        "subtraces": subtraces,
    });
    let fields = entry.as_object_mut().expect("an entry is an object");
    fields.extend(rest.as_object().expect("it should be an object").clone());
    entry
}

fn call(call_type: &str) -> Value {
    json!({
        "type": "call",
        "action": {
            "callType": call_type,
            "from": address(1),
            "to": address(2),
            "value": "0x3",
            "gas": "0x4",
            "input": "0x05",
        },
        "result": { "gasUsed": "0x6", "output": "0x07" },
    })
}

/// A call that did not go through, and has no result.
fn failed_call() -> Value {
    let mut failed = call("call");
    failed["result"] = Value::Null;
    failed["error"] = json!("Reverted");
    failed
}

/// The block of the other tests, with these traces.
fn extracted(traces: Value) -> Result<Extracted, Contradiction> {
    let block: RawBlock<_> = decode(block_json());
    let transactions = RawTransactions::Whole(block.transactions);
    Extracted::new(block.header, transactions, None, Some(decode(traces)))
}

/// The plan of a table with every column.
fn whole_table() -> Plan {
    let schema = RowKind::Trace.schema();
    let columns = schema.fields().iter().map(|field| field.name().as_str());
    let table = with_columns(RowKind::Trace, &columns.collect::<Vec<_>>());
    Plan::new(&[table]).expect("the fields should be known")
}

fn rows(block: &Extracted) -> RecordBatch {
    let rows = whole_table().rows(block).expect("the rows should be made");
    rows.of(0).rows.expect("there should be rows")
}

fn texts<'a>(rows: &'a RecordBatch, column: &str) -> Vec<Option<&'a str>> {
    rows[column].as_string::<i32>().iter().collect()
}

fn addresses(rows: &RecordBatch, column: &str) -> Vec<Option<u8>> {
    let addresses = rows[column].as_fixed_size_binary().iter();
    let last = addresses.map(|address| address.and_then(|address| address.last().copied()));
    last.collect()
}

fn data<'a>(rows: &'a RecordBatch, column: &str) -> Vec<Option<&'a [u8]>> {
    rows[column].as_binary::<i32>().iter().collect()
}

fn statuses(rows: &RecordBatch) -> Vec<bool> {
    rows["status"].as_boolean().iter().flatten().collect()
}

#[test]
fn rows_with_every_kind_of_entry_reads_each_value_from_its_field() {
    //* Given
    let create = |result: Value| {
        json!({
            "type": "create",
            "action": {
                "from": address(0x11),
                "value": "0x12",
                "gas": "0x13",
                "init": "0x14",
                "creationMethod": "create2",
            },
            "result": result,
        })
    };
    let created = create(json!({ "gasUsed": "0x15", "code": "0x16", "address": address(0x17) }));
    // Anvil reports what a reverted create returned, and no address.
    let mut reverted = create(json!({ "gasUsed": "0x18", "output": "0x19" }));
    reverted["error"] = json!("Reverted");
    let suicide = json!({
        "type": "selfdestruct",
        "action": {
            "address": address(0x21),
            "refundAddress": address(0x22),
            "balance": "0x23",
        },
        "result": null,
    });
    let reward = json!({
        "blockHash": hex(BLOCK),
        "blockNumber": 7,
        "traceAddress": [],
        "subtraces": 0,
        "type": "reward",
        "action": { "author": address(0x31), "rewardType": "uncle", "value": "0x32" },
        "result": null,
    });
    let block = extracted(json!([
        entry(0, &[], 3, call("call")),
        entry(0, &[0], 0, call("delegatecall")),
        entry(0, &[1], 0, created),
        entry(0, &[2], 0, suicide),
        entry(1, &[], 0, reverted),
        reward,
    ]));
    let block = block.expect("the parts should agree");

    //* When
    let rows = rows(&block);

    //* Then
    let numbers = |column: &str| -> Vec<Option<u32>> {
        rows[column].as_primitive::<UInt32Type>().iter().collect()
    };
    let gas = |column: &str| -> Vec<Option<u64>> {
        rows[column].as_primitive::<UInt64Type>().iter().collect()
    };
    let hashes = rows["tx_hash"].as_fixed_size_binary().iter();
    let [first, second] = &TRANSACTIONS;
    let expected = [first, first, first, first, second].map(|hash| Some(hash.as_slice()));
    assert!(
        hashes.eq(expected.into_iter().chain([None])),
        "a reward is of no transaction"
    );
    let positions = [Some(0), Some(0), Some(0), Some(0), Some(1), None];
    assert_eq!(numbers("tx_index"), positions, "for tx_index");
    assert_eq!(
        numbers("trace_index"),
        [0, 1, 2, 3, 4, 5].map(Some),
        "for trace_index"
    );
    assert_eq!(
        numbers("subtraces"),
        [3, 0, 0, 0, 0, 0].map(Some),
        "for subtraces"
    );
    let paths = rows["trace_address"].as_list::<i32>().iter();
    let paths = paths.map(|path| {
        let path = path.expect("a path is never null");
        path.as_primitive::<UInt32Type>().values().to_vec()
    });
    let expected = [vec![], vec![0], vec![1], vec![2], vec![], vec![]];
    assert!(paths.eq(expected), "each has its path");
    assert_eq!(
        texts(&rows, "type"),
        ["call", "call", "create", "suicide", "create", "reward"].map(Some),
        "for type"
    );
    assert_eq!(
        texts(&rows, "call_type"),
        [Some("call"), Some("delegatecall"), None, None, None, None],
        "for call_type"
    );
    assert_eq!(
        addresses(&rows, "from"),
        [Some(1), Some(1), Some(0x11), Some(0x21), Some(0x11), None],
        "for from"
    );
    assert_eq!(
        addresses(&rows, "to"),
        [Some(2), Some(2), None, Some(0x22), None, Some(0x31)],
        "for to"
    );
    assert_eq!(
        texts(&rows, "value"),
        ["3", "3", "18", "35", "18", "50"].map(Some),
        "for value"
    );
    assert_eq!(
        gas("gas"),
        [Some(4), Some(4), Some(0x13), None, Some(0x13), None],
        "for gas"
    );
    assert_eq!(
        gas("gas_used"),
        [Some(6), Some(6), Some(0x15), None, Some(0x18), None],
        "for gas_used"
    );
    let of_calls = |byte| [Some(byte), Some(byte), None, None, None, None];
    assert_eq!(data(&rows, "input"), of_calls(&[5][..]), "for input");
    let init = Some(&[0x14][..]);
    assert_eq!(
        data(&rows, "init"),
        [None, None, init, None, init, None],
        "for init"
    );
    let (output, revert) = (Some(&[7][..]), Some(&[0x19][..]));
    assert_eq!(
        data(&rows, "output"),
        [output, output, None, None, revert, None],
        "for output"
    );
    let code = Some(&[0x16][..]);
    assert_eq!(
        data(&rows, "code"),
        [None, None, code, None, None, None],
        "for code"
    );
    assert_eq!(
        addresses(&rows, "created_address"),
        [None, None, Some(0x17), None, None, None],
        "for created_address"
    );
    let method = Some("create2");
    assert_eq!(
        texts(&rows, "creation_method"),
        [None, None, method, None, method, None],
        "for creation_method"
    );
    assert_eq!(
        texts(&rows, "reward_type"),
        [None, None, None, None, None, Some("uncle")],
        "for reward_type"
    );
    assert_eq!(
        texts(&rows, "error"),
        [None, None, None, None, Some("Reverted"), None],
        "for error"
    );
    assert_eq!(
        statuses(&rows),
        [true, true, true, true, false, true],
        "for status"
    );
}

#[test]
fn rows_with_a_failed_entry_fail_all_under_it_and_nothing_else() {
    //* Given
    let entries = [
        (0, vec![], call("call"), true),
        (0, vec![1], failed_call(), false),
        (0, vec![1, 0], call("call"), false),
        (0, vec![1, 0, 3], call("call"), false),
        // Under a failed one, and failed itself: what follows is still under the first.
        (0, vec![1, 1], failed_call(), false),
        (0, vec![1, 2], call("call"), false),
        (0, vec![2], call("call"), true),
        // Its path begins with the digit of the failed one, and not with its step.
        (0, vec![10], call("call"), true),
        (0, vec![10, 0], call("call"), true),
        // The same path in another transaction.
        (1, vec![], call("call"), true),
        (1, vec![1], call("call"), true),
        (1, vec![1, 0], call("call"), true),
    ];
    let expected: Vec<_> = entries.iter().map(|(.., status)| *status).collect();
    let traces: Vec<_> = entries
        .into_iter()
        .map(|(transaction, path, rest, _)| entry(transaction, &path, 0, rest))
        .collect();
    let in_order = extracted(json!(traces)).expect("the parts should agree");
    let backward: Vec<_> = traces.into_iter().rev().collect();
    let backward = extracted(json!(backward)).expect("the parts should agree");

    //* When
    let [in_order, backward] = [in_order, backward].map(|block| statuses(&rows(&block)));

    //* Then
    assert_eq!(in_order, expected, "only what is under a failure is undone");
    assert!(
        backward.iter().eq(expected.iter().rev()),
        "the order of the node does not matter"
    );
}

#[test]
fn rows_with_a_failed_reward_leaves_the_others() {
    //* Given
    let reward = json!({
        "blockHash": hex(BLOCK),
        "traceAddress": [],
        "subtraces": 0,
        "type": "reward",
        "action": { "author": address(1), "rewardType": "block", "value": "0x1" },
    });
    let mut failed = reward.clone();
    failed["error"] = json!("no");
    let traces = json!([entry(0, &[], 0, call("call")), failed, reward]);
    let block = extracted(traces).expect("the parts should agree");

    //* When
    let rows = rows(&block);

    //* Then
    assert_eq!(statuses(&rows), [true, false, true], "for status");
    assert_eq!(rows["tx_index"].null_count(), 2, "both are rewards");
}

#[test]
fn new_with_traces_that_cannot_be_of_the_block_fails() {
    let mut elsewhere = entry(1, &[], 0, call("call"));
    elsewhere["blockHash"] = json!(hex([0xee; 32]));
    let mut unknown = entry(0, &[], 0, call("call"));
    unknown["transactionHash"] = json!(hex([0xee; 32]));
    let untraced = Contradiction::UntracedTransactions { transactions: 2 };
    let cases = [
        (
            json!([entry(0, &[], 0, call("call")), elsewhere]),
            Contradiction::Trace { index: 1 },
        ),
        (json!([]), untraced),
        (
            json!([unknown]),
            Contradiction::UntracedTransactions { transactions: 2 },
        ),
    ];
    for (traces, expected) in cases {
        //* Given
        let shown = traces.to_string();

        //* When
        let result = extracted(traces);

        //* Then
        let err = result.expect_err("the traces should be refused");
        assert_eq!(err, expected, "for {shown}");
    }
}

#[test]
fn new_with_an_empty_block_and_no_traces_succeeds() {
    //* Given
    let mut block = block_json();
    block["transactions"] = json!([]);
    let block: RawBlock<_> = decode(block);
    let transactions = RawTransactions::Hashes(block.transactions);

    //* When
    let result = Extracted::new(block.header, transactions, None, Some(Vec::new()));

    //* Then
    let block = result.expect("a block without transactions has nothing to trace");
    let rows = whole_table().rows(&block).expect("no row is no failure");
    assert!(rows.of(0).rows.is_none(), "there is no row");
}

#[test]
fn rows_with_a_create_that_names_no_method_leaves_it_null() {
    //* Given
    let created = json!({
        "type": "create",
        "action": { "from": address(1), "value": "0x0", "gas": "0x1", "init": "0x" },
        "result": { "gasUsed": "0x1", "code": "0x", "address": address(2) },
    });
    let block = extracted(json!([entry(0, &[], 0, created)]));
    let block = block.expect("the parts should agree");

    //* When
    let rows = rows(&block);

    //* Then
    assert_eq!(texts(&rows, "type"), [Some("create")], "it is stored");
    assert_eq!(
        texts(&rows, "creation_method"),
        [None],
        "the node did not say how it was created"
    );
}
