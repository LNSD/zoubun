//! The rows that a table should have, read from the node without the extractor.
//!
//! The replies are read here a second time, field by field, and logs and receipts are asked for by
//! other methods than the extractor uses. A row that it decodes wrong is then not compared with
//! itself.

use ruint::aliases::U256;
use serde_json::{
    Value,
    json,
};
use tests::fixtures::anvil::{
    Anvil,
    BlockId,
};
use zoubun_extractor_evm_rpc::{
    RowKind,
    nested::AccessListItem,
    numeric::{
        Quantity,
        Uint256,
    },
};
use zoubun_extractor_evm_rpc_testing::{
    records::{
        Block,
        Log,
        Trace,
        Transaction,
        to_batch,
    },
    zset::rows,
};
use zoubun_schema::{
    block::{
        BlockNum,
        FixedBytes,
        Timestamp,
    },
    typed_arrow::List,
};

/// A block of the chain and its rows, as text.
#[derive(Debug, Clone)]
pub struct ExpectedBlock {
    pub id: BlockId,
    blocks: Vec<String>,
    transactions: Vec<String>,
    logs: Vec<String>,
    traces: Vec<String>,
}

impl ExpectedBlock {
    /// The rows for one table, in their order in the block.
    pub fn rows(&self, table: RowKind) -> &[String] {
        match table {
            RowKind::Block => &self.blocks,
            RowKind::Transaction => &self.transactions,
            RowKind::Log => &self.logs,
            RowKind::Trace => &self.traces,
        }
    }
}

/// Reads the blocks from number `from` to the newest one.
pub async fn blocks_from(anvil: &Anvil, from: u64) -> Vec<ExpectedBlock> {
    let head = anvil.tagged("latest").await.number;
    let mut blocks = Vec::new();
    for number in from..=head {
        blocks.push(block_at(anvil, number).await);
    }
    blocks
}

async fn block_at(anvil: &Anvil, number: u64) -> ExpectedBlock {
    let tag = format!("{number:#x}");
    let block = anvil.call("eth_getBlockByNumber", json!([tag, true])).await;
    let header = header(&block);
    let mut transactions = Vec::new();
    for raw in list(&block["transactions"]) {
        let receipt = anvil
            .call("eth_getTransactionReceipt", json!([raw["hash"]]))
            .await;
        transactions.push(transaction(&header, raw, &receipt));
    }
    let range = json!([{ "fromBlock": tag, "toBlock": tag }]);
    let logs = anvil.call("eth_getLogs", range).await;
    let logs = list(&logs).iter().map(|raw| log(&header, raw)).collect();
    let raw_traces = anvil.call("trace_block", json!([tag])).await;
    let raw_traces = list(&raw_traces);
    let traces = (0..).zip(raw_traces);
    let traces = traces.map(|(index, raw)| trace(&header, index, raw, raw_traces));
    let traces = traces.collect::<Vec<_>>();
    ExpectedBlock {
        id: BlockId {
            number,
            hash: header.block_hash.to_string(),
        },
        blocks: rows(&to_batch(vec![header])),
        transactions: rows(&to_batch(transactions)),
        logs: rows(&to_batch::<Log>(logs)),
        traces: rows(&to_batch(traces)),
    }
}

fn header(raw: &Value) -> Block {
    let block_num = BlockNum::new(number(&raw["number"]));
    let timestamp = Timestamp::from_block_secs(number(&raw["timestamp"]), block_num);
    Block {
        block_num,
        block_hash: fixed(&raw["hash"]),
        timestamp: timestamp.expect("the time should be in range"),
        parent_hash: fixed(&raw["parentHash"]),
        ommers_hash: fixed(&raw["sha3Uncles"]),
        miner: fixed(&raw["miner"]),
        state_root: fixed(&raw["stateRoot"]),
        transactions_root: fixed(&raw["transactionsRoot"]),
        receipt_root: fixed(&raw["receiptsRoot"]),
        logs_bloom: bytes(&raw["logsBloom"]),
        difficulty: quantity(&raw["difficulty"]),
        total_difficulty: present(&raw["totalDifficulty"], quantity),
        gas_limit: number(&raw["gasLimit"]),
        gas_used: number(&raw["gasUsed"]),
        extra_data: bytes(&raw["extraData"]),
        mix_hash: fixed(&raw["mixHash"]),
        nonce: number(&raw["nonce"]),
        base_fee_per_gas: present(&raw["baseFeePerGas"], quantity),
        withdrawals_root: present(&raw["withdrawalsRoot"], fixed),
        blob_gas_used: present(&raw["blobGasUsed"], number),
        excess_blob_gas: present(&raw["excessBlobGas"], number),
        parent_beacon_root: present(&raw["parentBeaconBlockRoot"], fixed),
        requests_hash: present(&raw["requestsHash"], fixed),
        size: present(&raw["size"], number),
        ommers: list(&raw["uncles"]).iter().map(fixed).collect(),
        tx_count: u32::try_from(list(&raw["transactions"]).len()).expect("a block should be small"),
    }
}

fn transaction(block: &Block, raw: &Value, receipt: &Value) -> Transaction {
    // A legacy signature holds the chain and the parity in one number.
    let v = number(&raw["v"]);
    let parity = if v > 1 { (v - 35) % 2 } else { v };
    Transaction {
        block_num: block.block_num,
        block_hash: block.block_hash,
        timestamp: block.timestamp,
        tx_index: index(&raw["transactionIndex"]),
        tx_hash: fixed(&raw["hash"]),
        to: present(&raw["to"], fixed),
        nonce: number(&raw["nonce"]),
        gas_price: present(&raw["gasPrice"], quantity),
        gas_limit: number(&raw["gas"]),
        value: Uint256::new(big(&raw["value"])),
        input: bytes(&raw["input"]),
        r: FixedBytes::new(big(&raw["r"]).to_be_bytes()),
        s: FixedBytes::new(big(&raw["s"]).to_be_bytes()),
        v_parity: parity == 1,
        chain_id: present(&raw["chainId"], number),
        gas_used: number(&receipt["gasUsed"]),
        tx_type: i32::try_from(number(&raw["type"])).expect("a type should be small"),
        max_fee_per_gas: present(&raw["maxFeePerGas"], quantity),
        max_priority_fee_per_gas: present(&raw["maxPriorityFeePerGas"], quantity),
        max_fee_per_blob_gas: present(&raw["maxFeePerBlobGas"], quantity),
        from: fixed(&raw["from"]),
        status: present(&receipt["status"], |status| number(status) == 1),
        state_root: present(&receipt["root"], fixed),
        access_list: present(&raw["accessList"], |items| {
            List::new(list(items).iter().map(access_list_item).collect())
        }),
        // No transaction of these tests has blobs or delegations.
        blob_versioned_hashes: None,
        authorization_list: None,
        cumulative_gas_used: number(&receipt["cumulativeGasUsed"]),
        effective_gas_price: present(&receipt["effectiveGasPrice"], quantity),
        contract_address: present(&receipt["contractAddress"], fixed),
        blob_gas_used: present(&receipt["blobGasUsed"], number),
        // Anvil reports a price for every transaction, also one without blobs.
        blob_gas_price: present(&receipt["blobGasPrice"], quantity),
    }
}

fn access_list_item(raw: &Value) -> AccessListItem {
    let keys = list(&raw["storageKeys"]).iter().map(fixed);
    AccessListItem {
        address: fixed(&raw["address"]),
        storage_keys: List::new(keys.collect()),
    }
}

fn log(block: &Block, raw: &Value) -> Log {
    let topics = list(&raw["topics"]);
    let topic = |place: usize| topics.get(place).map(fixed);
    Log {
        block_num: BlockNum::new(number(&raw["blockNumber"])),
        block_hash: fixed(&raw["blockHash"]),
        timestamp: block.timestamp,
        tx_hash: fixed(&raw["transactionHash"]),
        tx_index: index(&raw["transactionIndex"]),
        log_index: index(&raw["logIndex"]),
        address: fixed(&raw["address"]),
        topic0: topic(0),
        topic1: topic(1),
        topic2: topic(2),
        topic3: topic(3),
        data: bytes(&raw["data"]),
    }
}

/// The row of `raw`, which is one of `all` traces of the block.
fn trace(block: &Block, trace_index: u32, raw: &Value, all: &[Value]) -> Trace {
    let (action, result) = (&raw["action"], &raw["result"]);
    let trace_type = text(&raw["type"]);
    // Each kind of entry names the two accounts and the amount in its own way. A create has no second
    // account, and no field is called `none`, so it reads as missing.
    let (from, to, value) = match trace_type.as_str() {
        "call" => ("from", "to", "value"),
        "create" => ("from", "none", "value"),
        "suicide" => ("address", "refundAddress", "balance"),
        kind => panic!("Anvil should have no {kind}"),
    };
    // All that is above the entry, and the entry itself.
    let path = list(&raw["traceAddress"]);
    let mut above = all.iter().filter(|other| {
        other["transactionHash"] == raw["transactionHash"]
            && path.starts_with(list(&other["traceAddress"]))
    });
    Trace {
        block_num: block.block_num,
        block_hash: fixed(&raw["blockHash"]),
        timestamp: block.timestamp,
        tx_hash: present(&raw["transactionHash"], fixed),
        tx_index: present(&raw["transactionPosition"], position),
        trace_index,
        trace_address: path.iter().map(position).collect(),
        subtraces: position(&raw["subtraces"]),
        trace_type,
        call_type: present(&action["callType"], text),
        from: present(&action[from], fixed),
        to: present(&action[to], fixed),
        value: Uint256::new(big(&action[value])),
        gas: present(&action["gas"], number),
        gas_used: present(&result["gasUsed"], number),
        input: present(&action["input"], bytes),
        init: present(&action["init"], bytes),
        output: present(&result["output"], bytes),
        code: present(&result["code"], bytes),
        created_address: present(&result["address"], fixed),
        creation_method: present(&action["creationMethod"], text),
        reward_type: None,
        error: present(&raw["error"], text),
        status: above.all(|entry| entry["error"].is_null()),
    }
}

/// A field that a node leaves out, or writes as null, has no value.
fn present<T>(raw: &Value, read: impl FnOnce(&Value) -> T) -> Option<T> {
    (!raw.is_null()).then(|| read(raw))
}

fn list(raw: &Value) -> &[Value] {
    raw.as_array().expect("the field should be a list")
}

fn text(raw: &Value) -> String {
    raw.as_str().expect("the field should be a text").to_owned()
}

/// A position in a trace, which is a number in the JSON.
fn position(raw: &Value) -> u32 {
    let number = raw.as_u64().and_then(|number| u32::try_from(number).ok());
    number.expect("the field should be a small number")
}

fn digits(raw: &Value) -> &str {
    let text = raw.as_str().expect("the field should be a text");
    text.strip_prefix("0x")
        .expect("the field should be hexadecimal")
}

fn big(raw: &Value) -> U256 {
    U256::from_str_radix(digits(raw), 16).expect("the field should be a number")
}

fn number(raw: &Value) -> u64 {
    u64::try_from(big(raw)).expect("the number should have 64 bits")
}

fn index(raw: &Value) -> u32 {
    u32::try_from(number(raw)).expect("the index should have 32 bits")
}

fn quantity(raw: &Value) -> Quantity {
    big(raw)
        .try_into()
        .expect("the number should have 38 digits")
}

fn fixed<const N: usize, K>(raw: &Value) -> FixedBytes<N, K> {
    let bytes = bytes(raw);
    let bytes = FixedBytes::try_from(bytes.as_slice());
    bytes.expect("the field should have its width")
}

fn bytes(raw: &Value) -> Vec<u8> {
    let digits = digits(raw);
    let places = (0..digits.len()).step_by(2);
    let byte = |place| u8::from_str_radix(&digits[place..place + 2], 16);
    let bytes = places.map(|place| byte(place).expect("the field should be bytes"));
    bytes.collect()
}
