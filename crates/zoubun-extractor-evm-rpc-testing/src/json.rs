//! Blocks, receipts and traces as a node writes them.

use ruint::aliases::U256;
use serde_json::{
    Value,
    json,
};
use zoubun_extractor_evm_rpc::numeric::Quantity;
use zoubun_schema::block::Word;

use crate::{
    chain::BlockRows,
    records::{
        Trace,
        Transaction,
    },
};

/// The result of `eth_getBlockByNumber`.
pub fn block(rows: &BlockRows, whole_transactions: bool) -> Value {
    let header = &rows.header;
    let transactions = rows
        .transactions
        .iter()
        .map(|row| match whole_transactions {
            true => transaction(row),
            false => json!(row.tx_hash.to_string()),
        });
    let uncles = header.ommers.values().iter().map(ToString::to_string);
    json!({
        "number": number(header.block_num.get()),
        "hash": header.block_hash.to_string(),
        "parentHash": header.parent_hash.to_string(),
        "timestamp": number(header.timestamp.as_unix_nanos() as u64 / 1_000_000_000),
        "sha3Uncles": header.ommers_hash.to_string(),
        "miner": header.miner.to_string(),
        "stateRoot": header.state_root.to_string(),
        "transactionsRoot": header.transactions_root.to_string(),
        "receiptsRoot": header.receipt_root.to_string(),
        "logsBloom": data(&header.logs_bloom),
        "difficulty": quantity(header.difficulty),
        "totalDifficulty": header.total_difficulty.map(quantity),
        "gasLimit": number(header.gas_limit),
        "gasUsed": number(header.gas_used),
        "extraData": data(&header.extra_data),
        "mixHash": header.mix_hash.to_string(),
        // Always 8 bytes, unlike a number.
        "nonce": format!("{:#018x}", header.nonce),
        "baseFeePerGas": header.base_fee_per_gas.map(quantity),
        "withdrawalsRoot": header.withdrawals_root.map(|root| root.to_string()),
        "blobGasUsed": header.blob_gas_used.map(number),
        "excessBlobGas": header.excess_blob_gas.map(number),
        "parentBeaconBlockRoot": header.parent_beacon_root.map(|root| root.to_string()),
        "requestsHash": header.requests_hash.map(|hash| hash.to_string()),
        "size": header.size.map(number),
        "uncles": uncles.collect::<Vec<_>>(),
        "transactions": transactions.collect::<Vec<_>>(),
    })
}

fn transaction(row: &Transaction) -> Value {
    let parity = u64::from(row.v_parity);
    let v = match (row.tx_type, row.chain_id) {
        (0, None) => 27 + parity,
        (0, Some(chain)) => 35 + 2 * chain + parity,
        _ => parity,
    };
    let mut json = json!({
        "blockHash": row.block_hash.to_string(),
        "blockNumber": number(row.block_num.get()),
        "transactionIndex": number(row.tx_index.into()),
        "hash": row.tx_hash.to_string(),
        "type": number(row.tx_type as u64),
        "from": row.from.to_string(),
        "to": row.to.map(|to| to.to_string()),
        "nonce": number(row.nonce),
        "gas": number(row.gas_limit),
        "gasPrice": row.gas_price.map(quantity),
        "value": big(row.value.get()),
        "input": data(&row.input),
        "r": word(row.r),
        "s": word(row.s),
        "v": number(v),
    });
    // Fields that a node leaves out, instead of writing null.
    let mut add = |field: &str, value: Option<Value>| {
        if let Some(value) = value {
            json[field] = value;
        }
    };
    add("yParity", (row.tx_type > 0).then(|| json!(number(parity))));
    add("chainId", row.chain_id.map(|chain| json!(number(chain))));
    add(
        "maxFeePerGas",
        row.max_fee_per_gas.map(|fee| json!(quantity(fee))),
    );
    add(
        "maxPriorityFeePerGas",
        row.max_priority_fee_per_gas.map(|fee| json!(quantity(fee))),
    );
    add(
        "maxFeePerBlobGas",
        row.max_fee_per_blob_gas.map(|fee| json!(quantity(fee))),
    );
    let access_list = row.access_list.as_ref().map(|items| {
        let items = items.values().iter().map(|item| {
            let keys = item.storage_keys.values().iter().map(ToString::to_string);
            json!({
                "address": item.address.to_string(),
                "storageKeys": keys.collect::<Vec<_>>(),
            })
        });
        items.collect()
    });
    add("accessList", access_list);
    let blobs = row.blob_versioned_hashes.as_ref().map(|hashes| {
        let hashes = hashes.values().iter();
        hashes.map(|hash| json!(hash.to_string())).collect()
    });
    add("blobVersionedHashes", blobs);
    let authorizations = row.authorization_list.as_ref().map(|items| {
        let items = items.values().iter().map(|item| {
            json!({
                "chainId": big(item.chain_id.get()),
                "address": item.address.to_string(),
                "nonce": number(item.nonce),
                "yParity": number(item.y_parity.into()),
                "r": word(item.r),
                "s": word(item.s),
            })
        });
        items.collect()
    });
    add("authorizationList", authorizations);
    json
}

/// The result of `eth_getBlockReceipts`.
pub fn receipts(rows: &BlockRows) -> Vec<Value> {
    let receipt = |row: &Transaction| {
        let logs = rows.logs.iter().filter(|log| log.tx_index == row.tx_index);
        let logs = logs.map(|log| {
            let topics = [log.topic0, log.topic1, log.topic2, log.topic3];
            let topics = topics.iter().flatten().map(ToString::to_string);
            json!({
                "blockHash": log.block_hash.to_string(),
                "blockNumber": number(log.block_num.get()),
                "transactionHash": log.tx_hash.to_string(),
                "transactionIndex": number(log.tx_index.into()),
                "logIndex": number(log.log_index.into()),
                "address": log.address.to_string(),
                "topics": topics.collect::<Vec<_>>(),
                "data": data(&log.data),
                "removed": false,
            })
        });
        let mut json = json!({
            "blockHash": row.block_hash.to_string(),
            "blockNumber": number(row.block_num.get()),
            "transactionHash": row.tx_hash.to_string(),
            "transactionIndex": number(row.tx_index.into()),
            "gasUsed": number(row.gas_used),
            "cumulativeGasUsed": number(row.cumulative_gas_used),
            "contractAddress": row.contract_address.map(|address| address.to_string()),
            "logs": logs.collect::<Vec<_>>(),
        });
        if let Some(status) = row.status {
            json["status"] = json!(number(status.into()));
        }
        if let Some(root) = row.state_root {
            json["root"] = json!(root.to_string());
        }
        if let Some(price) = row.effective_gas_price {
            json["effectiveGasPrice"] = json!(quantity(price));
        }
        if let Some(gas) = row.blob_gas_used {
            json["blobGasUsed"] = json!(number(gas));
        }
        if let Some(price) = row.blob_gas_price {
            json["blobGasPrice"] = json!(quantity(price));
        }
        json
    };
    rows.transactions.iter().map(receipt).collect()
}

/// The result of `trace_block`.
pub fn traces(rows: &BlockRows) -> Vec<Value> {
    rows.traces.iter().map(trace).collect()
}

fn trace(row: &Trace) -> Value {
    let action = match row.trace_type.as_str() {
        "call" => json!({
            "callType": row.call_type,
            "from": row.from.map(|from| from.to_string()),
            "to": row.to.map(|to| to.to_string()),
            "value": big(row.value.get()),
            "gas": row.gas.map(number),
            "input": row.input.as_deref().map(data),
        }),
        "create" => json!({
            "creationMethod": row.creation_method,
            "from": row.from.map(|from| from.to_string()),
            "value": big(row.value.get()),
            "gas": row.gas.map(number),
            "init": row.init.as_deref().map(data),
        }),
        "suicide" => json!({
            "address": row.from.map(|from| from.to_string()),
            "refundAddress": row.to.map(|to| to.to_string()),
            "balance": big(row.value.get()),
        }),
        _ => json!({
            "author": row.to.map(|to| to.to_string()),
            "rewardType": row.reward_type,
            "value": big(row.value.get()),
        }),
    };
    let result = row.gas_used.map(|gas_used| {
        let mut result = json!({ "gasUsed": number(gas_used) });
        if let Some(output) = &row.output {
            result["output"] = json!(data(output));
        }
        if let Some(code) = &row.code {
            result["code"] = json!(data(code));
        }
        if let Some(address) = row.created_address {
            result["address"] = json!(address.to_string());
        }
        result
    });
    // The positions are numbers, unlike in every other answer.
    let mut json = json!({
        "action": action,
        "blockHash": row.block_hash.to_string(),
        "blockNumber": row.block_num.get(),
        "result": result,
        "subtraces": row.subtraces,
        "traceAddress": row.trace_address.values(),
        "type": row.trace_type,
    });
    if let Some(hash) = row.tx_hash {
        json["transactionHash"] = json!(hash.to_string());
        json["transactionPosition"] = json!(row.tx_index);
    }
    if let Some(error) = &row.error {
        json["error"] = json!(error);
    }
    json
}

pub fn number(value: u64) -> String {
    format!("{value:#x}")
}

fn big(value: U256) -> String {
    format!("{value:#x}")
}

fn quantity(value: Quantity) -> String {
    format!("{:#x}", value.get())
}

/// A number of the signature, which nodes write without leading zeros.
fn word(value: Word) -> String {
    big(U256::from_be_bytes(*value.as_bytes()))
}

fn data(bytes: &[u8]) -> String {
    let digits: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!("0x{digits}")
}
