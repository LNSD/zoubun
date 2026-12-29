//! The fields of a block: one row.

use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Digest,
        Timestamp,
    },
    typed_arrow::List,
};

use super::field::{
    Field,
    list,
    nullable,
    optional_quantity,
    quantity,
    required,
    shared,
    timestamp,
};
use crate::{
    decode::Extracted,
    numeric::Quantity,
    wire::{
        RawHeader,
        RawTransactions,
    },
};

pub static BLOCK: [Field; 26] = [
    shared!(block_num: BlockNum, headers, |block| Ok(block.link().number)),
    shared!(block_hash: BlockHash, headers, |block| Ok(block.link().hash)),
    shared!(timestamp: Timestamp, headers, timestamp),
    required!("parent_hash": BlockHash, GetBlock, headers, |block| Ok(block.link().parent_hash)),
    required!("ommers_hash": Digest, GetBlock, headers, |block| Ok(block.sha3_uncles.0)),
    required!("miner": Address, GetBlock, headers, |block| Ok(block.miner.0)),
    required!("state_root": Digest, GetBlock, headers, |block| Ok(block.state_root.0)),
    required!("transactions_root": Digest, GetBlock, headers, |block| {
        Ok(block.transactions_root.0)
    }),
    required!("receipt_root": Digest, GetBlock, headers, |block| Ok(block.receipts_root.0)),
    required!("logs_bloom": Vec<u8>, GetBlock, headers, |block| Ok(&block.logs_bloom.0)),
    required!("difficulty": Quantity, GetBlock, headers, |block| {
        quantity("difficulty", block.difficulty)
    }),
    nullable!("total_difficulty": Quantity, GetBlock, headers, |block| {
        optional_quantity("totalDifficulty", block.total_difficulty)
    }),
    required!("gas_limit": u64, GetBlock, headers, |block| Ok(block.gas_limit.0)),
    required!("gas_used": u64, GetBlock, headers, |block| Ok(block.gas_used.0)),
    required!("extra_data": Vec<u8>, GetBlock, headers, |block| Ok(&block.extra_data.0)),
    required!("mix_hash": Digest, GetBlock, headers, |block| Ok(block.mix_hash.0)),
    required!("nonce": u64, GetBlock, headers, |block| Ok(block.nonce.0)),
    nullable!("base_fee_per_gas": Quantity, GetBlock, headers, |block| {
        optional_quantity("baseFeePerGas", block.base_fee_per_gas)
    }),
    nullable!("withdrawals_root": Digest, GetBlock, headers, |block| {
        Ok(block.withdrawals_root.map(|root| root.0))
    }),
    nullable!("blob_gas_used": u64, GetBlock, headers, |block| {
        Ok(block.blob_gas_used.map(|gas| gas.0))
    }),
    nullable!("excess_blob_gas": u64, GetBlock, headers, |block| {
        Ok(block.excess_blob_gas.map(|gas| gas.0))
    }),
    nullable!("parent_beacon_root": Digest, GetBlock, headers, |block| {
        Ok(block.parent_beacon_block_root.map(|root| root.0))
    }),
    nullable!("requests_hash": Digest, GetBlock, headers, |block| {
        Ok(block.requests_hash.map(|hash| hash.0))
    }),
    nullable!("size": u64, GetBlock, headers, |block| Ok(block.size.map(|size| size.0))),
    required!("ommers": List<BlockHash>, GetBlock, headers, |block| Ok(list(&block.uncles))),
    required!("tx_count": u32, GetBlock, blocks, |block| Ok(tx_count(&block.transactions))),
];

fn headers(block: &Extracted) -> impl Iterator<Item = &RawHeader> {
    std::iter::once(&block.header)
}

fn blocks(block: &Extracted) -> impl Iterator<Item = &Extracted> {
    std::iter::once(block)
}

fn tx_count(transactions: &RawTransactions) -> u32 {
    let count = match transactions {
        RawTransactions::Whole(whole) => whole.len(),
        RawTransactions::Hashes(hashes) => hashes.len(),
    };
    // SAFETY: a hash is 66 characters of the reply, so 2^32 of them are past 280 GB.
    u32::try_from(count).expect("a reply should have less than 2^32 transactions")
}
