//! A row of the `logs` table: an event that a contract emitted.

use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Timestamp,
        TxHash,
        Word,
    },
    typed_arrow,
};

/// An event that a contract emitted.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
pub struct Log {
    /// The height of the block that holds the log.
    pub block_num: BlockNum,
    /// The hash of that block.
    pub block_hash: BlockHash,
    /// When that block was produced.
    pub timestamp: Timestamp,
    /// The hash of the transaction that emitted the log.
    pub tx_hash: TxHash,
    /// The position of that transaction in the block, from 0.
    pub tx_index: u32,
    /// The position of the log in the block, not in the transaction, from 0.
    pub log_index: u32,
    /// The contract that emitted the log.
    pub address: Address,
    /// The first topic: the hash of the event signature, unless the event is anonymous.
    pub topic0: Option<Word>,
    /// The second topic.
    pub topic1: Option<Word>,
    /// The third topic.
    pub topic2: Option<Word>,
    /// The fourth topic.
    pub topic3: Option<Word>,
    /// The arguments that are not topics, ABI-encoded.
    pub data: Vec<u8>,
}
