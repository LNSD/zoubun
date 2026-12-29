//! A row of the `blocks` table: the header of a block.

use zoubun_extractor_evm_rpc::numeric::Quantity;
use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Digest,
        Timestamp,
    },
    typed_arrow::{
        self,
        List,
    },
};

/// The header of a block.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
pub struct Block {
    /// The height of the block.
    pub block_num: BlockNum,
    /// The hash of the block itself.
    pub block_hash: BlockHash,
    /// When the block was produced.
    pub timestamp: Timestamp,
    /// The hash of the block before it.
    pub parent_hash: BlockHash,
    /// The hash of the list of uncles.
    pub ommers_hash: Digest,
    /// The account that receives the fees.
    pub miner: Address,
    /// The root of the state after the block.
    pub state_root: Digest,
    /// The root of the transactions.
    pub transactions_root: Digest,
    /// The root of the receipts.
    pub receipt_root: Digest,
    /// The bloom filter over the logs, 256 bytes.
    pub logs_bloom: Vec<u8>,
    /// The difficulty. Zero since proof of stake.
    pub difficulty: Quantity,
    /// The sum of the difficulties up to the block. Null if the node does not report it.
    pub total_difficulty: Option<Quantity>,
    /// The most gas the block may use.
    pub gas_limit: u64,
    /// The gas its transactions used.
    pub gas_used: u64,
    /// Bytes the producer chose.
    pub extra_data: Vec<u8>,
    /// The proof-of-work mix, or the random value of the beacon chain since proof of stake.
    pub mix_hash: Digest,
    /// The proof-of-work nonce. The chain holds 8 bytes, read here as a big-endian number.
    pub nonce: u64,
    /// The base fee in wei. Null before London.
    pub base_fee_per_gas: Option<Quantity>,
    /// The root of the withdrawals. Null before Shanghai.
    pub withdrawals_root: Option<Digest>,
    /// The blob gas its transactions used. Null before Cancun.
    pub blob_gas_used: Option<u64>,
    /// The blob gas above the target, carried from block to block. Null before Cancun.
    pub excess_blob_gas: Option<u64>,
    /// The root of the parent beacon block. Null before Cancun.
    pub parent_beacon_root: Option<Digest>,
    /// The hash of the requests to the beacon chain. Null before Prague.
    pub requests_hash: Option<Digest>,
    /// The size of the encoded block in bytes. Null if the node does not report it.
    pub size: Option<u64>,
    /// The hashes of the uncles. Empty if there are none.
    pub ommers: List<BlockHash>,
    /// How many transactions the block has.
    pub tx_count: u32,
}
