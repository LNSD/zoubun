//! A row of the `traces` table: an entry of the call tree of a transaction, or a reward.

use zoubun_extractor_evm_rpc::numeric::Uint256;
use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Timestamp,
        TxHash,
    },
    typed_arrow::{
        self,
        List,
    },
};

/// A call, a contract creation, a self-destruct or a reward.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
pub struct Trace {
    /// The height of the block that holds the entry.
    pub block_num: BlockNum,
    /// The hash of that block.
    pub block_hash: BlockHash,
    /// When that block was produced.
    pub timestamp: Timestamp,
    /// The hash of the transaction. Null for a reward.
    pub tx_hash: Option<TxHash>,
    /// The position of that transaction in the block, from 0. Null for a reward.
    pub tx_index: Option<u32>,
    /// The position in the answer for the block, from 0.
    pub trace_index: u32,
    /// The path from the top entry of the transaction.
    pub trace_address: List<u32>,
    /// How many entries are directly under this one.
    pub subtraces: u32,
    /// `call`, `create`, `suicide` or `reward`.
    #[record(name = "type")]
    pub trace_type: String,
    /// The kind of call.
    pub call_type: Option<String>,
    /// The caller, the creator, or the contract that self-destructs.
    pub from: Option<Address>,
    /// The account called, the one that gets the refund, or the author that is rewarded.
    pub to: Option<Address>,
    /// The wei sent, endowed, refunded or rewarded.
    pub value: Uint256,
    /// The gas given.
    pub gas: Option<u64>,
    /// The gas used.
    pub gas_used: Option<u64>,
    /// The call data.
    pub input: Option<Vec<u8>>,
    /// The code that creates the contract.
    pub init: Option<Vec<u8>>,
    /// The bytes returned.
    pub output: Option<Vec<u8>>,
    /// The code of the contract created.
    pub code: Option<Vec<u8>>,
    /// The contract created.
    pub created_address: Option<Address>,
    /// The instruction that created it.
    pub creation_method: Option<String>,
    /// What the reward is for.
    pub reward_type: Option<String>,
    /// Why the entry failed itself.
    pub error: Option<String>,
    /// Whether neither it nor an entry above it failed.
    pub status: bool,
}
