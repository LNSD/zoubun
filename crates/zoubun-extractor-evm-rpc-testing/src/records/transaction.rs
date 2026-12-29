//! A row of the `transactions` table: a transaction and the outcome in its receipt.

use zoubun_extractor_evm_rpc::{
    nested::{
        AccessListItem,
        Authorization,
    },
    numeric::{
        Quantity,
        Uint256,
    },
};
use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Digest,
        Timestamp,
        TxHash,
        Word,
    },
    typed_arrow::{
        self,
        List,
    },
};

/// A transaction in a block, with the outcome from its receipt.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
pub struct Transaction {
    /// The height of the block that holds the transaction.
    pub block_num: BlockNum,
    /// The hash of that block.
    pub block_hash: BlockHash,
    /// When that block was produced.
    pub timestamp: Timestamp,
    /// The position in the block, from 0.
    pub tx_index: u32,
    /// The hash of the transaction.
    pub tx_hash: TxHash,
    /// The account called. Null if the transaction creates a contract.
    pub to: Option<Address>,
    /// How many transactions the sender sent before.
    pub nonce: u64,
    /// The price per gas in wei, as the node reports it. Null if it reports none.
    pub gas_price: Option<Quantity>,
    /// The most gas the transaction may use.
    pub gas_limit: u64,
    /// The wei sent to the account called.
    pub value: Uint256,
    /// The call data, or the code that creates the contract.
    pub input: Vec<u8>,
    /// The `r` of the signature, as a big-endian number.
    pub r: Word,
    /// The `s` of the signature, as a big-endian number.
    pub s: Word,
    /// Whether the `y` of the signature is odd.
    pub v_parity: bool,
    /// The chain the signature is for. Null if it is valid on any chain, as before EIP-155.
    pub chain_id: Option<u64>,
    /// The gas the transaction used.
    pub gas_used: u64,
    /// The EIP-2718 type. 0 for a legacy transaction.
    #[record(name = "type")]
    pub tx_type: i32,
    /// The most wei per gas in total. Null before EIP-1559 types.
    pub max_fee_per_gas: Option<Quantity>,
    /// The most wei per gas for the producer. Null before EIP-1559 types.
    pub max_priority_fee_per_gas: Option<Quantity>,
    /// The most wei per blob gas. Null unless the transaction carries blobs.
    pub max_fee_per_blob_gas: Option<Quantity>,
    /// The sender.
    pub from: Address,
    /// Whether the transaction succeeded. Null before Byzantium, whose receipts have `state_root`
    /// in its place and do not tell.
    pub status: Option<bool>,
    /// The root of the state after the transaction. Null since Byzantium.
    pub state_root: Option<Digest>,
    /// The storage declared in advance. Null if the type has no such list.
    pub access_list: Option<List<AccessListItem>>,
    /// The versioned hashes of the blobs. Null if the type has no such list.
    pub blob_versioned_hashes: Option<List<Digest>>,
    /// The delegations of EIP-7702. Null if the type has no such list.
    pub authorization_list: Option<List<Authorization>>,
    /// The gas used in the block up to and including the transaction.
    pub cumulative_gas_used: u64,
    /// The wei per gas that the sender paid. Null if the node does not report it.
    pub effective_gas_price: Option<Quantity>,
    /// The contract that the transaction created. Null if it creates none.
    pub contract_address: Option<Address>,
    /// The blob gas the transaction used. Null unless it carries blobs.
    pub blob_gas_used: Option<u64>,
    /// The price per blob gas in wei, as the node reports it. Null if it reports none.
    pub blob_gas_price: Option<Quantity>,
}
