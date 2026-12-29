//! The JSON of a node, field by field, before anything is compared with anything.

use ruint::aliases::U256;
use serde::{
    Deserialize,
    Deserializer,
    de::Error as _,
};
use zoubun_schema::block::{
    Address,
    BlockHash,
    BlockNum,
    Digest,
    FixedBytes,
    TxHash,
    Word,
};

use crate::link::Link;

/// How much of a rejected text an error repeats. Call data can have megabytes.
const SHOWN: usize = 80;

/// A value that JSON-RPC writes as text: `0x` and hexadecimal digits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Hex<T>(pub T);

/// What the digits of a [`Hex`] stand for.
pub trait FromHex: Sized {
    /// What the digits have to be, for the error.
    const EXPECTED: &'static str;

    /// Reads the digits after `0x`.
    fn from_digits(digits: &str) -> Option<Self>;
}

impl FromHex for u64 {
    const EXPECTED: &'static str = "a hexadecimal number of 64 bits";

    fn from_digits(digits: &str) -> Option<Self> {
        // The parser also takes a sign. An empty text fails in it.
        let signed = digits.starts_with('+');
        (!signed).then(|| Self::from_str_radix(digits, 16).ok())?
    }
}

impl FromHex for U256 {
    const EXPECTED: &'static str = "a hexadecimal number of 256 bits";

    fn from_digits(digits: &str) -> Option<Self> {
        // The parser also takes an empty text and underscores.
        let valid = !digits.is_empty() && digits.bytes().all(|digit| digit.is_ascii_hexdigit());
        valid.then(|| Self::from_str_radix(digits, 16).ok())?
    }
}

impl FromHex for Vec<u8> {
    const EXPECTED: &'static str = "bytes of two hexadecimal digits each";

    fn from_digits(digits: &str) -> Option<Self> {
        let (pairs, rest) = digits.as_bytes().as_chunks();
        let nibble = |digit: u8| char::from(digit).to_digit(16);
        let bytes = pairs.iter().map(|[high, low]| {
            // Two values below 16 make one below 256.
            Some((nibble(*high)? << 4 | nibble(*low)?) as u8)
        });
        rest.is_empty().then(|| bytes.collect())?
    }
}

impl<const N: usize, K> FromHex for FixedBytes<N, K> {
    const EXPECTED: &'static str = "a hexadecimal hash, word or address of the right width";

    fn from_digits(digits: &str) -> Option<Self> {
        // The error of `Hex` shows the text, from which the reason is plain.
        digits.parse().ok()
    }
}

impl<'de, T: FromHex> Deserialize<'de> for Hex<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        let value = text.strip_prefix("0x").and_then(T::from_digits);
        value.map(Self).ok_or_else(|| {
            let shown: String = text.chars().take(SHOWN).collect();
            D::Error::custom(format_args!("'{shown}' is not {}", T::EXPECTED))
        })
    }
}

/// The part of a header that places the block on the chain.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawLink {
    number: Hex<u64>,
    hash: Hex<BlockHash>,
    parent_hash: Hex<BlockHash>,
}

impl From<RawLink> for Link {
    fn from(raw: RawLink) -> Self {
        Self {
            number: BlockNum::new(raw.number.0),
            hash: raw.hash.0,
            parent_hash: raw.parent_hash.0,
        }
    }
}

/// A block with `T` for each transaction: a whole [`RawTransaction`], or only the hash.
#[derive(Debug, serde::Deserialize)]
pub struct RawBlock<T> {
    #[serde(flatten)]
    pub header: RawHeader,
    pub transactions: Vec<T>,
}

/// The transactions of a block, as they were asked for.
#[derive(Debug)]
pub enum RawTransactions {
    Whole(Vec<RawTransaction>),
    Hashes(Vec<Hex<TxHash>>),
}

/// The header of a block.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawHeader {
    number: Hex<u64>,
    hash: Hex<BlockHash>,
    parent_hash: Hex<BlockHash>,
    pub timestamp: Hex<u64>,
    pub sha3_uncles: Hex<Digest>,
    pub miner: Hex<Address>,
    pub state_root: Hex<Digest>,
    pub transactions_root: Hex<Digest>,
    pub receipts_root: Hex<Digest>,
    pub logs_bloom: Hex<Vec<u8>>,
    pub difficulty: Hex<U256>,
    pub total_difficulty: Option<Hex<U256>>,
    pub gas_limit: Hex<u64>,
    pub gas_used: Hex<u64>,
    pub extra_data: Hex<Vec<u8>>,
    pub mix_hash: Hex<Digest>,
    pub nonce: Hex<u64>,
    pub base_fee_per_gas: Option<Hex<U256>>,
    pub withdrawals_root: Option<Hex<Digest>>,
    pub blob_gas_used: Option<Hex<u64>>,
    pub excess_blob_gas: Option<Hex<u64>>,
    pub parent_beacon_block_root: Option<Hex<Digest>>,
    pub requests_hash: Option<Hex<Digest>>,
    pub size: Option<Hex<u64>>,
    pub uncles: Vec<Hex<BlockHash>>,
}

impl RawHeader {
    /// What places the block on the chain.
    pub fn link(&self) -> Link {
        Link {
            number: BlockNum::new(self.number.0),
            hash: self.hash.0,
            parent_hash: self.parent_hash.0,
        }
    }
}

/// A transaction as a block lists it.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawTransaction {
    pub hash: Hex<TxHash>,
    pub block_hash: Hex<BlockHash>,
    pub transaction_index: Hex<u64>,
    /// Missing on nodes from before EIP-2718.
    pub r#type: Option<Hex<u64>>,
    pub from: Hex<Address>,
    pub to: Option<Hex<Address>>,
    pub nonce: Hex<u64>,
    pub gas: Hex<u64>,
    pub gas_price: Option<Hex<U256>>,
    pub max_fee_per_gas: Option<Hex<U256>>,
    pub max_priority_fee_per_gas: Option<Hex<U256>>,
    pub max_fee_per_blob_gas: Option<Hex<U256>>,
    pub value: Hex<U256>,
    pub input: Hex<Vec<u8>>,
    pub r: Hex<U256>,
    pub s: Hex<U256>,
    pub v: Option<Hex<U256>>,
    pub y_parity: Option<Hex<u64>>,
    pub chain_id: Option<Hex<u64>>,
    pub access_list: Option<Vec<RawAccessListItem>>,
    pub blob_versioned_hashes: Option<Vec<Hex<Digest>>>,
    pub authorization_list: Option<Vec<RawAuthorization>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawAccessListItem {
    pub address: Hex<Address>,
    pub storage_keys: Vec<Hex<Word>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawAuthorization {
    pub chain_id: Hex<U256>,
    pub address: Hex<Address>,
    pub nonce: Hex<u64>,
    pub y_parity: Hex<u64>,
    pub r: Hex<U256>,
    pub s: Hex<U256>,
}

/// The outcome of a transaction.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawReceipt {
    pub transaction_hash: Hex<TxHash>,
    pub transaction_index: Hex<u64>,
    pub block_hash: Hex<BlockHash>,
    pub gas_used: Hex<u64>,
    pub status: Option<Hex<u64>>,
    pub root: Option<Hex<Digest>>,
    pub cumulative_gas_used: Hex<u64>,
    pub effective_gas_price: Option<Hex<U256>>,
    pub contract_address: Option<Hex<Address>>,
    pub blob_gas_used: Option<Hex<u64>>,
    pub blob_gas_price: Option<Hex<U256>>,
    pub logs: Vec<RawLog>,
}

/// An entry of the call tree of a transaction, or a reward of the block.
///
/// Unlike everywhere else, the counts and positions are numbers in the JSON.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawTrace {
    pub block_hash: Hex<BlockHash>,
    /// Missing for a reward, as is the position.
    pub transaction_hash: Option<Hex<TxHash>>,
    pub transaction_position: Option<u32>,
    pub trace_address: Vec<u32>,
    pub subtraces: u32,
    #[serde(flatten)]
    pub action: RawAction,
    pub result: Option<RawTraceResult>,
    pub error: Option<String>,
}

/// What an entry did.
#[derive(Debug, serde::Deserialize)]
#[serde(tag = "type", content = "action", rename_all = "lowercase")]
pub enum RawAction {
    Call(RawCall),
    Create(RawCreate),
    #[serde(alias = "selfdestruct")]
    Suicide(RawSuicide),
    Reward(RawReward),
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawCall {
    pub call_type: String,
    pub from: Hex<Address>,
    pub to: Hex<Address>,
    pub value: Hex<U256>,
    pub gas: Hex<u64>,
    pub input: Hex<Vec<u8>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawCreate {
    /// Missing on nodes that do not tell `create2` apart.
    pub creation_method: Option<String>,
    pub from: Hex<Address>,
    pub value: Hex<U256>,
    pub gas: Hex<u64>,
    pub init: Hex<Vec<u8>>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawSuicide {
    pub address: Hex<Address>,
    pub refund_address: Hex<Address>,
    pub balance: Hex<U256>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawReward {
    pub author: Hex<Address>,
    pub reward_type: String,
    pub value: Hex<U256>,
}

/// What came of a call or a create. One that failed can have a part of it.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawTraceResult {
    pub gas_used: Hex<u64>,
    pub output: Option<Hex<Vec<u8>>>,
    pub code: Option<Hex<Vec<u8>>>,
    pub address: Option<Hex<Address>>,
}

/// An event in a receipt.
#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RawLog {
    pub block_hash: Hex<BlockHash>,
    pub transaction_hash: Hex<TxHash>,
    pub transaction_index: Hex<u64>,
    pub log_index: Hex<u64>,
    pub address: Hex<Address>,
    pub topics: Vec<Hex<Word>>,
    pub data: Hex<Vec<u8>>,
    #[serde(default)]
    pub removed: bool,
}
