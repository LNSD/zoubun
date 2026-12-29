//! The items of the columns that hold lists of more than one value.

use zoubun_schema::{
    block::{
        Address,
        Word,
    },
    typed_arrow::{
        self,
        List,
    },
};

use crate::numeric::Uint256;

/// An account of an access list, and the storage of it that the transaction declares.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
pub struct AccessListItem {
    /// The account.
    pub address: Address,
    /// The keys of its storage slots.
    pub storage_keys: List<Word>,
}

/// A signed EIP-7702 delegation, exactly as the transaction carries it.
///
/// The chain skips an invalid delegation and still includes the transaction. So any number that
/// the encoding allows can be here, not only those that a valid delegation has.
#[derive(Debug, Clone, PartialEq, typed_arrow::Record)]
pub struct Authorization {
    /// The chain the delegation is for. 0 for any chain.
    pub chain_id: Uint256,
    /// The contract whose code the signer takes on.
    pub address: Address,
    /// The nonce the signer must have.
    pub nonce: u64,
    /// The parity of the signature. A valid one is 0 or 1.
    pub y_parity: u8,
    /// The `r` of the signature, as a big-endian number.
    pub r: Word,
    /// The `s` of the signature, as a big-endian number.
    pub s: Word,
}
