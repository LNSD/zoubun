//! The fields of a transaction: one row for each, with the outcome from its receipt.

use ruint::aliases::U256;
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
    typed_arrow::List,
};

use super::field::{
    ContentError,
    Field,
    list,
    nullable,
    optional_quantity,
    required,
    shared,
    timestamp,
    word,
};
use crate::{
    decode::Extracted,
    nested::{
        AccessListItem,
        Authorization,
    },
    numeric::{
        Quantity,
        Uint256,
    },
    wire::{
        Hex,
        RawAccessListItem,
        RawAuthorization,
        RawHeader,
        RawReceipt,
        RawTransaction,
        RawTransactions,
    },
};

pub static TRANSACTION: [Field; 31] = [
    shared!(block_num: BlockNum, transactions, |row| Ok(row.header.link().number)),
    shared!(block_hash: BlockHash, transactions, |row| Ok(row.header.link().hash)),
    shared!(timestamp: Timestamp, transactions, |row| timestamp(row.header)),
    required!("tx_index": u32, GetBlock, transactions, |row| Ok(row.index)),
    required!("tx_hash": TxHash, GetBlock, transactions, |row| Ok(row.raw.hash.0)),
    nullable!("to": Address, GetBlock, transactions, |row| Ok(row.raw.to.map(|to| to.0))),
    required!("nonce": u64, GetBlock, transactions, |row| Ok(row.raw.nonce.0)),
    nullable!("gas_price": Quantity, GetBlock, transactions, |row| {
        optional_quantity("gasPrice", row.raw.gas_price)
    }),
    required!("gas_limit": u64, GetBlock, transactions, |row| Ok(row.raw.gas.0)),
    required!("value": Uint256, GetBlock, transactions, |row| Ok(Uint256::new(row.raw.value.0))),
    required!("input": Vec<u8>, GetBlock, transactions, |row| Ok(&row.raw.input.0)),
    required!("r": Word, GetBlock, transactions, |row| Ok(word(row.raw.r))),
    required!("s": Word, GetBlock, transactions, |row| Ok(word(row.raw.s))),
    required!("v_parity": bool, GetBlock, transactions, |row| parity(row.raw)),
    nullable!("chain_id": u64, GetBlock, transactions, |row| signed_for(row.raw)),
    required!("gas_used": u64, GetReceipts, transactions, |row| Ok(row.receipt().gas_used.0)),
    required!("type": i32, GetBlock, transactions, |row| {
        let kind = kind(row.raw);
        i32::try_from(kind).map_err(|_| ContentError::TransactionType(kind))
    }),
    nullable!("max_fee_per_gas": Quantity, GetBlock, transactions, |row| {
        optional_quantity("maxFeePerGas", row.raw.max_fee_per_gas)
    }),
    nullable!("max_priority_fee_per_gas": Quantity, GetBlock, transactions, |row| {
        optional_quantity("maxPriorityFeePerGas", row.raw.max_priority_fee_per_gas)
    }),
    nullable!("max_fee_per_blob_gas": Quantity, GetBlock, transactions, |row| {
        optional_quantity("maxFeePerBlobGas", row.raw.max_fee_per_blob_gas)
    }),
    required!("from": Address, GetBlock, transactions, |row| Ok(row.raw.from.0)),
    nullable!("status": bool, GetReceipts, transactions, |row| match row.receipt().status {
        None => Ok(None),
        Some(Hex(0)) => Ok(Some(false)),
        Some(Hex(1)) => Ok(Some(true)),
        Some(Hex(status)) => Err(ContentError::Status(status)),
    }),
    nullable!("state_root": Digest, GetReceipts, transactions, |row| {
        Ok(row.receipt().root.map(|root| root.0))
    }),
    nullable!("access_list": List<AccessListItem>, GetBlock, transactions, |row| {
        Ok(row.raw.access_list.as_deref().map(access_list))
    }),
    nullable!("blob_versioned_hashes": List<Digest>, GetBlock, transactions, |row| {
        Ok(row.raw.blob_versioned_hashes.as_deref().map(list))
    }),
    nullable!("authorization_list": List<Authorization>, GetBlock, transactions, |row| {
        let items = row.raw.authorization_list.as_deref();
        items.map(authorization_list).transpose()
    }),
    required!("cumulative_gas_used": u64, GetReceipts, transactions, |row| {
        Ok(row.receipt().cumulative_gas_used.0)
    }),
    nullable!("effective_gas_price": Quantity, GetReceipts, transactions, |row| {
        optional_quantity("effectiveGasPrice", row.receipt().effective_gas_price)
    }),
    nullable!("contract_address": Address, GetReceipts, transactions, |row| {
        Ok(row.receipt().contract_address.map(|address| address.0))
    }),
    nullable!("blob_gas_used": u64, GetReceipts, transactions, |row| {
        Ok(row.receipt().blob_gas_used.map(|gas| gas.0))
    }),
    nullable!("blob_gas_price": Quantity, GetReceipts, transactions, |row| {
        optional_quantity("blobGasPrice", row.receipt().blob_gas_price)
    }),
];

struct Row<'a> {
    header: &'a RawHeader,
    index: u32,
    raw: &'a RawTransaction,
    receipt: Option<&'a RawReceipt>,
}

impl Row<'_> {
    fn receipt(&self) -> &RawReceipt {
        // SAFETY: every field that calls this must be marked `GetReceipts`. A plan with such a field
        // asks for the receipts, and there is one for each transaction.
        self.receipt.expect("the receipts should be asked for")
    }
}

fn transactions(block: &Extracted) -> impl Iterator<Item = Row<'_>> {
    let RawTransactions::Whole(transactions) = &block.transactions else {
        // SAFETY: a plan with a table of transactions asks for whole ones.
        panic!("the transactions should be asked for");
    };
    let receipts = block.receipts.as_deref();
    let transactions = (0..).zip(transactions).enumerate();
    transactions.map(move |(place, (index, raw))| Row {
        header: &block.header,
        index,
        raw,
        receipt: receipts.map(|receipts| &receipts[place]),
    })
}

fn kind(raw: &RawTransaction) -> u64 {
    raw.r#type.map_or(0, |kind| kind.0)
}

/// Whether the `y` of the signature is odd.
///
/// A legacy transaction has both the parity and the chain in `v`: 27 or 28 for any chain, and since
/// EIP-155 the chain ID twice, plus 35 or 36.
fn parity(raw: &RawTransaction) -> Result<bool, ContentError> {
    let parity = if kind(raw) == 0 {
        v(raw).and_then(|v| match v {
            27 | 28 => Some(v == 28),
            35.. => Some(v % 2 == 0),
            _ => None,
        })
    } else {
        let parity = raw.y_parity.map(|parity| u128::from(parity.0));
        let parity = parity.or_else(|| v(raw)).filter(|parity| *parity <= 1);
        parity.map(|parity| parity == 1)
    };
    parity.ok_or(ContentError::Signature(raw.hash.0))
}

/// The chain that the signature is for. Nodes also report a chain ID for a legacy transaction that
/// is for any chain, which it does not sign.
fn signed_for(raw: &RawTransaction) -> Result<Option<u64>, ContentError> {
    let chain = if kind(raw) == 0 {
        v(raw).and_then(|v| match v {
            27 | 28 => Some(None),
            35.. => u64::try_from((v - 35) / 2).ok().map(Some),
            _ => None,
        })
    } else {
        raw.chain_id.map(|chain| Some(chain.0))
    };
    chain.ok_or(ContentError::Signature(raw.hash.0))
}

fn v(raw: &RawTransaction) -> Option<u128> {
    raw.v.and_then(|v: Hex<U256>| u128::try_from(v.0).ok())
}

fn access_list(items: &[RawAccessListItem]) -> List<AccessListItem> {
    let items = items.iter().map(|item| AccessListItem {
        address: item.address.0,
        storage_keys: list(&item.storage_keys),
    });
    List::new(items.collect())
}

fn authorization_list(items: &[RawAuthorization]) -> Result<List<Authorization>, ContentError> {
    let items = items.iter().map(|item| {
        let parity = item.y_parity.0;
        Ok(Authorization {
            chain_id: Uint256::new(item.chain_id.0),
            address: item.address.0,
            nonce: item.nonce.0,
            y_parity: u8::try_from(parity).map_err(|_| ContentError::Parity(parity))?,
            r: word(item.r),
            s: word(item.s),
        })
    });
    items.collect::<Result<_, _>>().map(List::new)
}
