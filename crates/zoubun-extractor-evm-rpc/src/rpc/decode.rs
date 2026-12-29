//! From the JSON of one block to rows, once everything in it agrees.
//!
//! A block and its receipts are two answers. Between them the chain can move, and behind one URL
//! two nodes may answer. So the receipts are used only if they are those of the block. That kind of
//! failure is a [`Contradiction`], which goes away when both are read again. A [`ContentError`] is a
//! value that no row can hold, and stays.

use arrow_array::RecordBatch;
use ruint::aliases::U256;
use zoubun_schema::{
    block::{
        BlockHash,
        BlockNum,
        Timestamp,
        TxHash,
        Word,
        timestamp::TimestampRangeError,
    },
    typed_arrow::List,
};

use super::wire::{
    Hex,
    RawBlock,
    RawLog,
    RawReceipt,
    RawTransaction,
};
use crate::{
    link::Link,
    numeric::{
        Quantity,
        QuantityRangeError,
        Uint256,
    },
    records::{
        AccessListItem,
        Authorization,
        Block,
        Log,
        Transaction,
        to_batch,
    },
    table::BlockRows,
};

/// The rows of one block for each table, once its two answers agree.
pub fn block_rows(
    mut raw: RawBlock,
    receipts: Vec<RawReceipt>,
) -> Result<BlockRows, UnusableBlock> {
    let link = raw.link();
    let transactions = std::mem::take(&mut raw.transactions);
    let hashes = match_transactions(link.hash, &transactions);
    let hashes = hashes.map_err(UnusableBlock::Contradiction)?;
    let receipts = match_receipts(link.hash, &hashes, receipts);
    let receipts = receipts.map_err(UnusableBlock::Contradiction)?;
    let rows = || {
        let time = timestamp(raw.timestamp, link.number)?;
        let blocks = Some(header_row(raw)?);
        let transactions = transaction_rows(link, time, transactions, &receipts)?;
        let logs = log_rows(link, time, receipts)?;
        Ok(BlockRows::new(link, [blocks, transactions, logs]))
    };
    rows().map_err(UnusableBlock::Content)
}

/// Why no rows were made of the answers for a block.
#[derive(Debug, thiserror::Error)]
pub enum UnusableBlock {
    /// The answers are not about the same block
    #[error("the answers for the block contradict each other")]
    Contradiction(#[source] Contradiction),

    /// The block holds a value that no row can hold
    #[error("the block cannot be stored")]
    Content(#[source] ContentError),
}

/// The row of the `blocks` table.
fn header_row(raw: RawBlock) -> Result<RecordBatch, ContentError> {
    let link = raw.link();
    let row = Block {
        block_num: link.number,
        timestamp: timestamp(raw.timestamp, link.number)?,
        hash: link.hash,
        parent_hash: link.parent_hash,
        ommers_hash: raw.sha3_uncles.0,
        miner: raw.miner.0,
        state_root: raw.state_root.0,
        transactions_root: raw.transactions_root.0,
        receipt_root: raw.receipts_root.0,
        logs_bloom: raw.logs_bloom.0,
        difficulty: quantity("difficulty", raw.difficulty)?,
        total_difficulty: optional_quantity("totalDifficulty", raw.total_difficulty)?,
        gas_limit: raw.gas_limit.0,
        gas_used: raw.gas_used.0,
        extra_data: raw.extra_data.0,
        mix_hash: raw.mix_hash.0,
        nonce: raw.nonce.0,
        base_fee_per_gas: optional_quantity("baseFeePerGas", raw.base_fee_per_gas)?,
        withdrawals_root: raw.withdrawals_root.map(|root| root.0),
        blob_gas_used: raw.blob_gas_used.map(|gas| gas.0),
        excess_blob_gas: raw.excess_blob_gas.map(|gas| gas.0),
        parent_beacon_root: raw.parent_beacon_block_root.map(|root| root.0),
        requests_hash: raw.requests_hash.map(|hash| hash.0),
    };
    Ok(to_batch(vec![row]))
}

/// Checks that `receipts` are the outcomes of the transactions of `block`, all of them and no
/// others, and that they number the logs of the block without a gap. Returns them in their order.
pub fn match_receipts(
    block: BlockHash,
    transactions: &[TxHash],
    mut receipts: Vec<RawReceipt>,
) -> Result<Vec<RawReceipt>, Contradiction> {
    if receipts.len() != transactions.len() {
        return Err(Contradiction::ReceiptCount {
            transactions: transactions.len(),
            receipts: receipts.len(),
        });
    }
    receipts.sort_by_key(|receipt| receipt.transaction_index.0);
    let mut logs = 0;
    for ((index, transaction), receipt) in (0..).zip(transactions).zip(&receipts) {
        let of_transaction = |of: &Hex<BlockHash>, hash: &Hex<TxHash>, at: &Hex<u64>| {
            of.0 == block && hash.0 == *transaction && at.0 == index
        };
        if !of_transaction(
            &receipt.block_hash,
            &receipt.transaction_hash,
            &receipt.transaction_index,
        ) {
            return Err(Contradiction::Receipt { index });
        }
        for log in &receipt.logs {
            let belongs = of_transaction(
                &log.block_hash,
                &log.transaction_hash,
                &log.transaction_index,
            );
            if !belongs || log.removed || log.log_index.0 != logs {
                return Err(Contradiction::Log { index: logs });
            }
            logs += 1;
        }
    }
    Ok(receipts)
}

/// The hashes of the transactions of `block`, once each says that it is at its place in it.
pub fn match_transactions(
    block: BlockHash,
    transactions: &[RawTransaction],
) -> Result<Vec<TxHash>, Contradiction> {
    let hashes = (0..).zip(transactions).map(|(index, transaction)| {
        let placed = transaction.block_hash.0 == block && transaction.transaction_index.0 == index;
        placed
            .then_some(transaction.hash.0)
            .ok_or(Contradiction::Transaction { index })
    });
    hashes.collect()
}

/// The rows of the `transactions` table, from the transactions of a block and the matching receipts.
pub fn transaction_rows(
    link: Link,
    time: Timestamp,
    transactions: Vec<RawTransaction>,
    receipts: &[RawReceipt],
) -> Result<Option<RecordBatch>, ContentError> {
    let transactions = (0..).zip(transactions).zip(receipts);
    let rows = transactions
        .map(|((index, raw), receipt)| transaction_row(link, time, index, raw, receipt));
    let rows = rows.collect::<Result<Vec<_>, _>>()?;
    Ok((!rows.is_empty()).then(|| to_batch(rows)))
}

fn transaction_row(
    block: Link,
    timestamp: Timestamp,
    tx_index: u32,
    raw: RawTransaction,
    receipt: &RawReceipt,
) -> Result<Transaction, ContentError> {
    let kind = raw.r#type.map_or(0, |kind| kind.0);
    let tx_type = i32::try_from(kind).map_err(|_| ContentError::TransactionType(kind))?;
    let (v_parity, signed_for) = signature(kind, &raw)?;
    let access_list = raw.access_list.map(|items| {
        let items = items.into_iter().map(|item| AccessListItem {
            address: item.address.0,
            storage_keys: list(item.storage_keys),
        });
        List::new(items.collect())
    });
    let authorizations = raw.authorization_list.map(|items| {
        let items = items.into_iter().map(|item| {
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
    });
    Ok(Transaction {
        block_hash: block.hash,
        block_num: block.number,
        timestamp,
        tx_index,
        tx_hash: raw.hash.0,
        to: raw.to.map(|to| to.0),
        nonce: raw.nonce.0,
        gas_price: optional_quantity("gasPrice", raw.gas_price)?,
        gas_limit: raw.gas.0,
        value: Uint256::new(raw.value.0),
        input: raw.input.0,
        r: word(raw.r),
        s: word(raw.s),
        v_parity,
        chain_id: signed_for,
        gas_used: receipt.gas_used.0,
        tx_type,
        max_fee_per_gas: optional_quantity("maxFeePerGas", raw.max_fee_per_gas)?,
        max_priority_fee_per_gas: optional_quantity(
            "maxPriorityFeePerGas",
            raw.max_priority_fee_per_gas,
        )?,
        max_fee_per_blob_gas: optional_quantity("maxFeePerBlobGas", raw.max_fee_per_blob_gas)?,
        from: raw.from.0,
        status: match receipt.status {
            None => None,
            Some(Hex(0)) => Some(false),
            Some(Hex(1)) => Some(true),
            Some(Hex(status)) => return Err(ContentError::Status(status)),
        },
        state_root: receipt.root.map(|root| root.0),
        access_list,
        blob_versioned_hashes: raw.blob_versioned_hashes.map(list),
        authorization_list: authorizations.transpose()?,
    })
}

/// Whether the `y` of the signature is odd, and the chain that the signature is for.
///
/// A legacy transaction has both in `v`: 27 or 28 for any chain, and since EIP-155 the chain ID
/// twice, plus 35 or 36. Nodes also report a chain ID for the first kind, which it does not sign.
fn signature(kind: u64, raw: &RawTransaction) -> Result<(bool, Option<u64>), ContentError> {
    let number = |v: Hex<U256>| u128::try_from(v.0).ok();
    let v = raw.v.and_then(number);
    let decoded = if kind == 0 {
        v.and_then(|v| match v {
            27 | 28 => Some((v == 28, None)),
            35.. => {
                let chain = u64::try_from((v - 35) / 2).ok()?;
                Some((v % 2 == 0, Some(chain)))
            }
            _ => None,
        })
    } else {
        let parity = raw.y_parity.map(|parity| u128::from(parity.0)).or(v);
        let chain = raw.chain_id.map(|chain| chain.0);
        let parity = parity.filter(|parity| *parity <= 1);
        parity
            .zip(chain)
            .map(|(odd, chain)| (odd == 1, Some(chain)))
    };
    decoded.ok_or(ContentError::Signature(raw.hash.0))
}

/// The rows of the `logs` table, from the matching receipts of a block.
pub fn log_rows(
    link: Link,
    time: Timestamp,
    receipts: Vec<RawReceipt>,
) -> Result<Option<RecordBatch>, ContentError> {
    let logs = (0..).zip(receipts).flat_map(|(tx_index, receipt)| {
        let logs = receipt.logs.into_iter();
        logs.map(move |log| (tx_index, log))
    });
    let rows = (0..)
        .zip(logs)
        .map(|(log_index, (tx_index, raw))| log_row(link, time, tx_index, log_index, raw));
    let rows = rows.collect::<Result<Vec<_>, _>>()?;
    Ok((!rows.is_empty()).then(|| to_batch(rows)))
}

fn log_row(
    block: Link,
    timestamp: Timestamp,
    tx_index: u32,
    log_index: u32,
    raw: RawLog,
) -> Result<Log, ContentError> {
    if raw.topics.len() > 4 {
        return Err(ContentError::Topics(raw.topics.len()));
    }
    let topic = |index: usize| raw.topics.get(index).map(|topic| topic.0);
    Ok(Log {
        block_hash: block.hash,
        block_num: block.number,
        timestamp,
        tx_hash: raw.transaction_hash.0,
        tx_index,
        log_index,
        address: raw.address.0,
        topic0: topic(0),
        topic1: topic(1),
        topic2: topic(2),
        topic3: topic(3),
        data: raw.data.0,
    })
}

fn timestamp(secs: Hex<u64>, block: BlockNum) -> Result<Timestamp, ContentError> {
    Timestamp::from_block_secs(secs.0, block).map_err(ContentError::Timestamp)
}

fn quantity(field: &'static str, value: Hex<U256>) -> Result<Quantity, ContentError> {
    let value = Quantity::try_from(value.0);
    value.map_err(|source| ContentError::Quantity { field, source })
}

fn optional_quantity(
    field: &'static str,
    value: Option<Hex<U256>>,
) -> Result<Option<Quantity>, ContentError> {
    value.map(|value| quantity(field, value)).transpose()
}

fn word(number: Hex<U256>) -> Word {
    Word::new(number.0.to_be_bytes())
}

fn list<T>(items: Vec<Hex<T>>) -> List<T> {
    List::new(items.into_iter().map(|item| item.0).collect())
}

/// A block holds a value that its row cannot hold.
#[derive(Debug, thiserror::Error)]
pub enum ContentError {
    /// The time is after the year 2262
    #[error("the time of a block is out of range")]
    Timestamp(#[source] TimestampRangeError),

    /// A price or a difficulty has more than 38 digits
    #[error("'{field}' is out of range")]
    Quantity {
        /// The JSON field
        field: &'static str,
        /// The value
        source: QuantityRangeError,
    },

    /// The type of a transaction is more than 31 bits
    #[error("{0} is not a transaction type")]
    TransactionType(u64),

    /// The signature has no parity, or does not say which chain it is for
    ///
    /// Occurs for the system transactions of some networks, which nobody signed.
    #[error("the signature of transaction {0} is not a known kind")]
    Signature(TxHash),

    /// The parity of a delegation is more than a byte
    #[error("{0} is not the parity of a delegation")]
    Parity(u64),

    /// The status of a receipt is neither 0 nor 1
    #[error("{0} is not the status of a receipt")]
    Status(u64),

    /// A log has more topics than the EVM can emit
    #[error("a log has {0} topics, more than 4")]
    Topics(usize),
}

/// Two answers of the node, or two parts of one, are not about the same thing.
///
/// The chain moved between them, or they came from two nodes. Reading again settles it.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Contradiction {
    /// Another block was sent than the one asked for
    #[error("the node was asked for block {asked} and sent block {sent}")]
    OtherBlock {
        /// The number in the request
        asked: BlockNum,
        /// The number in the reply
        sent: BlockNum,
    },

    /// The node has no block where the chain has one
    #[error("the node has no block {0}, but the chain goes on above it")]
    NoBlock(BlockNum),

    /// The node has a block and not its receipts
    #[error("the node has block {0}, but not its receipts")]
    NoReceipts(BlockNum),

    /// The node names no finalized block
    ///
    /// Also on a network that has no finality, where only a depth can be configured.
    #[error("the node reports no finalized block")]
    NoFinalized,

    /// The finalized block is above the newest one
    #[error("block {finalized} is finalized, but the newest one is {latest}")]
    FinalizedAhead {
        /// The finalized block
        finalized: BlockNum,
        /// The newest block
        latest: BlockNum,
    },

    /// A transaction says that it is in another block, or elsewhere in this one
    #[error("transaction {index} of the block says that it is elsewhere")]
    Transaction {
        /// Its place in the list
        index: u64,
    },

    /// There is not one receipt for each transaction
    #[error("the block has {transactions} transactions and {receipts} receipts")]
    ReceiptCount {
        /// In the block
        transactions: usize,
        /// In the other answer
        receipts: usize,
    },

    /// A receipt is of another block, or of another transaction
    #[error("receipt {index} is not that of the transaction at its place")]
    Receipt {
        /// Its place in the block
        index: u64,
    },

    /// A log was removed, is of another transaction, or is out of its order
    #[error("log {index} of the block does not belong at its place")]
    Log {
        /// The index it should have
        index: u64,
    },
}
