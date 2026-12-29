//! What the node sent of one block, once everything in it agrees.
//!
//! A block, its receipts and its traces are separate answers. Between them the chain can move, and
//! behind one URL two nodes may answer. So the others are used only if they are those of the block.
//! That kind of failure is a [`Contradiction`], which goes away when all are read again.
//!
//! Nothing here knows a table. What was asked for is checked, whatever is made of it later.

use zoubun_schema::block::{
    BlockHash,
    BlockNum,
    TxHash,
};

use crate::wire::{
    Hex,
    RawHeader,
    RawReceipt,
    RawTrace,
    RawTransaction,
    RawTransactions,
};

/// What is asked for each block, besides its header and the hashes of its transactions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Calls {
    /// Whole transactions in place of their hashes.
    pub whole_transactions: bool,
    /// The receipts, which are a call of their own.
    pub receipts: bool,
    /// The traces, which are a call of their own as well.
    pub traces: bool,
}

/// What the node sent for one block. Its parts agree with each other.
#[derive(Debug)]
pub struct Extracted {
    pub header: RawHeader,
    pub transactions: RawTransactions,
    /// In the order of the transactions. `None` if they were not asked for.
    pub receipts: Option<Vec<RawReceipt>>,
    /// In the order of the node. `None` if they were not asked for.
    pub traces: Option<Vec<RawTrace>>,
}

impl Extracted {
    /// Compares the parts with each other.
    pub fn new(
        header: RawHeader,
        transactions: RawTransactions,
        receipts: Option<Vec<RawReceipt>>,
        traces: Option<Vec<RawTrace>>,
    ) -> Result<Self, Contradiction> {
        let block = header.link().hash;
        let hashes = match &transactions {
            RawTransactions::Whole(whole) => match_transactions(block, whole)?,
            RawTransactions::Hashes(hashes) => hashes.iter().map(|hash| hash.0).collect(),
        };
        let receipts = receipts.map(|receipts| match_receipts(block, &hashes, receipts));
        let receipts = receipts.transpose()?;
        if let Some(traces) = &traces {
            check_traces(block, &hashes, traces)?;
        }
        Ok(Self {
            header,
            transactions,
            receipts,
            traces,
        })
    }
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

/// Checks that `traces` can be those of `block`: each names it and, if the block has transactions, at
/// least one trace is of one of them.
///
/// They do not say how many there should be, so one that is missing is not noticed.
pub fn check_traces(
    block: BlockHash,
    transactions: &[TxHash],
    traces: &[RawTrace],
) -> Result<(), Contradiction> {
    let elsewhere = (0..)
        .zip(traces)
        .find(|(_, trace)| trace.block_hash.0 != block);
    if let Some((index, _)) = elsewhere {
        return Err(Contradiction::Trace { index });
    }
    let mut named = traces.iter().filter_map(|trace| trace.transaction_hash);
    if !transactions.is_empty() && !named.any(|hash| transactions.contains(&hash.0)) {
        return Err(Contradiction::UntracedTransactions {
            transactions: transactions.len(),
        });
    }
    Ok(())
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

    /// The node has a block and not its traces
    #[error("the node has block {0}, but not its traces")]
    NoTraces(BlockNum),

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

    /// A trace is of another block
    #[error("trace {index} is of another block")]
    Trace {
        /// Its place in the answer
        index: u64,
    },

    /// The block has transactions, and no trace is of any of them
    #[error("the block has {transactions} transactions, and no trace is of one of them")]
    UntracedTransactions {
        /// In the block
        transactions: usize,
    },
}
