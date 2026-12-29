//! The fields of a log: one row for each, from the receipts.

use zoubun_schema::block::{
    Address,
    BlockHash,
    BlockNum,
    Timestamp,
    TxHash,
    Word,
};

use super::field::{
    ContentError,
    Field,
    nullable,
    required,
    timestamp,
};
use crate::{
    decode::Extracted,
    wire::{
        RawHeader,
        RawLog,
    },
};

pub static LOG: [Field; 12] = [
    required!("block_hash": BlockHash, GetBlock, logs, |log| Ok(log.header.link().hash)),
    required!("block_num": BlockNum, GetBlock, logs, |log| Ok(log.header.link().number)),
    required!("timestamp": Timestamp, GetBlock, logs, |log| timestamp(log.header)),
    required!("tx_hash": TxHash, GetReceipts, logs, |log| Ok(log.raw.transaction_hash.0)),
    required!("tx_index": u32, GetReceipts, logs, |log| Ok(log.tx_index)),
    required!("log_index": u32, GetReceipts, logs, |log| Ok(log.log_index)),
    required!("address": Address, GetReceipts, logs, |log| Ok(log.raw.address.0)),
    nullable!("topic0": Word, GetReceipts, logs, |log| log.topic(0)),
    nullable!("topic1": Word, GetReceipts, logs, |log| log.topic(1)),
    nullable!("topic2": Word, GetReceipts, logs, |log| log.topic(2)),
    nullable!("topic3": Word, GetReceipts, logs, |log| log.topic(3)),
    required!("data": Vec<u8>, GetReceipts, logs, |log| Ok(&log.raw.data.0)),
];

struct Row<'a> {
    header: &'a RawHeader,
    tx_index: u32,
    log_index: u32,
    raw: &'a RawLog,
}

impl Row<'_> {
    fn topic(&self, index: usize) -> Result<Option<Word>, ContentError> {
        let topics = &self.raw.topics;
        if topics.len() > 4 {
            return Err(ContentError::Topics(topics.len()));
        }
        Ok(topics.get(index).map(|topic| topic.0))
    }
}

fn logs(block: &Extracted) -> impl Iterator<Item = Row<'_>> {
    // SAFETY: a plan with a table of logs asks for the receipts.
    let receipts = block.receipts.as_deref();
    let receipts = receipts.expect("the receipts should be asked for");
    let logs = (0..).zip(receipts).flat_map(|(tx_index, receipt)| {
        let logs = receipt.logs.iter();
        logs.map(move |log| (tx_index, log))
    });
    (0..).zip(logs).map(|(log_index, (tx_index, raw))| Row {
        header: &block.header,
        tx_index,
        log_index,
        raw,
    })
}
