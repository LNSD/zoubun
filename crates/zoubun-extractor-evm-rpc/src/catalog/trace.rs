//! The fields of a trace: one row for each entry of the call trees of a block, and for each reward.

use zoubun_schema::{
    block::{
        Address,
        BlockHash,
        BlockNum,
        Timestamp,
        TxHash,
    },
    typed_arrow::List,
};

use super::field::{
    Field,
    nullable,
    required,
    shared,
    timestamp,
};
use crate::{
    decode::Extracted,
    numeric::Uint256,
    wire::{
        RawAction,
        RawHeader,
        RawTrace,
        RawTraceResult,
    },
};

pub static TRACE: [Field; 24] = [
    shared!(block_num: BlockNum, traces, |row| Ok(row.header.link().number)),
    shared!(block_hash: BlockHash, traces, |row| Ok(row.header.link().hash)),
    shared!(timestamp: Timestamp, traces, |row| timestamp(row.header)),
    nullable!("tx_hash": TxHash, TraceBlock, traces, |row| {
        Ok(row.raw.transaction_hash.map(|hash| hash.0))
    }),
    nullable!("tx_index": u32, TraceBlock, traces, |row| Ok(row.raw.transaction_position)),
    required!("trace_index": u32, TraceBlock, traces, |row| Ok(row.index)),
    required!("trace_address": List<u32>, TraceBlock, traces, |row| {
        Ok(List::new(row.raw.trace_address.clone()))
    }),
    required!("subtraces": u32, TraceBlock, traces, |row| Ok(row.raw.subtraces)),
    required!("type": String, TraceBlock, traces, |row| {
        let name = match row.raw.action {
            RawAction::Call(_) => "call",
            RawAction::Create(_) => "create",
            RawAction::Suicide(_) => "suicide",
            RawAction::Reward(_) => "reward",
        };
        Ok(name.to_owned())
    }),
    nullable!("call_type": String, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Call(call) => Some(&call.call_type),
        RawAction::Create(_) | RawAction::Suicide(_) | RawAction::Reward(_) => None,
    })),
    nullable!("from": Address, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Call(call) => Some(call.from.0),
        RawAction::Create(create) => Some(create.from.0),
        RawAction::Suicide(suicide) => Some(suicide.address.0),
        RawAction::Reward(_) => None,
    })),
    nullable!("to": Address, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Call(call) => Some(call.to.0),
        RawAction::Create(_) => None,
        RawAction::Suicide(suicide) => Some(suicide.refund_address.0),
        RawAction::Reward(reward) => Some(reward.author.0),
    })),
    required!("value": Uint256, TraceBlock, traces, |row| {
        let value = match &row.raw.action {
            RawAction::Call(call) => call.value,
            RawAction::Create(create) => create.value,
            RawAction::Suicide(suicide) => suicide.balance,
            RawAction::Reward(reward) => reward.value,
        };
        Ok(Uint256::new(value.0))
    }),
    nullable!("gas": u64, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Call(call) => Some(call.gas.0),
        RawAction::Create(create) => Some(create.gas.0),
        RawAction::Suicide(_) | RawAction::Reward(_) => None,
    })),
    nullable!("gas_used": u64, TraceBlock, traces, |row| {
        Ok(row.result().map(|result| result.gas_used.0))
    }),
    nullable!("input": Vec<u8>, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Call(call) => Some(&call.input.0),
        RawAction::Create(_) | RawAction::Suicide(_) | RawAction::Reward(_) => None,
    })),
    nullable!("init": Vec<u8>, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Create(create) => Some(&create.init.0),
        RawAction::Call(_) | RawAction::Suicide(_) | RawAction::Reward(_) => None,
    })),
    nullable!("output": Vec<u8>, TraceBlock, traces, |row| {
        let output = row.result().and_then(|result| result.output.as_ref());
        Ok(output.map(|output| &output.0))
    }),
    nullable!("code": Vec<u8>, TraceBlock, traces, |row| {
        let code = row.result().and_then(|result| result.code.as_ref());
        Ok(code.map(|code| &code.0))
    }),
    nullable!("created_address": Address, TraceBlock, traces, |row| {
        let address = row.result().and_then(|result| result.address);
        Ok(address.map(|address| address.0))
    }),
    nullable!("creation_method": String, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Create(create) => create.creation_method.as_ref(),
        RawAction::Call(_) | RawAction::Suicide(_) | RawAction::Reward(_) => None,
    })),
    nullable!("reward_type": String, TraceBlock, traces, |row| Ok(match &row.raw.action {
        RawAction::Reward(reward) => Some(&reward.reward_type),
        RawAction::Call(_) | RawAction::Create(_) | RawAction::Suicide(_) => None,
    })),
    nullable!("error": String, TraceBlock, traces, |row| Ok(row.raw.error.as_ref())),
    required!("status": bool, TraceBlock, statuses, Ok),
];

struct Row<'a> {
    header: &'a RawHeader,
    index: u32,
    raw: &'a RawTrace,
}

impl<'a> Row<'a> {
    fn result(&self) -> Option<&'a RawTraceResult> {
        self.raw.result.as_ref()
    }
}

fn traces(block: &Extracted) -> impl Iterator<Item = Row<'_>> {
    (0..).zip(raw_traces(block)).map(|(index, raw)| Row {
        header: &block.header,
        index,
        raw,
    })
}

fn raw_traces(block: &Extracted) -> &[RawTrace] {
    // SAFETY: a plan with a table of traces asks for them.
    let traces = block.traces.as_deref();
    traces.expect("the traces should be asked for")
}

/// Whether what each entry did has lasted: neither it nor an entry above it failed.
///
/// The node reports an error only on the entry that failed itself. All that was done under it is
/// undone with it, and those entries look like successes.
fn statuses(block: &Extracted) -> impl Iterator<Item = bool> {
    let traces = raw_traces(block);
    let mut statuses: Vec<_> = traces.iter().map(|trace| trace.error.is_none()).collect();
    // A reward is in no tree, and many of them can have the same empty address.
    let mut entries: Vec<_> = traces
        .iter()
        .enumerate()
        .filter_map(|(place, trace)| {
            let transaction = trace.transaction_hash?.0;
            Some((transaction, trace.trace_address.as_slice(), place))
        })
        .collect();
    // In this order an entry comes right before all that is under it, whatever order the node has.
    entries.sort_unstable();
    let mut failed = None;
    for (transaction, address, place) in entries {
        let is_undone =
            failed.is_some_and(|(of, above)| of == transaction && address.starts_with(above));
        if is_undone {
            statuses[place] = false;
        } else if !statuses[place] {
            failed = Some((transaction, address));
        }
    }
    statuses.into_iter()
}
