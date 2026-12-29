//! A node that answers from a chain in memory, and fails as it is told.

use std::{
    sync::{
        Arc,
        Mutex,
        MutexGuard,
        PoisonError,
    },
    task::Poll,
    time::Duration,
};

use bytes::Bytes;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use serde_json::{
    Value,
    json,
};
use zoubun_extractor_evm_rpc::rpc::{
    Transport,
    TransportError,
};

use crate::{
    chain::{
        Chain,
        View,
    },
    json,
};

/// What a call asks for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ask {
    /// The ID of the chain
    ChainId,
    /// The newest block
    Latest,
    /// The finalized block
    Finalized,
    /// The block at a number
    Block(u64),
    /// The receipts of the block at a number
    Receipts(u64),
    /// The traces of the block at a number
    Traces(u64),
    /// The traces of the newest block
    TracesOfLatest,
}

/// How a batch is answered instead of truthfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Never
    Hang,
    /// With a panic of the transport
    Panic,
    /// Not reached, and worth another try
    Unreachable,
    /// With an HTTP failure that stays
    Forbidden,
    /// With one JSON-RPC error of this code for the whole batch
    Refuse(i64),
    /// With a text that is no JSON
    Garbage,
    /// With blocks that have no hash
    NoHash,
    /// Without the last answer
    LostAnswer,
    /// As if there were no such block
    NoBlock,
    /// With `null` for the receipts
    NoReceipts,
    /// Without the last receipt
    ShortReceipts,
    /// With the receipts of a block that was replaced meanwhile
    OtherReceipts,
    /// As if there were no traces of the block
    NoTraces,
    /// With only the traces that are of no transaction
    OnlyRewards,
    /// With the traces of a block that was replaced meanwhile
    OtherTraces,
}

/// What happens when a call is made.
enum Action {
    Fail(Fault),
    /// The answer is made at once, and comes this much later.
    Delay(Duration),
    /// Before the batch is answered
    Change(Box<dyn FnOnce(&mut Chain) + Send>),
}

struct Rule {
    ask: Ask,
    times: usize,
    action: Action,
}

struct State {
    chain: Chain,
    chain_id: u64,
    rng: ChaCha8Rng,
    rules: Vec<Rule>,
    asked: Vec<Ask>,
    asked_whole: bool,
    open: usize,
    most_open: usize,
    /// Of 1000 batches, those that meet a random fault or an older view.
    trouble: u32,
    is_cut_off: bool,
    /// The chain as it was before it last changed, unless that finalized a block.
    earlier: Option<View>,
}

/// A handle to the node. Every clone is the same node.
#[derive(Clone)]
pub struct ScriptedNode(Arc<Mutex<State>>);

impl ScriptedNode {
    /// A node on a new chain that has only a genesis block. `seed` decides the content of the blocks,
    /// how long each answer takes, and all [`trouble`](Self::trouble).
    pub fn new(chain_id: u64, seed: u64) -> Self {
        Self(Arc::new(Mutex::new(State {
            chain: Chain::new(seed),
            chain_id,
            rng: ChaCha8Rng::seed_from_u64(seed),
            rules: Vec::new(),
            asked: Vec::new(),
            asked_whole: false,
            open: 0,
            most_open: 0,
            trouble: 0,
            is_cut_off: false,
            earlier: None,
        })))
    }

    /// Reads the chain.
    pub fn chain<T>(&self, read: impl FnOnce(&Chain) -> T) -> T {
        read(&self.state().chain)
    }

    /// Changes the chain.
    pub fn change<T>(&self, change: impl FnOnce(&mut Chain) -> T) -> T {
        let mut state = self.state();
        let before = state.chain.now().clone();
        let result = change(&mut state.chain);
        // Nodes behind one URL can differ, but none is behind what another says is final.
        let same_final = before.finalized() == state.chain.now().finalized();
        state.earlier = same_final.then_some(before);
        result
    }

    /// Answers the next `times` batches with this call with a fault.
    pub fn fail(&self, ask: Ask, times: usize, fault: Fault) {
        let action = Action::Fail(fault);
        self.state().rules.push(Rule { ask, times, action });
    }

    /// Holds back the answer to each batch with this call for `time`.
    pub fn delay(&self, ask: Ask, time: Duration) {
        self.state().rules.push(Rule {
            ask,
            times: usize::MAX,
            action: Action::Delay(time),
        });
    }

    /// Changes the chain when the next batch with this call has arrived, before it is answered.
    pub fn change_at(&self, ask: Ask, change: impl FnOnce(&mut Chain) + Send + 'static) {
        self.state().rules.push(Rule {
            ask,
            times: 1,
            action: Action::Change(Box::new(change)),
        });
    }

    /// Reaches nobody, until [`calm`](Self::calm).
    pub fn cut_off(&self) {
        self.state().is_cut_off = true;
    }

    /// Forgets every fault and change that has not happened yet.
    pub fn calm(&self) {
        let mut state = self.state();
        state.rules.clear();
        state.trouble = 0;
        state.is_cut_off = false;
        state.earlier = None;
    }

    /// Lets this many of 1000 batches meet a fault that passes, or an answer from before the last
    /// change of the chain.
    pub fn trouble(&self, per_mille: u32) {
        self.state().trouble = per_mille;
    }

    /// Forgets the calls so far.
    pub fn forget(&self) {
        let mut state = self.state();
        state.asked.clear();
        state.asked_whole = false;
    }

    /// Every call so far.
    pub fn asked(&self) -> Vec<Ask> {
        self.state().asked.clone()
    }

    /// Whether a block was asked for with whole transactions so far.
    pub fn asked_whole_transactions(&self) -> bool {
        self.state().asked_whole
    }

    /// The most batches that waited for an answer at one time.
    pub fn most_open(&self) -> usize {
        self.state().most_open
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // A panic elsewhere is the failure to report, not this one.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl std::fmt::Debug for ScriptedNode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScriptedNode").finish_non_exhaustive()
    }
}

/// Counts a batch as open until it is answered or given up.
struct Open<'a>(&'a ScriptedNode);

impl<'a> Open<'a> {
    fn new(node: &'a ScriptedNode) -> Self {
        let mut state = node.state();
        state.open += 1;
        state.most_open = state.most_open.max(state.open);
        Self(node)
    }
}

impl Drop for Open<'_> {
    fn drop(&mut self) {
        self.0.state().open -= 1;
    }
}

impl Transport for ScriptedNode {
    async fn send(&self, body: Bytes) -> Result<Bytes, TransportError> {
        let _open = Open::new(self);
        let (before, after) = {
            let mut state = self.state();
            (state.rng.random_range(0..3), state.rng.random_range(0..3))
        };
        give_way(before).await;
        let calls: Vec<Value> = serde_json::from_slice(&body).expect("a request should be a batch");
        let (fault, delay) = self.state().arrive(&calls);
        match fault {
            Some(Fault::Hang) => std::future::pending::<()>().await,
            Some(Fault::Panic) => panic!("the transport is told to panic"),
            _ => {}
        }
        let reply = self.state().answer(&calls, fault);
        if delay > Duration::ZERO {
            tokio::time::sleep(delay).await;
        }
        give_way(after).await;
        reply.map(|reply| reply.into())
    }
}

impl State {
    /// Notes the calls, applies the rules that wait for them, and returns the fault to answer with,
    /// and how long to hold the answer back.
    fn arrive(&mut self, calls: &[Value]) -> (Option<Fault>, Duration) {
        let asks: Vec<_> = calls.iter().map(ask).collect();
        self.asked.extend(&asks);
        self.asked_whole |= calls.iter().any(is_whole);
        let mut fault = None;
        let mut delay = Duration::ZERO;
        for rule in std::mem::take(&mut self.rules) {
            if !asks.contains(&rule.ask) {
                self.rules.push(rule);
                continue;
            }
            match rule.action {
                Action::Fail(kind) => {
                    fault = Some(kind);
                    if rule.times > 1 {
                        self.rules.push(Rule {
                            times: rule.times - 1,
                            ..rule
                        });
                    }
                }
                Action::Delay(time) => {
                    delay = delay.max(time);
                    self.rules.push(rule);
                }
                Action::Change(change) => change(&mut self.chain),
            }
        }
        if self.is_cut_off {
            fault = Some(Fault::Unreachable);
        }
        if fault.is_none() && self.rng.random_range(0..1000) < self.trouble {
            fault = Some(
                [
                    Fault::Hang,
                    Fault::Unreachable,
                    Fault::Refuse(-32005),
                    Fault::NoReceipts,
                    Fault::ShortReceipts,
                    Fault::OtherReceipts,
                    Fault::NoBlock,
                ][self.rng.random_range(0..7)],
            );
        }
        (fault, delay)
    }

    fn answer(&mut self, calls: &[Value], fault: Option<Fault>) -> Result<Vec<u8>, TransportError> {
        match fault {
            Some(Fault::Unreachable) => return Err(TransportError::transient(Broken)),
            Some(Fault::Forbidden) => return Err(TransportError::permanent(Broken)),
            Some(Fault::Garbage) => return Ok(b"<html>busy</html>".to_vec()),
            Some(Fault::Refuse(code)) => {
                let error = json!({ "code": code, "message": "refused" });
                let reply = json!({ "jsonrpc": "2.0", "id": null, "error": error });
                return Ok(reply.to_string().into_bytes());
            }
            _ => {}
        }
        let lags = self.rng.random_range(0..1000) < self.trouble;
        let view = self
            .earlier
            .as_ref()
            .filter(|_| lags)
            .unwrap_or(self.chain.now());
        let results = calls.iter().map(|call| {
            let result = result(view, self.chain_id, ask(call), is_whole(call), fault);
            let (field, result) = match result {
                Ok(result) => ("result", result),
                Err(error) => ("error", error),
            };
            json!({ "jsonrpc": "2.0", "id": call["id"], field: result })
        });
        let mut results: Vec<_> = results.collect();
        if fault == Some(Fault::LostAnswer) {
            results.pop();
        }
        // The order of the answers in a batch means nothing.
        results.reverse();
        Ok(Value::from(results).to_string().into_bytes())
    }
}

/// The result of a call, or the error in its place.
fn result(
    chain: &View,
    chain_id: u64,
    ask: Ask,
    whole: bool,
    fault: Option<Fault>,
) -> Result<Value, Value> {
    let block = |number: u64| {
        let block = chain.block(number);
        let block = block.filter(|_| fault != Some(Fault::NoBlock));
        let mut block = block.map(|block| json::block(block, whole));
        if fault == Some(Fault::NoHash)
            && let Some(block) = &mut block
        {
            block["hash"] = Value::Null;
        }
        json!(block)
    };
    Ok(match ask {
        Ask::ChainId => json!(json::number(chain_id)),
        Ask::Latest => json!(
            chain
                .block(chain.head())
                .map(|head| json::block(head, whole))
        ),
        Ask::Finalized => block(chain.finalized()),
        Ask::Block(number) => block(number),
        Ask::Receipts(number) => {
            let receipts = chain.block(number).map(|block| json::receipts(block));
            let mut receipts = receipts.filter(|_| fault != Some(Fault::NoReceipts));
            if let Some(receipts) = &mut receipts {
                match fault {
                    Some(Fault::ShortReceipts) => {
                        receipts.pop();
                    }
                    Some(Fault::OtherReceipts) => {
                        for receipt in receipts {
                            receipt["blockHash"] = json!(format!("{:#066x}", 7));
                        }
                    }
                    _ => {}
                }
            }
            json!(receipts)
        }
        Ask::Traces(number) => traces(chain, number, fault)?,
        Ask::TracesOfLatest => traces(chain, chain.head(), fault)?,
    })
}

fn traces(chain: &View, number: u64, fault: Option<Fault>) -> Result<Value, Value> {
    let block = chain.block(number);
    let Some(block) = block.filter(|_| fault != Some(Fault::NoTraces)) else {
        // As Anvil does, where the other methods answer `null`.
        return Err(json!({ "code": -32001, "message": "Resource not found" }));
    };
    let mut traces = json::traces(block);
    match fault {
        Some(Fault::OnlyRewards) => traces.retain(|trace| trace["type"] == "reward"),
        Some(Fault::OtherTraces) => {
            if let Some(last) = traces.last_mut() {
                last["blockHash"] = json!(format!("{:#066x}", 7));
            }
        }
        _ => {}
    }
    Ok(json!(traces))
}

/// Whether a call asks for whole transactions.
fn is_whole(call: &Value) -> bool {
    call["params"][1] == json!(true)
}

/// What a call asks for. Nothing that the extractor should not ask is answered.
fn ask(call: &Value) -> Ask {
    let argument = call["params"][0].as_str();
    let number = || {
        let digits = argument.and_then(|argument| argument.strip_prefix("0x"));
        let number = digits.and_then(|digits| u64::from_str_radix(digits, 16).ok());
        number.unwrap_or_else(|| panic!("a block should be asked for by number: {call}"))
    };
    match (call["method"].as_str(), argument) {
        (Some("eth_chainId"), None) => Ask::ChainId,
        (Some("eth_getBlockByNumber"), Some("latest")) => Ask::Latest,
        (Some("eth_getBlockByNumber"), Some("finalized")) => Ask::Finalized,
        (Some("eth_getBlockByNumber"), _) => Ask::Block(number()),
        (Some("eth_getBlockReceipts"), _) => Ask::Receipts(number()),
        (Some("trace_block"), Some("latest")) => Ask::TracesOfLatest,
        (Some("trace_block"), _) => Ask::Traces(number()),
        _ => panic!("an unexpected call: {call}"),
    }
}

/// The connection broke
#[derive(Debug, thiserror::Error)]
#[error("the connection broke")]
struct Broken;

/// Lets everything else that is ready go first, this many times.
async fn give_way(mut times: u32) {
    std::future::poll_fn(|context| {
        if times == 0 {
            return Poll::Ready(());
        }
        times -= 1;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}
