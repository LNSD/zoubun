//! What the extractor asks a node, and which answers it accepts.
//!
//! Every answer is decoded and checked here, once. What leaves this module is a block whose parts
//! agree with each other, or an error.
//!
//! # Requests
//!
//! | For | Sent as one batch |
//! |---|---|
//! | The head and what is final | `eth_getBlockByNumber` of `latest`, and of `finalized` unless a depth is configured |
//! | The rows of a block, for all tables | `eth_getBlockByNumber`, and `eth_getBlockReceipts` and `trace_block` if a table needs them |
//! | The chain | `eth_chainId` |
//! | Whether the node has traces, if a table needs them | `trace_block` of `latest` |
//!
//! Blocks are asked for by number and never by hash. A table of transactions needs the block with whole
//! transactions. Without one, only their hashes are asked for. Receipts are needed by a table of logs
//! and by some [fields](crate#the-fields) of a transaction, and a node that lacks
//! `eth_getBlockReceipts` can serve only the other tables. `trace_block` is sent only for a table of
//! [traces](crate#what-traces-need).
//!
//! # New heads
//!
//! The extractor polls for the head. With [`Options::new_heads`] it also subscribes to the `newHeads`
//! of the node, by `eth_subscribe` over a [WebSocket](WsNewHeads). A notification only makes the next
//! poll come at once. What it says is neither written nor compared with anything.
//!
//! # Decoding
//!
//! The reply for a block is decoded on a [`DecodePool`], by default the blocking threads of tokio, so
//! that the threads of the runtime only wait for the node. [`Options::max_decodes`] bounds how many
//! are decoded at once. A request counts against [`Options::max_requests`] only until its reply is
//! there. The few links of the head and of what is final are read in place.
//!
//! [`HttpTransport`] accepts replies in zstd, Brotli and gzip, and HTTP/2 where TLS offers it.
//!
//! # Retries
//!
//! A request is repeated, with a growing delay, when it timed out, when the node was not reached,
//! when it was busy, and when its answers [contradict](Contradiction) each other. Each is about one
//! moment. [`Options::retries`] bounds that. A failure of the node that lasts longer is an
//! [outage](RpcError::is_outage), which the extractor waits out. Whatever would fail the same way again is returned at once: a refused method, a reply that
//! is not what the method returns, a [value](ContentError) that no column can hold. All requests are
//! reads, and a block leaves only when it is complete, so a repetition can neither deliver a row
//! twice nor skip one.

mod heads;
mod pool;
mod transport;

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering,
        },
    },
    time::Duration,
};

use backon::{
    ExponentialBuilder,
    Retryable as _,
};
use bytes::Bytes;
use serde::{
    Deserialize as _,
    Deserializer,
    de::DeserializeOwned,
};
use serde_json::{
    json,
    value::RawValue,
};
use tokio::sync::{
    Semaphore,
    oneshot,
};
use zoubun_schema::block::{
    BlockNum,
    TxHash,
};

pub use self::{
    heads::{
        NewHeads,
        Notifications,
        WsNewHeads,
        WsNewHeadsError,
    },
    pool::{
        BlockingPool,
        Decode,
        DecodePool,
        Inline,
    },
    transport::{
        HttpTransport,
        HttpTransportError,
        Transport,
        TransportError,
    },
};
pub use crate::{
    catalog::ContentError,
    decode::Contradiction,
};
use crate::{
    decode::{
        Calls,
        Extracted,
    },
    link::Link,
    logging,
    plan::Plan,
    table::BlockRows,
    wire::{
        Hex,
        RawBlock,
        RawLink,
        RawReceipt,
        RawTrace,
        RawTransaction,
        RawTransactions,
    },
};

const GET_BLOCK: &str = "eth_getBlockByNumber";
const GET_RECEIPTS: &str = "eth_getBlockReceipts";
const GET_TRACES: &str = "trace_block";
const CHAIN_ID: &str = "eth_chainId";

/// The code of a node that serves a method and does not have what was asked for. Some nodes answer
/// `trace_block` with it where other methods answer `null`.
const NOT_FOUND: i64 = -32001;

const MIN_DELAY: Duration = Duration::from_millis(100);
const MAX_DELAY: Duration = Duration::from_secs(5);

/// How a [`Client`] uses its node.
#[derive(Debug, Clone)]
pub struct Options {
    /// The most requests that wait for the node at the same time, over all tables. Default 16.
    pub max_requests: NonZeroUsize,
    /// How long one request may take. Default 30 seconds.
    pub timeout: Duration,
    /// How often one request is repeated after its first failure. Default 6, about 10 seconds of
    /// delays in total.
    pub retries: usize,
    /// Spreads the delays, so that extractors which lost one node at the same time do not come back
    /// at the same time. Give each process a random number. Default 0.
    pub jitter_seed: u64,
    /// The most replies that are decoded at the same time, over all tables. Default the number of
    /// cores.
    pub max_decodes: NonZeroUsize,
    /// Where they are decoded. Default [`BlockingPool`].
    pub decode_pool: Arc<dyn DecodePool>,
    /// What tells of a new head before the next poll, such as [`WsNewHeads`]. Default `None`: the
    /// extractor only polls, and connects to nothing else.
    pub new_heads: Option<Arc<dyn NewHeads>>,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            max_requests: const { NonZeroUsize::new(16).expect("16 is non-zero") },
            timeout: Duration::from_secs(30),
            retries: 6,
            jitter_seed: 0,
            max_decodes: std::thread::available_parallelism().unwrap_or(NonZeroUsize::MIN),
            decode_pool: Arc::new(BlockingPool),
            new_heads: None,
        }
    }
}

/// A node, asked through `T`.
#[derive(Debug)]
pub struct Client<T> {
    transport: T,
    options: Options,
    permits: Semaphore,
    decodes: Arc<Semaphore>,
    calls: AtomicU64,
}

impl<T: Transport> Client<T> {
    /// Sends nothing yet.
    pub fn new(transport: T, options: Options) -> Self {
        let bounded = |most: NonZeroUsize| most.get().min(Semaphore::MAX_PERMITS);
        let decodes = Semaphore::new(bounded(options.max_decodes));
        let permits = Semaphore::new(bounded(options.max_requests));
        Self {
            transport,
            options,
            permits,
            decodes: Arc::new(decodes),
            calls: AtomicU64::new(0),
        }
    }

    /// A number that differs for every stream of waits, so that no two have the same.
    pub(crate) fn next_seed(&self) -> u64 {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        self.options.jitter_seed.wrapping_add(call)
    }

    /// How the node is used.
    pub(crate) const fn options(&self) -> &Options {
        &self.options
    }

    /// The EIP-155 ID of the chain that the node is on.
    pub(crate) async fn chain_id(&self) -> Result<u64, RpcError> {
        let id: Hex<u64> = self
            .retry(|| async {
                let [id] = self.ask([Call::new(CHAIN_ID, json!([]))]).await?;
                decode(CHAIN_ID, &id)
            })
            .await?;
        Ok(id.0)
    }

    /// Asks for the traces of the newest block, to learn whether the node has any.
    ///
    /// # Errors
    ///
    /// Fails if the node refuses, for whatever reason but that it lacks the block. The codes for a
    /// method that it does not serve differ too much between nodes to tell them apart.
    pub(crate) async fn check_traces(&self) -> Result<(), RpcError> {
        self.retry(|| async {
            let call = Call::new(GET_TRACES, json!(["latest"]));
            match self.ask([call]).await {
                Err(RpcError::Refused {
                    code: NOT_FOUND, ..
                }) => Ok(()),
                answer => answer.map(drop),
            }
        })
        .await
    }

    /// The newest block.
    pub(crate) async fn latest(&self) -> Result<Link, RpcError> {
        self.retry(|| async {
            let [latest] = self.ask([Call::link("latest")]).await?;
            decode::<RawLink>(GET_BLOCK, &latest).map(Link::from)
        })
        .await
    }

    /// The newest block and the finalized one, from one view of the chain.
    pub(crate) async fn latest_and_finalized(&self) -> Result<(Link, Link), RpcError> {
        self.retry(|| async {
            let calls = [Call::link("latest"), Call::link("finalized")];
            let [latest, finalized] = self.ask(calls).await?;
            let latest = decode::<RawLink>(GET_BLOCK, &latest).map(Link::from)?;
            let finalized = decode::<Option<RawLink>>(GET_BLOCK, &finalized)?;
            let finalized = finalized.map(Link::from);
            let finalized = finalized.ok_or(RpcError::Contradiction(Contradiction::NoFinalized))?;
            if finalized.number > latest.number {
                return Err(RpcError::Contradiction(Contradiction::FinalizedAhead {
                    finalized: finalized.number,
                    latest: latest.number,
                }));
            }
            Ok((latest, finalized))
        })
        .await
    }

    /// The block at `at` with its rows, or `None` if the node has none there.
    pub(crate) async fn block(
        &self,
        plan: &Arc<Plan>,
        at: BlockNum,
    ) -> Result<Option<BlockRows>, RpcError> {
        self.retry(|| self.try_block(plan, at)).await
    }

    /// As [`block`](Self::block), where the chain is known to have one.
    pub(crate) async fn existing_block(
        &self,
        plan: &Arc<Plan>,
        at: BlockNum,
    ) -> Result<BlockRows, RpcError> {
        self.retry(|| async move { exists(at, self.try_block(plan, at).await?) })
            .await
    }

    /// The link of the block at `at`, where the chain is known to have one.
    pub(crate) async fn existing_link(&self, at: BlockNum) -> Result<Link, RpcError> {
        self.retry(|| async move {
            let [block] = self.ask([Call::link(&hex(at))]).await?;
            let link = decode::<Option<RawLink>>(GET_BLOCK, &block)?;
            let link = link.ok_or(RpcError::Contradiction(Contradiction::NoBlock(at)))?;
            is_at(at, link.into()).map_err(RpcError::Contradiction)
        })
        .await
    }

    /// The blocks at `numbers`, where the chain is known to have them, asked for in one request. One
    /// that contradicts itself is read again.
    ///
    /// # Errors
    ///
    /// Fails if there was no reply for them, or none that can be split into its answers.
    pub(crate) async fn existing_blocks(
        &self,
        plan: &Arc<Plan>,
        numbers: &[BlockNum],
    ) -> Result<ReadBlocks, RpcError> {
        let decoded = self.retry(|| self.try_blocks(plan, numbers)).await?;
        let mut read = ReadBlocks {
            blocks: Vec::with_capacity(numbers.len()),
            failed: None,
        };
        for (at, block) in numbers.iter().zip(decoded) {
            let block = match block.and_then(|block| exists(*at, block)) {
                Err(err) if err.is_transient() => self.existing_block(plan, *at).await,
                block => block,
            };
            match block {
                Ok(block) => read.blocks.push(block),
                Err(err) => {
                    read.failed = Some(err);
                    break;
                }
            }
        }
        Ok(read)
    }

    async fn try_block(
        &self,
        plan: &Arc<Plan>,
        at: BlockNum,
    ) -> Result<Option<BlockRows>, RpcError> {
        let mut blocks = self.try_blocks(plan, &[at]).await?;
        // One number was asked for, so there is one block.
        blocks.pop().unwrap_or(Ok(None))
    }

    /// Asks for the blocks at `numbers` in one request, once, and decodes the reply.
    async fn try_blocks(
        &self,
        plan: &Arc<Plan>,
        numbers: &[BlockNum],
    ) -> Result<Vec<DecodedBlock>, RpcError> {
        let calls = numbers.iter().flat_map(|at| {
            let whole = plan.calls.whole_transactions;
            let block = Call::new(GET_BLOCK, json!([hex(*at), whole]));
            let receipts = || Call::new(GET_RECEIPTS, json!([hex(*at)]));
            let traces = || Call::new(GET_TRACES, json!([hex(*at)]));
            [
                Some(block),
                plan.calls.receipts.then(receipts),
                plan.calls.traces.then(traces),
            ]
        });
        let reply = self.send(calls.flatten().collect()).await?;
        let (plan, numbers) = (Arc::clone(plan), numbers.to_vec());
        self.run_on_pool(move || decode_blocks(&plan, &reply, &numbers))
            .await?
    }

    /// Runs `work`, which keeps a thread busy, on the pool when it is its turn.
    async fn run_on_pool<O: Send + 'static>(
        &self,
        work: impl FnOnce() -> O + Send + 'static,
    ) -> Result<O, RpcError> {
        // SAFETY: nothing closes the semaphore.
        let permit = Arc::clone(&self.decodes)
            .acquire_owned()
            .await
            .expect("permits should be open");
        let (done, decoded) = oneshot::channel();
        self.options.decode_pool.run(Box::new(move || {
            let result = work();
            // Held by the work and not by who waits for it, because it goes on without them.
            drop(permit);
            // Whoever asked is gone, and nobody else needs the result.
            let _ = done.send(result);
        }));
        decoded.await.map_err(|_| RpcError::DecodeLost)
    }

    /// Runs `attempt` until it succeeds, fails for good, or has failed too often.
    async fn retry<O, F>(&self, attempt: impl Fn() -> F) -> Result<O, RpcError>
    where
        F: Future<Output = Result<O, RpcError>>,
    {
        let policy = ExponentialBuilder::default()
            .with_min_delay(MIN_DELAY)
            .with_max_delay(MAX_DELAY)
            .with_max_times(self.options.retries)
            .with_jitter()
            .with_jitter_seed(self.next_seed());
        attempt
            .retry(policy)
            .sleep(tokio::time::sleep)
            .when(RpcError::is_transient)
            .notify(|err: &RpcError, delay: Duration| {
                tracing::warn!(
                    retry_delay_ms = delay.as_millis(),
                    error = %err,
                    error_source = logging::error_source(err),
                    "request to the node failed, retrying"
                );
            })
            .await
    }

    /// Sends a batch of small calls, once, and returns the results in the order of the calls.
    async fn ask<const N: usize>(&self, calls: [Call; N]) -> Result<[Box<RawValue>; N], RpcError> {
        let methods = calls.each_ref().map(|call| call.method);
        let reply = self.send(calls.into()).await?;
        // SAFETY: one result came for each of the `N` calls.
        let results = results(&reply, &methods)?.into_iter();
        Ok(results
            .collect::<Result<Vec<_>, _>>()?
            .try_into()
            .expect("there should be a result per call"))
    }

    /// Sends one batch, once, and returns the reply as it came.
    async fn send(&self, calls: Vec<Call>) -> Result<Bytes, RpcError> {
        let numbered: Vec<_> = (0..)
            .zip(calls)
            .map(|(id, call)| call.numbered(id))
            .collect();
        // SAFETY: the calls hold strings, numbers and booleans, which always serialize.
        let body = serde_json::to_vec(&numbered).expect("a request should serialize");
        // SAFETY: nothing closes the semaphore.
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("permits should be open");
        tokio::time::timeout(self.options.timeout, self.transport.send(Bytes::from(body)))
            .await
            .map_err(|_| RpcError::Timeout {
                limit: self.options.timeout,
            })?
            .map_err(RpcError::Transport)
    }
}

/// What was read of the blocks of one request.
#[derive(Debug)]
pub(crate) struct ReadBlocks {
    /// In the order of the chain, up to the end or to the one that failed.
    pub blocks: Vec<BlockRows>,
    /// Why the block after them was not read, if one is missing.
    pub failed: Option<RpcError>,
}

/// What one reply says of one block: its rows, that the node has no such block, or why it has no rows.
type DecodedBlock = Result<Option<BlockRows>, RpcError>;

/// All that is done with the reply for the blocks at `numbers`, in their order.
///
/// # Errors
///
/// Fails if the reply does not have an answer to each call. What is wrong with one block is in its
/// place, and says nothing about the others.
fn decode_blocks(
    plan: &Plan,
    reply: &[u8],
    numbers: &[BlockNum],
) -> Result<Vec<DecodedBlock>, RpcError> {
    let Calls {
        receipts, traces, ..
    } = plan.calls;
    let methods = [
        Some(GET_BLOCK),
        receipts.then_some(GET_RECEIPTS),
        traces.then_some(GET_TRACES),
    ];
    let methods: Vec<_> = methods.into_iter().flatten().collect();
    // One result came for each call, and the calls of a block are in the order of the methods.
    let mut results = results(reply, &methods.repeat(numbers.len()))?.into_iter();
    let mut next = || {
        // SAFETY: each block takes one for each of its calls.
        results.next().expect("there should be a result per call")
    };
    let mut answers = Vec::with_capacity(numbers.len());
    for _ in numbers {
        let block = next()?;
        let receipts = receipts.then(&mut next).transpose()?;
        let traces = traces.then(&mut next).map(|traces| match traces {
            // Without the block there is nothing to refuse. With it, the node lost sight of it
            // between the two answers. Other methods answer `null` then.
            Err(RpcError::Refused { code, .. }) if code == NOT_FOUND || is_null(&block) => {
                Ok(RawValue::NULL.to_owned())
            }
            traces => traces,
        });
        answers.push(Answers {
            block,
            receipts,
            traces: traces.transpose()?,
        });
    }
    let blocks = numbers.iter().zip(&answers);
    Ok(blocks
        .map(|(at, answers)| decode_block(plan, *at, answers))
        .collect())
}

/// What the node answered for one block. A call that was not made has `None`.
struct Answers {
    block: Box<RawValue>,
    receipts: Option<Box<RawValue>>,
    traces: Option<Box<RawValue>>,
}

fn is_null(result: &RawValue) -> bool {
    result.get() == "null"
}

/// The rows of the block at `at`.
fn decode_block(plan: &Plan, at: BlockNum, answers: &Answers) -> DecodedBlock {
    let block = &answers.block;
    let block = if plan.calls.whole_transactions {
        let block = decode::<Option<RawBlock<RawTransaction>>>(GET_BLOCK, block)?;
        block.map(|block| (block.header, RawTransactions::Whole(block.transactions)))
    } else {
        let block = decode::<Option<RawBlock<Hex<TxHash>>>>(GET_BLOCK, block)?;
        block.map(|block| (block.header, RawTransactions::Hashes(block.transactions)))
    };
    let Some((header, transactions)) = block else {
        return Ok(None);
    };
    is_at(at, header.link()).map_err(RpcError::Contradiction)?;
    let receipts = answers.receipts.as_ref().map(|receipts| {
        let receipts = decode::<Option<Vec<RawReceipt>>>(GET_RECEIPTS, receipts)?;
        receipts.ok_or(RpcError::Contradiction(Contradiction::NoReceipts(at)))
    });
    let traces = answers.traces.as_ref().map(|traces| {
        let traces = decode::<Option<Vec<RawTrace>>>(GET_TRACES, traces)?;
        traces.ok_or(RpcError::Contradiction(Contradiction::NoTraces(at)))
    });
    let block = Extracted::new(
        header,
        transactions,
        receipts.transpose()?,
        traces.transpose()?,
    );
    let block = block.map_err(RpcError::Contradiction)?;
    plan.rows(&block).map(Some).map_err(RpcError::Content)
}

/// The result of one call, or why it has none.
type CallResult = Result<Box<RawValue>, RpcError>;

/// Splits the reply to a batch into the results of its calls, one for each of `methods` and in their
/// order.
///
/// # Errors
///
/// Fails if the reply as a whole is a refusal or no JSON-RPC. What is wrong with one call is in its
/// place.
fn results(reply: &[u8], methods: &[&'static str]) -> Result<Vec<CallResult>, RpcError> {
    // A node that takes no part of a batch answers with one error for all.
    if reply.trim_ascii_start().starts_with(b"{") {
        let answer: Answer = serde_json::from_slice(reply).map_err(RpcError::Reply)?;
        let method = methods.first().copied().unwrap_or_default();
        return Err(match answer.error {
            Some(error) => error.refused(method),
            None => RpcError::NoAnswer { method },
        });
    }
    let answers: Vec<Answer> = serde_json::from_slice(reply).map_err(RpcError::Reply)?;
    let mut places: Vec<_> = methods.iter().map(|_| None).collect();
    for answer in answers {
        let place = answer.id.and_then(|id| places.get_mut(id));
        // An answer to nothing that was asked says nothing about what was.
        let Some(place) = place else { continue };
        *place = Some(answer);
    }
    let results = places.into_iter().zip(methods).map(|(answer, method)| {
        let answer = answer.ok_or(RpcError::NoAnswer { method })?;
        match (answer.error, answer.result) {
            (Some(error), _) => Err(error.refused(method)),
            (None, Some(result)) => Ok(result),
            (None, None) => Err(RpcError::NoAnswer { method }),
        }
    });
    Ok(results.collect())
}

/// Errors returned by the requests of a [`Client`].
#[derive(Debug, thiserror::Error)]
pub enum RpcError {
    /// The node did not answer in time
    #[error("the node did not answer within {limit:?}")]
    Timeout {
        /// The configured limit
        limit: Duration,
    },

    /// The request or the reply did not get through
    #[error("failed to reach the node")]
    Transport(#[source] TransportError),

    /// The reply is not one of JSON-RPC
    #[error("the reply of the node is not JSON-RPC")]
    Reply(#[source] serde_json::Error),

    /// A batch came back without one of its answers
    #[error("the node left '{method}' unanswered")]
    NoAnswer {
        /// The method
        method: &'static str,
    },

    /// The node answered with an error
    #[error("the node refused '{method}' with code {code}: {message}")]
    Refused {
        /// The method
        method: &'static str,
        /// The code
        code: i64,
        /// What the node says about it
        message: String,
    },

    /// The result is not what the method returns
    #[error("the result of '{method}' is malformed")]
    Malformed {
        /// The method
        method: &'static str,
        /// The first field that is wrong
        source: serde_json::Error,
    },

    /// A block holds a value that no column can hold
    #[error("the block cannot be stored")]
    Content(#[source] ContentError),

    /// Two answers are not about the same thing
    #[error("the node contradicts itself")]
    Contradiction(#[source] Contradiction),

    /// The decode of a reply panicked, or the pool dropped it
    #[error("the decode of a reply panicked or was dropped")]
    DecodeLost,
}

impl RpcError {
    /// Whether the same request may succeed in a moment.
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Contradiction(_)) || self.is_outage()
    }

    /// Whether the node did not serve the request, and may later.
    ///
    /// A node that still contradicts itself after all retries does serve requests. Waiting longer
    /// for it could hide that it is wrong.
    pub const fn is_outage(&self) -> bool {
        match self {
            Self::Timeout { .. } => true,
            Self::Transport(err) => err.is_transient(),
            Self::Refused { code, .. } => is_outage_code(*code),
            Self::Reply(_)
            | Self::NoAnswer { .. }
            | Self::Malformed { .. }
            | Self::Content(_)
            | Self::Contradiction(_)
            | Self::DecodeLost => false,
        }
    }
}

/// Whether a node that answers with this error may serve the same request later.
const fn is_outage_code(code: i64) -> bool {
    // Not available now, over a limit, an internal error, and what some providers send in place of
    // HTTP status 429.
    matches!(code, -32002 | -32005 | -32603 | 429)
}

/// A block whose number is the one asked for.
fn is_at(asked: BlockNum, link: Link) -> Result<Link, Contradiction> {
    if link.number != asked {
        let sent = link.number;
        return Err(Contradiction::OtherBlock { asked, sent });
    }
    Ok(link)
}

/// A block that the chain is known to have.
fn exists(at: BlockNum, block: Option<BlockRows>) -> Result<BlockRows, RpcError> {
    block.ok_or(RpcError::Contradiction(Contradiction::NoBlock(at)))
}

fn decode<R: DeserializeOwned>(method: &'static str, result: &RawValue) -> Result<R, RpcError> {
    let result = serde_json::from_str(result.get());
    result.map_err(|source| RpcError::Malformed { method, source })
}

fn hex(number: BlockNum) -> String {
    format!("{:#x}", number.get())
}

/// One method and its arguments.
struct Call {
    method: &'static str,
    params: serde_json::Value,
}

impl Call {
    fn new(method: &'static str, params: serde_json::Value) -> Self {
        Self { method, params }
    }

    /// Asks for a block with only the hashes of its transactions.
    fn link(block: &str) -> Self {
        Self::new(GET_BLOCK, json!([block, false]))
    }

    fn numbered(self, id: usize) -> NumberedCall {
        NumberedCall {
            jsonrpc: "2.0",
            id,
            method: self.method,
            params: self.params,
        }
    }
}

#[derive(serde::Serialize)]
struct NumberedCall {
    jsonrpc: &'static str,
    id: usize,
    method: &'static str,
    params: serde_json::Value,
}

#[derive(serde::Deserialize)]
struct Answer {
    id: Option<usize>,
    /// `null` is a result: there is no such block.
    #[serde(default, deserialize_with = "present")]
    result: Option<Box<RawValue>>,
    error: Option<Refusal>,
}

fn present<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Box<RawValue>>, D::Error> {
    Box::deserialize(deserializer).map(Some)
}

#[derive(serde::Deserialize)]
struct Refusal {
    code: i64,
    message: String,
}

impl Refusal {
    fn refused(self, method: &'static str) -> RpcError {
        RpcError::Refused {
            method,
            code: self.code,
            message: self.message,
        }
    }
}
