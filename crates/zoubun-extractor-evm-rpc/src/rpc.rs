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
//! | The rows of a block, for all tables | `eth_getBlockByNumber` with whole transactions, and `eth_getBlockReceipts` |
//! | The chain | `eth_chainId` |
//!
//! Blocks are asked for by number and never by hash. A node that lacks `eth_getBlockReceipts` cannot
//! be used.
//!
//! [`HttpTransport`] accepts replies in zstd, Brotli and gzip, and HTTP/2 where TLS offers it.
//!
//! # Retries
//!
//! A request is repeated, with a growing delay, when it timed out, when the node was not reached,
//! when it was busy, and when its answers [contradict](Contradiction) each other. Each is about one
//! moment. [`Options::retries`] bounds that. A failure of the node that lasts longer is an
//! [outage](RpcError::is_outage), which the extractor waits out. Whatever would fail the same way again is returned at once: a refused method, a reply that
//! is not what the method returns, a [value](ContentError) that no row can hold. All requests are
//! reads, and a block leaves only when it is complete, so a repetition can neither deliver a row
//! twice nor skip one.

pub(crate) mod decode;
mod transport;
pub(crate) mod wire;

use std::{
    num::NonZeroUsize,
    sync::atomic::{
        AtomicU64,
        Ordering,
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
use tokio::{
    sync::Semaphore,
    task::JoinError,
};
use zoubun_schema::block::BlockNum;

pub use self::{
    decode::{
        ContentError,
        Contradiction,
    },
    transport::{
        HttpTransport,
        HttpTransportError,
        Transport,
        TransportError,
    },
};
use self::{
    decode::{
        UnusableBlock,
        block_rows,
    },
    wire::{
        Hex,
        RawBlock,
        RawLink,
        RawReceipt,
    },
};
use crate::{
    link::Link,
    logging,
    table::BlockRows,
};

const GET_BLOCK: &str = "eth_getBlockByNumber";
const GET_RECEIPTS: &str = "eth_getBlockReceipts";
const CHAIN_ID: &str = "eth_chainId";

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
    /// Which threads read the replies. Default [`Decoding::BlockingPool`].
    pub decoding: Decoding,
}

/// Where JSON becomes rows. A large block takes a while.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Decoding {
    /// On the blocking threads of tokio, so that nothing else waits for it.
    #[default]
    BlockingPool,
    /// In the task that needs the rows. For a runtime whose order of events has to repeat, which no
    /// other thread may then decide.
    Inline,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            max_requests: const { NonZeroUsize::new(16).expect("16 is non-zero") },
            timeout: Duration::from_secs(30),
            retries: 6,
            jitter_seed: 0,
            decoding: Decoding::default(),
        }
    }
}

/// A node, asked through `T`.
#[derive(Debug)]
pub struct Client<T> {
    transport: T,
    options: Options,
    permits: Semaphore,
    calls: AtomicU64,
}

impl<T: Transport> Client<T> {
    /// Sends nothing yet.
    pub fn new(transport: T, options: Options) -> Self {
        let permits = options.max_requests.get().min(Semaphore::MAX_PERMITS);
        Self {
            transport,
            options,
            permits: Semaphore::new(permits),
            calls: AtomicU64::new(0),
        }
    }

    /// A number that differs for every stream of waits, so that no two have the same.
    pub(crate) fn next_seed(&self) -> u64 {
        let call = self.calls.fetch_add(1, Ordering::Relaxed);
        self.options.jitter_seed.wrapping_add(call)
    }

    /// The EIP-155 ID of the chain that the node is on.
    pub(crate) async fn chain_id(&self) -> Result<u64, RpcError> {
        let id: Hex<u64> = self
            .retry(|| async {
                let [id] = self.send([Call::new(CHAIN_ID, json!([]))]).await?;
                decode(CHAIN_ID, &id)
            })
            .await?;
        Ok(id.0)
    }

    /// The newest block.
    pub(crate) async fn latest(&self) -> Result<Link, RpcError> {
        self.retry(|| async {
            let [latest] = self.send([Call::link("latest")]).await?;
            decode::<RawLink>(GET_BLOCK, &latest).map(Link::from)
        })
        .await
    }

    /// The newest block and the finalized one, from one view of the chain.
    pub(crate) async fn latest_and_finalized(&self) -> Result<(Link, Link), RpcError> {
        self.retry(|| async {
            let calls = [Call::link("latest"), Call::link("finalized")];
            let [latest, finalized] = self.send(calls).await?;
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
    pub(crate) async fn block(&self, at: BlockNum) -> Result<Option<BlockRows>, RpcError> {
        self.retry(|| self.try_block(at)).await
    }

    /// As [`block`](Self::block), where the chain is known to have one.
    pub(crate) async fn existing_block(&self, at: BlockNum) -> Result<BlockRows, RpcError> {
        self.retry(|| async move { exists(at, self.try_block(at).await?) })
            .await
    }

    /// The link of the block at `at`, where the chain is known to have one.
    pub(crate) async fn existing_link(&self, at: BlockNum) -> Result<Link, RpcError> {
        self.retry(|| async move {
            let [block] = self.send([Call::link(&hex(at))]).await?;
            let link = decode::<Option<RawLink>>(GET_BLOCK, &block)?;
            let link = link.ok_or(RpcError::Contradiction(Contradiction::NoBlock(at)))?;
            is_at(at, link.into()).map_err(RpcError::Contradiction)
        })
        .await
    }

    /// The answers for the blocks at `numbers`, asked for in one request. Nothing has looked into them
    /// yet.
    pub(crate) async fn fetch(&self, numbers: &[BlockNum]) -> Result<Vec<Reply>, RpcError> {
        self.retry(|| self.try_fetch(numbers)).await
    }

    /// Reads the answers for the block at `at`, where the chain is known to have one.
    pub(crate) async fn decode(&self, at: BlockNum, reply: Reply) -> Result<BlockRows, RpcError> {
        exists(at, self.compute(move || reply.block(at)).await?)
    }

    async fn try_block(&self, at: BlockNum) -> Result<Option<BlockRows>, RpcError> {
        // One number was asked for, so there is one reply.
        let Some(reply) = self.try_fetch(&[at]).await?.pop() else {
            return Ok(None);
        };
        self.compute(move || reply.block(at)).await
    }

    async fn try_fetch(&self, numbers: &[BlockNum]) -> Result<Vec<Reply>, RpcError> {
        let calls = numbers.iter().flat_map(|at| {
            [
                Call::new(GET_BLOCK, json!([hex(*at), true])),
                Call::new(GET_RECEIPTS, json!([hex(*at)])),
            ]
        });
        let mut results = self.send_all(calls.collect()).await?.into_iter();
        // One result came for each call, so none is left over.
        let replies = std::iter::from_fn(|| {
            let (block, receipts) = (results.next()?, results.next()?);
            Some(Reply { block, receipts })
        });
        Ok(replies.collect())
    }

    /// Runs work that keeps a thread busy.
    async fn compute<O: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<O, RpcError> + Send + 'static,
    ) -> Result<O, RpcError> {
        match self.options.decoding {
            Decoding::BlockingPool => tokio::task::spawn_blocking(work)
                .await
                .map_err(RpcError::Decoding)?,
            Decoding::Inline => work(),
        }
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

    /// As [`send_all`](Self::send_all), for a number of calls that is known.
    async fn send<const N: usize>(&self, calls: [Call; N]) -> Result<[Box<RawValue>; N], RpcError> {
        let results = self.send_all(calls.into()).await?;
        // SAFETY: one result came for each of the `N` calls.
        Ok(results
            .try_into()
            .expect("there should be a result per call"))
    }

    /// Sends one batch, once, and returns the results in the order of the calls.
    async fn send_all(&self, calls: Vec<Call>) -> Result<Vec<Box<RawValue>>, RpcError> {
        let methods: Vec<_> = calls.iter().map(|call| call.method).collect();
        let numbered: Vec<_> = (0..)
            .zip(calls)
            .map(|(id, call)| call.numbered(id))
            .collect();
        // SAFETY: the calls hold strings, numbers and booleans, which always serialize.
        let body = serde_json::to_vec(&numbered).expect("a request should serialize");
        let reply = {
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
                .map_err(RpcError::Transport)?
        };
        self.compute(move || results(&reply, &methods)).await
    }
}

/// Splits the reply to a batch into the results of its calls, in the order of `methods`.
fn results(reply: &[u8], methods: &[&'static str]) -> Result<Vec<Box<RawValue>>, RpcError> {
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
    results.collect()
}

/// What a node answered for one block, which nothing has looked into yet.
#[derive(Debug)]
pub(crate) struct Reply {
    block: Box<RawValue>,
    receipts: Box<RawValue>,
}

impl Reply {
    /// The block at `at` with its rows. `None` if the node has no such block.
    fn block(&self, at: BlockNum) -> Result<Option<BlockRows>, RpcError> {
        let Some(block) = decode::<Option<RawBlock>>(GET_BLOCK, &self.block)? else {
            return Ok(None);
        };
        is_at(at, block.link()).map_err(RpcError::Contradiction)?;
        let receipts = decode::<Option<Vec<RawReceipt>>>(GET_RECEIPTS, &self.receipts)?;
        let receipts = receipts.ok_or(RpcError::Contradiction(Contradiction::NoReceipts(at)))?;
        let rows = block_rows(block, receipts).map_err(|err| match err {
            UnusableBlock::Contradiction(err) => RpcError::Contradiction(err),
            UnusableBlock::Content(err) => RpcError::Content(err),
        })?;
        Ok(Some(rows))
    }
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

    /// A block holds a value that no row can hold
    #[error("the block cannot be stored")]
    Content(#[source] ContentError),

    /// Two answers are not about the same thing
    #[error("the node contradicts itself")]
    Contradiction(#[source] Contradiction),

    /// The thread that read the reply was lost
    #[error("the reply was not read to its end")]
    Decoding(#[source] JoinError),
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
            // Not available now, over a limit, an internal error, and what some providers send in
            // place of HTTP status 429.
            Self::Refused { code, .. } => matches!(code, -32002 | -32005 | -32603 | 429),
            Self::Reply(_)
            | Self::NoAnswer { .. }
            | Self::Malformed { .. }
            | Self::Content(_)
            | Self::Contradiction(_)
            | Self::Decoding(_) => false,
        }
    }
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
