//! The history of a chain: blocks that are final, and so go to the tables without a ring.
//!
//! Each [`Stretch`] is read by a pipeline of two tasks, once for all tables that need it. The first
//! asks for blocks, several requests ahead of the block that is due, and has the replies decoded, also
//! several at once. The second puts the blocks of one commit together, and gives each table its rows.
//! Between them is a short queue, and a full one makes the first wait. A reply that is not decoded yet
//! counts as a request that is not done. So what is held in memory does not grow with the history.
//!
//! Blocks leave both stages in the order of the chain. A reply that is late, slow to decode, or has to
//! be asked for again holds back those behind it, and none overtakes it.
//!
//! When the node is out of reach, a pipeline begins again by itself, after the last block that it
//! handed on. The others and the tail go on meanwhile.

pub(crate) mod window;

use std::{
    collections::BTreeMap,
    future::pending,
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

use arrow_array::RecordBatch;
use futures::{
    StreamExt as _,
    future::try_join_all,
    stream::FuturesUnordered,
};
use tokio::{
    sync::mpsc::{
        self,
        Receiver,
        Sender,
    },
    task::{
        JoinError,
        JoinSet,
    },
};
use zoubun_schema::{
    block::{
        BlockHash,
        BlockNum,
    },
    weighted::append_weight,
};

use self::window::{
    Action,
    Event,
    Limits,
    Window,
};
use crate::{
    frontier::{
        SeamError,
        Stretch,
        meet,
    },
    link::Link,
    plan::Plan,
    restarts::Restarts,
    rpc::{
        Client,
        ReadBlocks,
        RpcError,
        Transport,
    },
    table::BlockRows,
};

/// How many decoded replies wait between the two stages.
const QUEUE: usize = 2;

/// How the blocks before the first one of the tail are read.
///
/// Per partition, up to `reorder_blocks` and twice `commit_blocks` blocks are in memory, and a few
/// requests between the stages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Backfill {
    /// Into how many ranges the history is cut when the tables are created. They are read side by
    /// side. A short history is cut into fewer.
    pub partitions: NonZeroUsize,
    /// How many requests of one partition wait for the node, or for the decode of their reply, at the
    /// same time. The bounds on [all requests](crate::rpc::Options::max_requests) and on
    /// [all decodes](crate::rpc::Options::max_decodes) stand above it.
    pub requests: NonZeroUsize,
    /// How many blocks one request asks for. More of them save round trips and compress better, and
    /// a slow block delays those in its request. Nodes limit how many calls a batch may have, and
    /// each block is one, and one more each if a table needs receipts or traces.
    pub request_blocks: NonZeroUsize,
    /// How many blocks of one partition may be ready and wait for a lower one that is late. A place
    /// is kept for each block that is asked for, so with fewer than `requests` times
    /// `request_blocks` not all requests are used.
    pub reorder_blocks: usize,
    /// How many blocks go into one commit. Every start reads the whole log of commits, so with few
    /// blocks in each, a long history makes it slow.
    pub commit_blocks: NonZeroUsize,
}

/// Blocks of one range that follow each other, for one commit of one table.
#[derive(Debug)]
pub struct Chunk {
    /// The end of the range, which tells it from the others.
    pub end: BlockNum,
    /// What the first block names as its parent.
    pub parent: BlockHash,
    /// The last block.
    pub last: Link,
    /// The rows of all blocks that have any, with the weight 1.
    pub rows: Vec<RecordBatch>,
}

/// The running pipelines. Dropping it stops them.
#[derive(Debug)]
pub struct Pipelines(JoinSet<Result<(), BackfillError>>);

impl Pipelines {
    /// Starts one for each of `stretches`. What they read for a table comes out of its receiver, in
    /// the order of the plan, whichever pipeline is first. It ends when all of them have.
    ///
    /// `max_delay` is the longest that one waits before it begins again.
    pub fn start<T: Transport + 'static>(
        client: &Arc<Client<T>>,
        plan: &Arc<Plan>,
        options: &Backfill,
        max_delay: Duration,
        stretches: Vec<Stretch>,
    ) -> (Self, Vec<Receiver<Chunk>>) {
        let channels = plan.tables.iter().map(|_| mpsc::channel(1));
        let (tables, chunks): (Vec<_>, Vec<_>) = channels.unzip();
        // Spawned by tokio itself, because this crate does without DataFusion on purpose. The simulation
        // varies the order by the turns that its node gives up instead.
        let mut running = JoinSet::new();
        for stretch in stretches {
            let pipeline = Pipeline {
                client: Arc::clone(client),
                plan: Arc::clone(plan),
                options: *options,
                next: stretch.next(),
                stretch,
                below: None,
                tables: tables.clone(),
                restarts: Restarts::new(max_delay, client.next_seed()),
            };
            running.spawn(pipeline.run());
        }
        (Self(running), chunks)
    }

    /// Waits until all of them have read everything, or one has failed for good.
    pub async fn finish(&mut self) -> Result<(), BackfillError> {
        while let Some(ended) = self.0.join_next().await {
            ended.map_err(BackfillError::Stage)??;
        }
        Ok(())
    }

    /// Stops them, and waits until they have.
    pub async fn stop(mut self) {
        self.0.shutdown().await;
    }
}

/// Why the history was not read to its end.
#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    /// The node did not serve a block
    #[error("failed to read a block")]
    Read(#[source] RpcError),

    /// A block does not follow the one below it
    #[error("the blocks do not follow each other")]
    Seam(#[source] SeamError),

    /// A stage panicked
    #[error("a stage did not end by itself")]
    Stage(#[source] JoinError),

    /// Every stage ended, and blocks are missing
    #[error("the blocks from {next} to {end} were not read")]
    Unfinished {
        /// The first missing block
        next: BlockNum,
        /// The block after the last one
        end: BlockNum,
    },
}

impl BackfillError {
    /// Whether the node did not serve a block, and may later.
    const fn is_outage(&self) -> bool {
        match self {
            Self::Read(err) => err.is_outage(),
            Self::Seam(_) | Self::Stage(_) | Self::Unfinished { .. } => false,
        }
    }
}

/// The second stage of one pipeline, which also starts the first.
#[derive(Debug)]
struct Pipeline<T> {
    client: Arc<Client<T>>,
    plan: Arc<Plan>,
    options: Backfill,
    stretch: Stretch,
    /// The first block that was not handed on.
    next: BlockNum,
    /// The last one that was.
    below: Option<Link>,
    /// In the order of the plan.
    tables: Vec<Sender<Chunk>>,
    restarts: Restarts,
}

impl<T: Transport + 'static> Pipeline<T> {
    /// Reads the stretch to its end, however often the node is out of reach.
    async fn run(mut self) -> Result<(), BackfillError> {
        while self.next < self.stretch.end {
            let mut stages = JoinSet::new();
            let (blocks, grouping) = mpsc::channel(QUEUE);
            let window = Window::new(
                self.next.get()..self.stretch.end.get(),
                // None of them is more than 64 bits wide.
                Limits {
                    requests: self.options.requests.get(),
                    request_blocks: self.options.request_blocks.get() as u64,
                    reorder_blocks: self.options.reorder_blocks as u64,
                },
            );
            stages.spawn(fetch(
                Arc::clone(&self.client),
                Arc::clone(&self.plan),
                window,
                blocks,
            ));
            self.group(grouping).await?;
            if self.next >= self.stretch.end {
                break;
            }
            // The input ended early. The first stage knows why.
            let err = self.failure(stages).await;
            if !err.is_outage() {
                return Err(err);
            }
            self.restarts.wait("history", &err).await;
        }
        Ok(())
    }

    async fn failure(&self, mut stages: JoinSet<Result<(), BackfillError>>) -> BackfillError {
        while let Some(ended) = stages.join_next().await {
            if let Err(err) = ended.map_err(BackfillError::Stage).flatten() {
                return err;
            }
        }
        BackfillError::Unfinished {
            next: self.next,
            end: self.stretch.end,
        }
    }

    /// Puts the blocks of each commit together and hands them on, until no more come. The last
    /// commit can have fewer, so that an outage takes back nothing that was read.
    async fn group(&mut self, mut replies: Receiver<Vec<BlockRows>>) -> Result<(), BackfillError> {
        let mut open = Vec::new();
        while let Some(blocks) = replies.recv().await {
            for block in blocks {
                let last = open.last().map(|block: &BlockRows| block.link);
                if let Some(below) = last.or(self.below) {
                    let Link {
                        number,
                        parent_hash,
                        ..
                    } = block.link;
                    meet(number, parent_hash, below.hash).map_err(BackfillError::Seam)?;
                }
                open.push(block);
                if open.len() == self.options.commit_blocks.get() {
                    self.hand_on(std::mem::take(&mut open)).await;
                }
            }
        }
        self.hand_on(open).await;
        Ok(())
    }

    /// Gives each table what it needs of `blocks`, and waits until all have taken it.
    async fn hand_on(&mut self, blocks: Vec<BlockRows>) {
        let Some(last) = blocks.last().map(|block| block.link) else {
            return;
        };
        let sent = self
            .tables
            .iter()
            .enumerate()
            .filter_map(|(table, chunks)| {
                let chunk = self.chunk(table, &blocks)?;
                Some(chunks.send(chunk))
            });
        if try_join_all(sent).await.is_err() {
            // The table has stopped. Its error ends this too, and nothing more can be handed on.
            pending::<()>().await;
        }
        self.next = BlockNum::new(last.number.get() + 1);
        self.below = Some(last);
        self.restarts.reset();
    }

    /// The part of `blocks` that the table at `table` does not have yet.
    fn chunk(&self, table: usize, blocks: &[BlockRows]) -> Option<Chunk> {
        let from = self.stretch.tables[table]?;
        let missing = blocks.iter().filter(|block| block.link.number >= from);
        let missing: Vec<_> = missing.map(|block| block.of(table)).collect();
        let (first, last) = (missing.first()?.link, missing.last()?.link);
        let rows = missing.into_iter().filter_map(|block| block.rows);
        let rows = rows.map(|rows| {
            // SAFETY: no field of the catalog has that name.
            append_weight(&rows).expect("a planned table should have no weight")
        });
        Some(Chunk {
            end: self.stretch.end,
            parent: first.parent_hash,
            last,
            rows: rows.collect(),
        })
    }
}

/// Asks for the blocks of `window`, and passes them on in their order.
///
/// It ends without an error when the next stage is gone, which knows the reason.
async fn fetch<T: Transport>(
    client: Arc<Client<T>>,
    plan: Arc<Plan>,
    mut window: Window,
    blocks: Sender<Vec<BlockRows>>,
) -> Result<(), BackfillError> {
    let mut asked = FuturesUnordered::new();
    let mut done: BTreeMap<_, Result<ReadBlocks, _>> = BTreeMap::new();
    let mut room: Option<mpsc::Permit<'_, _>> = None;
    let mut event = Event::Start;
    loop {
        for action in window.step(event) {
            match action {
                Action::Ask(numbers) => {
                    let (client, plan) = (&client, &plan);
                    asked.push(async move {
                        let first = numbers.start;
                        let numbers: Vec<_> = numbers.map(BlockNum::new).collect();
                        (first, client.existing_blocks(plan, &numbers).await)
                    });
                }
                Action::Pass(first) => {
                    // SAFETY: the window names a request that is done, once, and only after `Room`.
                    let read = done.remove(&first).expect("there should be a result");
                    let place = room.take().expect("there should be room");
                    let ReadBlocks { blocks, failed } = read.map_err(BackfillError::Read)?;
                    // Those below the one that failed are not lost with it.
                    place.send(blocks);
                    if let Some(err) = failed {
                        return Err(BackfillError::Read(err));
                    }
                }
                Action::Finish => return Ok(()),
            }
        }
        // The requests are driven also while there is no room. They hold permits that other streams
        // wait for.
        event = tokio::select! {
            biased;
            place = blocks.reserve(), if room.is_none() => {
                let Ok(place) = place else { return Ok(()) };
                room = Some(place);
                Event::Room
            }
            Some((first, read)) = asked.next() => {
                match read {
                    // Waiting does not help, so nothing below it has to be waited for.
                    Err(err) if !err.is_outage() => return Err(BackfillError::Read(err)),
                    // An outage counts when the block is due. A lower one may still be on its way.
                    read => done.insert(first, read),
                };
                Event::Done(first)
            }
            // Not before `Finish`. If it were, the group would find blocks missing.
            else => return Ok(()),
        };
    }
}
