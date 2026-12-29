//! Keeps the tables of a chain. They share what is read, and each has a tail, a ring and a
//! writer of its own.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{
            AtomicBool,
            Ordering,
        },
    },
    time::Duration,
};

use arrow_schema::SchemaRef;
use futures::future::try_join_all;
use tokio::sync::{
    Notify,
    mpsc::Receiver,
};
use zoubun_diff::{
    chain::{
        self,
        OpenError,
        StartAt,
        Tail,
        TailError,
    },
    ring::{
        self,
        BrokenLinks,
        Item,
        Length,
        Reader,
    },
};
use zoubun_schema::block::{
    BlockHash,
    BlockNum,
};
use zoubun_table_manager::{
    CreateError,
    TableManager,
    TableName,
    Zail,
    ZailCreation,
};
use zoubun_table_zail::{
    self as zail,
    AppendError,
    CommitError,
    Opened,
    ResumeError,
    Seq,
    WriterSetup,
    entry::Source,
};

use crate::{
    backfill::{
        Backfill,
        BackfillError,
        Chunk,
        Pipelines,
    },
    finality::FinalitySource,
    frontier::{
        Frontier,
        Position,
        SeamError,
        origin,
        stretches,
    },
    heads::{
        self,
        Limits,
    },
    link::Link,
    logging,
    node::{
        TableNode,
        is_outage,
    },
    plan::{
        Plan,
        PlanError,
        TablePlan,
    },
    restarts::Restarts,
    resume::{
        Check,
        ResumePoint,
        ResumePointError,
    },
    round::{
        Round,
        final_number,
        view,
    },
    rpc::{
        Client,
        RpcError,
        Transport,
    },
    table::TableConfig,
    writer::{
        TableWriter,
        WriteError,
    },
};

/// What is extracted, and from where on.
#[derive(Debug, Clone)]
pub struct Config {
    /// The EIP-155 ID that the node must report.
    pub chain_id: u64,
    /// The first block of every table. It must be final when the tables are created, and cannot be
    /// changed after.
    pub start_block: BlockNum,
    /// How what was final before the tables were created is read.
    pub backfill: Backfill,
    /// What makes a block final.
    pub finality: FinalitySource,
    /// How many blocks the ring of each table holds. See the [crate](crate#the-length-of-the-ring)
    /// for how many are needed.
    pub ring_length: Length,
    /// How long to wait after the head was read and everything up to it was handed on. A
    /// [notification](crate::rpc::Options::new_heads) of the node ends the wait early, and nothing
    /// makes it longer.
    pub poll_interval: Duration,
    /// The longest wait before a stream that lost the node, or its table, begins again. The first
    /// wait is one second, and each one after it is twice as long, until something is committed, or
    /// the subscription to new heads has delivered a notification. Up to as much again is added at
    /// random.
    pub max_restart_delay: Duration,
    /// The tables, at least one. Each has its own ring, commits and progress. Two can have the same
    /// kind of row and other columns, and none can share a name.
    pub tables: Vec<TableConfig>,
}

/// Creates or finds the configured tables, and returns the future that keeps them up to date.
///
/// The future runs until something fails that waiting does not repair. Dropping it stops the
/// extraction, and loses nothing.
///
/// `new_writer` is called each time a table is opened. Every setup needs a new random ID.
///
/// # Errors
///
/// No table was changed, except that missing ones were created. See [`StartError`].
///
/// The future ends with a [`RunError`]. Every table has stopped then. What was committed stays, and
/// the next start goes on from it.
pub async fn new<'a, T: Transport + 'static>(
    config: &'a Config,
    client: &'a Arc<Client<T>>,
    tables: &'a TableManager,
    new_writer: impl Fn() -> WriterSetup + Send + Sync,
) -> Result<impl Future<Output = Result<Infallible, RunError>> + Send, StartError> {
    let start = async {
        let plan = Plan::new(&config.tables).map_err(StartError::Plan)?;
        log_plan(&plan);
        let extraction = Extraction {
            config,
            plan: Arc::new(plan),
            client,
            tables,
            new_writer,
            wake: Notify::new(),
        };
        let prepared = extraction.prepare().await?;
        Ok((extraction, prepared))
    };
    let (extraction, prepared) = start.await.inspect_err(|err: &StartError| {
        tracing::error!(
            error = %err,
            error_source = logging::error_source(err),
            "extraction did not start"
        );
    })?;
    Ok(async move { extraction.run(prepared).await })
}

/// Errors returned by [`new`].
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The configured tables cannot be made. The node was not asked for anything
    #[error("the configuration of the tables is not valid")]
    Plan(#[source] PlanError),

    /// The node did not say which chain it is on
    #[error("failed to read the chain ID")]
    ReadChain(#[source] RpcError),

    /// The node is on another chain
    #[error("the node is on chain {reported}, not on {configured}")]
    OtherChain {
        /// The ID that the node reports
        reported: u64,
        /// The configured ID
        configured: u64,
    },

    /// A table of traces is configured, and the node does not serve them
    ///
    /// No table was created or written to. See [what traces need](crate#what-traces-need).
    #[error("the node does not serve the traces that a table needs")]
    Traces(#[source] RpcError),

    /// The node did not say what is final
    #[error("failed to read what is final")]
    Head(#[source] RpcError),

    /// A table cannot go on
    #[error("the extraction of {table} did not start")]
    Table {
        /// The table
        table: TableName,
        /// The reason
        source: Box<PrepareError>,
    },
}

impl StartError {
    fn of(table: &TableName, err: PrepareError) -> Self {
        let (table, source) = (table.clone(), Box::new(err));
        Self::Table { table, source }
    }

    /// Whether waiting may repair it: the node did not answer, or it is behind the one that was asked
    /// before.
    fn is_transient(&self) -> bool {
        match self {
            Self::ReadChain(err) | Self::Traces(err) | Self::Head(err) => err.is_outage(),
            Self::Plan(_) | Self::OtherChain { .. } => false,
            Self::Table { source, .. } => match &**source {
                PrepareError::ResumePoint(ResumePointError::Block(err)) => err.is_outage(),
                PrepareError::ResumePoint(ResumePointError::Behind { .. }) => true,
                PrepareError::ResumePoint(_) | PrepareError::Create(_) => false,
            },
        }
    }
}

/// The extraction stopped, for all tables
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The node did not say what its newest block is
    #[error("failed to read the head of the chain")]
    Head(#[source] RpcError),

    /// The history was not read
    #[error("failed to read the history")]
    Backfill(#[source] BackfillError),

    /// The tables were not made ready again, after a failure that a restart repairs
    #[error("failed to start again")]
    Restart(#[source] StartError),

    /// One table cannot go on
    #[error("the extraction of {table} stopped")]
    Table {
        /// The table that stopped first
        table: TableName,
        /// The reason
        source: Box<TableError>,
    },
}

impl RunError {
    fn of(table: &TableName, err: TableError) -> Self {
        let (table, source) = (table.clone(), Box::new(err));
        Self::Table { table, source }
    }

    /// Whether the tables can go on once they are opened again.
    fn is_transient(&self) -> bool {
        match self {
            Self::Head(err) => err.is_outage(),
            // The history waits out an outage by itself.
            Self::Backfill(_) => false,
            Self::Restart(err) => err.is_transient(),
            Self::Table { source, .. } => source.is_transient(),
        }
    }
}

/// Why a table was not made ready. No row was written to it.
#[derive(Debug, thiserror::Error)]
pub enum PrepareError {
    /// The table was not created, or exists with other columns, another chain or another start block
    #[error("failed to create or open the table")]
    Create(#[source] CreateError<zail::CreateError>),

    /// It is not known where to go on
    #[error("the table cannot go on")]
    ResumePoint(#[source] ResumePointError),
}

/// Why a table stopped.
#[derive(Debug, thiserror::Error)]
pub enum TableError {
    /// The table was not taken back to where it goes on
    #[error("failed to resume the table")]
    Resume(#[source] ResumeError),

    /// The tail did not start, for example because the start block is not final yet
    #[error("failed to start following the chain")]
    Open(#[source] OpenError<BlockHash>),

    /// The chain cannot be followed any further
    ///
    /// After [`ForkBeyondRing`](TailError::ForkBeyondRing) the next start repairs the table.
    #[error("failed to follow the chain")]
    Tail(#[source] TailError<BlockHash>),

    /// The links of the node contradict each other
    #[error("the blocks of the chain contradict each other")]
    Links(#[source] BrokenLinks),

    /// Two parts of the history, or the history and the tail, do not meet
    ///
    /// Both sides may be in the table already. The blocks were final, so the node contradicts itself
    /// or changed to another chain.
    #[error("the parts of the chain do not follow each other")]
    Seam(#[source] SeamError),

    /// The changes were not committed
    #[error("failed to append to the table")]
    Append(#[source] AppendError),
}

impl TableError {
    fn of_write(err: WriteError) -> Self {
        match err {
            WriteError::Seam(err) => Self::Seam(err),
            WriteError::Append(err) => Self::Append(err),
        }
    }

    /// Whether the table can go on once it is opened again: the node did not answer and may later, or
    /// the log of the table went on without this writer, or may have.
    fn is_transient(&self) -> bool {
        match self {
            Self::Open(OpenError::Head(err) | OpenError::Block(err))
            | Self::Tail(TailError::Head(err) | TailError::Block(err)) => is_outage(err),
            Self::Append(AppendError::Commit(err)) | Self::Resume(ResumeError::Commit(err)) => {
                matches!(
                    err,
                    CommitError::Conflict { .. } | CommitError::Unresolved { .. }
                )
            }
            Self::Open(_)
            | Self::Tail(_)
            | Self::Links(_)
            | Self::Seam(_)
            | Self::Append(_)
            | Self::Resume(_) => false,
        }
    }
}

/// What a table commits next.
enum Next {
    Tail(Option<Item<Link>>),
    Chunk(Chunk),
}

/// The extraction of one chain. What there is one of for each table, is in the order of the plan.
struct Extraction<'a, T, W> {
    config: &'a Config,
    plan: Arc<Plan>,
    client: &'a Arc<Client<T>>,
    tables: &'a TableManager,
    new_writer: W,
    /// Ends the wait between two looks at the chain. Holds one wake at the most.
    wake: Notify,
}

/// A table that is open, and where it goes on. Nothing was written yet, except its creation.
struct Prepared {
    opened: Opened,
    seq: Seq,
    frontier: Frontier,
}

/// Whether each table has a commit since it was last opened.
struct Progress(BTreeMap<TableName, AtomicBool>);

impl Progress {
    fn new(plan: &Plan) -> Self {
        let tables = plan.tables.iter();
        Self(
            tables
                .map(|table| (table.name.clone(), false.into()))
                .collect(),
        )
    }

    fn note(&self, table: &TableName) {
        if let Some(progress) = self.0.get(table) {
            progress.store(true, Ordering::Relaxed);
        }
    }

    /// Whether what failed had succeeded before.
    fn before(&self, err: &RunError) -> bool {
        let mut tables = self.0.iter().filter(|(name, _)| match err {
            RunError::Table { table, .. } => *name == table,
            _ => true,
        });
        tables.any(|(_, progress)| progress.load(Ordering::Relaxed))
    }
}

impl<T: Transport + 'static, W: Fn() -> WriterSetup + Send + Sync> Extraction<'_, T, W> {
    /// Opens the tables and finds where they go on. All of them are found before any is written to, so
    /// one that cannot go on leaves the others as they are.
    async fn prepare(&self) -> Result<Vec<Prepared>, StartError> {
        let configured = self.config.chain_id;
        let reported = self.client.chain_id().await;
        let reported = reported.map_err(StartError::ReadChain)?;
        if reported != configured {
            return Err(StartError::OtherChain {
                reported,
                configured,
            });
        }
        if self.plan.calls.traces {
            let served = self.client.check_traces().await;
            served.map_err(StartError::Traces)?;
        }
        let opened = self.plan.tables.iter().map(|table| self.open(table));
        let opened = try_join_all(opened).await?;

        let finality = self.config.finality;
        let head = view(self.client, finality)
            .await
            .map_err(StartError::Head)?;
        let up_to = final_number(&head);
        let mut check = Check::new(self.client, finality, up_to);
        let mut points = Vec::new();
        let candidates: Vec<_> = opened.iter().map(Opened::candidates).collect();
        for (table, candidates) in self.plan.tables.iter().zip(candidates) {
            let point = check.newest_final(candidates).await;
            let point = point.map_err(PrepareError::ResumePoint);
            points.push(point.map_err(|err| StartError::of(&table.name, err))?);
        }
        // The tail of a new table begins at a block that is final: where those of the others are, so
        // that the same blocks are history for all, or at the newest one.
        let begun = points.iter().filter_map(|point| point.frontier.as_ref());
        let tail = begun.map(Frontier::tail_start).min().unwrap_or(up_to);
        let prepared = opened.into_iter().zip(points).map(|(opened, point)| {
            let ResumePoint { seq, frontier } = point;
            Prepared {
                opened,
                seq,
                frontier: frontier.unwrap_or_else(|| self.first_frontier(tail)),
            }
        });
        Ok(prepared.collect())
    }

    /// What a table that has read nothing has to read.
    fn first_frontier(&self, tail: BlockNum) -> Frontier {
        let start = self.config.start_block;
        let Backfill {
            partitions,
            commit_blocks,
            ..
        } = self.config.backfill;
        Frontier::plan(
            start,
            tail.max(start),
            partitions.get(),
            commit_blocks.get(),
        )
    }

    async fn open(&self, table: &TablePlan) -> Result<Opened, StartError> {
        let Config {
            chain_id,
            start_block,
            ..
        } = self.config;
        let creation = ZailCreation {
            setup: (self.new_writer)(),
            table: table.declaration(),
            source: Source {
                name: "evm-rpc".to_owned(),
                fingerprint: format!("eip155:{chain_id}"),
            },
            start: origin(*start_block),
        };
        let opened = self.tables.create::<Zail>(&table.name, creation).await;
        opened.map_err(|err| StartError::of(&table.name, PrepareError::Create(err)))
    }

    /// Keeps the tables up to date, and listens for new heads meanwhile.
    ///
    /// The subscription does not begin again with the tables, so a node that refused it is not asked
    /// a second time.
    async fn run(self, first: Vec<Prepared>) -> Result<Infallible, RunError> {
        let tables = self.keep(first);
        let options = self.client.options();
        let Some(heads) = &options.new_heads else {
            return tables.await;
        };
        let limits = Limits {
            timeout: options.timeout,
            max_delay: self.config.max_restart_delay,
            seed: self.client.next_seed(),
        };
        tokio::select! {
            // A random order would keep a simulation from repeating.
            biased;
            ended = tables => ended,
            never = heads::listen(&**heads, limits, &self.wake) => match never {},
        }
    }

    /// Follows the chain, and opens the tables again when that repairs a failure.
    ///
    /// All of them are opened, also when only one has failed. They share what is read, so one that
    /// went back would need blocks that the others have.
    async fn keep(&self, first: Vec<Prepared>) -> Result<Infallible, RunError> {
        let mut restarts = Restarts::new(self.config.max_restart_delay, self.client.next_seed());
        let mut prepared = first;
        loop {
            let progress = Progress::new(&self.plan);
            let mut err = match self.follow(prepared, &progress).await {
                Err(err) => err,
                Ok(never) => match never {},
            };
            if progress.before(&err) {
                restarts.reset();
            }
            prepared = loop {
                if !err.is_transient() {
                    log_stop(&err);
                    return Err(err);
                }
                restarts.wait("tables", &err).await;
                match self.prepare().await {
                    Ok(prepared) => break prepared,
                    Err(again) => err = RunError::Restart(again),
                }
            };
        }
    }

    /// Reads and writes from one opening of the tables to the first failure.
    async fn follow(
        &self,
        mut prepared: Vec<Prepared>,
        progress: &Progress,
    ) -> Result<Infallible, RunError> {
        let frontiers = prepared.iter_mut().map(|table| &mut table.frontier);
        let history = stretches(frontiers.collect());
        let lowest_tail = prepared.iter().map(|table| table.frontier.tail_start());
        let lowest_tail = lowest_tail.min().unwrap_or(BlockNum::new(0));
        let positions = prepared.iter().map(|table| table.frontier.tail());
        let positions: Vec<_> = positions.collect();
        let names = || self.plan.tables.iter().map(|table| &table.name);

        let mut writers = Vec::new();
        for (table, prepared) in names().zip(prepared) {
            let writer = resume(table, prepared).await;
            writers.push(writer.map_err(|err| RunError::of(table, err))?);
        }
        let round = Round::begin(self.client, &self.plan, self.config.finality).await;
        let round = round.map_err(RunError::Head)?;
        let mut tails = Vec::new();
        let mut readers = Vec::new();
        for (table, position) in positions.into_iter().enumerate() {
            let opened = self.open_tail(&round, table, position).await;
            let name = &self.plan.tables[table].name;
            let (tail, reader) = opened.map_err(|err| RunError::of(name, err))?;
            tails.push(tail);
            readers.push(reader);
        }

        let Config {
            backfill,
            max_restart_delay,
            ..
        } = self.config;
        let (mut pipelines, chunks) = Pipelines::start(
            self.client,
            &self.plan,
            backfill,
            *max_restart_delay,
            history,
        );
        let drains = names().zip(writers).zip(readers).zip(chunks);
        let drains = drains.map(|(((table, writer), reader), chunks)| {
            let drain = self.drain(table, reader, chunks, writer, progress);
            async move { drain.await.map_err(|err| RunError::of(table, err)) }
        });
        // A tail waits when its ring is full, and a pipeline when a chunk is not taken, so neither is
        // further ahead than that.
        let backfill = async { pipelines.finish().await.map_err(RunError::Backfill) };
        let ended = tokio::try_join!(
            self.poll(&round, tails, lowest_tail),
            backfill,
            try_join_all(drains),
        );
        pipelines.stop().await;
        ended.map(|(never, ..)| never)
    }

    async fn open_tail<'r>(
        &self,
        round: &'r Round<'_, T>,
        table: usize,
        position: Position,
    ) -> Result<(Tail<TableNode<'r, T>>, Reader<Link>), TableError> {
        let start = match position {
            Position::Unread { at, .. } => StartAt::Fresh(at),
            Position::Read(last) => StartAt::Resumed {
                position: last.number,
                identity: last.hash,
            },
        };
        let options = ring::Options {
            length: self.config.ring_length,
            schema: SchemaRef::clone(&self.plan.tables[table].schema),
            readers: NonZeroUsize::MIN,
        };
        let opened = chain::open(TableNode::new(round, table), &options, start).await;
        let (tail, mut readers) = opened.map_err(TableError::Open)?;
        // SAFETY: a ring has as many readers as were asked for, which is one.
        let reader = readers.pop().expect("the ring should have a reader");
        Ok((tail, reader))
    }

    /// Compares the chain with the rings, again and again. `reached` is the lowest block that a tail
    /// begins at.
    ///
    /// How a new head is learned of is decided only here: a round can begin for any reason. The poll
    /// is due whatever becomes of the subscription.
    async fn poll(
        &self,
        round: &Round<'_, T>,
        mut tails: Vec<Tail<TableNode<'_, T>>>,
        mut reached: BlockNum,
    ) -> Result<Infallible, RunError> {
        // A round holds no more blocks than a ring does.
        let ahead = self.config.ring_length.get() as u64;
        loop {
            let limit = BlockNum::new(reached.get().saturating_add(ahead));
            if let Some(number) = round.next(limit).await.map_err(RunError::Head)? {
                let ticks = self.plan.tables.iter().zip(tails);
                let ticks = ticks.map(|(table, tail)| async move {
                    let ticked = tail.tick().await.map_err(TableError::Tail);
                    ticked.map_err(|err| RunError::of(&table.name, err))
                });
                tails = try_join_all(ticks).await?;
                reached = number;
            }
            if reached < limit {
                let notified = self.wake.notified();
                // Which of the two ended the wait does not matter: the head is read either way.
                let _ = tokio::time::timeout(self.config.poll_interval, notified).await;
            }
        }
    }

    /// Commits the steps of the tail and the chunks of history as they come, until the tail is gone.
    /// The tail knows why it ended.
    async fn drain(
        &self,
        table: &TableName,
        mut reader: Reader<Link>,
        mut chunks: Receiver<Chunk>,
        mut writer: TableWriter,
        progress: &Progress,
    ) -> Result<(), TableError> {
        let mut after_tail = false;
        loop {
            // A tail that always has a step ready would keep the history out, so the two take turns.
            // An empty and a closed channel both mean that no chunk is there to take one.
            let turn = after_tail.then(|| chunks.try_recv().ok()).flatten();
            after_tail = false;
            let next = match turn {
                Some(chunk) => Next::Chunk(chunk),
                None => tokio::select! {
                    biased;
                    item = reader.next() => Next::Tail(item.map_err(TableError::Links)?),
                    Some(chunk) = chunks.recv() => Next::Chunk(chunk),
                },
            };
            match next {
                Next::Tail(None) => return Ok(()),
                Next::Tail(Some(Item::Delta(delta))) => writer.add(&delta),
                Next::Tail(Some(Item::Boundary(boundary))) => {
                    let retracted = writer.commit_tail(&boundary).await;
                    let retracted = retracted.map_err(TableError::of_write)?;
                    after_tail = true;
                    progress.note(table);
                    if retracted > 0 {
                        tracing::info!(
                            table_name = %table,
                            block_height = %boundary.closed.number,
                            block_hash = %boundary.closed.hash,
                            retracted_blocks = retracted,
                            "reorg applied"
                        );
                    }
                }
                Next::Chunk(chunk) => {
                    let committed = writer.commit_chunk(chunk, self.config.finality).await;
                    committed.map_err(TableError::of_write)?;
                    progress.note(table);
                    if writer.is_backfilled() {
                        tracing::info!(table_name = %table, "history completed");
                    }
                }
            }
        }
    }
}

/// Takes the table back to where it goes on. That is a commit of its own if anything follows.
async fn resume(table: &TableName, prepared: Prepared) -> Result<TableWriter, TableError> {
    let Prepared {
        opened,
        seq,
        frontier,
    } = prepared;
    let (head, settled) = (opened.head(), opened.settled());
    let appender = opened.resume_at(seq).await.map_err(TableError::Resume)?;
    let resumed = if seq == head {
        head
    } else {
        Seq::new(head.get() + 1)
    };
    tracing::info!(
        table_name = %table,
        block_height = appender.end().position,
        undone_commits = head.get() - seq.get(),
        unfinished_ranges = frontier.ranges().len(),
        "table resumed"
    );
    Ok(TableWriter::new(appender, resumed, settled, frontier))
}

fn log_plan(plan: &Plan) {
    for table in &plan.tables {
        tracing::info!(
            table_name = %table.name,
            row_kind = ?table.kind,
            columns = ?table.columns,
            "table planned"
        );
    }
    tracing::info!(
        whole_transactions = plan.calls.whole_transactions,
        receipts = plan.calls.receipts,
        traces = plan.calls.traces,
        "calls planned"
    );
}

fn log_stop(err: &RunError) {
    if let RunError::Table { table, source } = err
        && let TableError::Tail(TailError::ForkBeyondRing { length, pointer }) = &**source
    {
        tracing::error!(
            table_name = %table,
            ring_length = length,
            block_height = %pointer.position,
            block_hash = %pointer.identity,
            error = %err,
            error_source = logging::error_source(err),
            "fork reached below the ring"
        );
    } else {
        tracing::error!(
            error = %err,
            error_source = logging::error_source(err),
            "extraction stopped"
        );
    }
}
