//! A node, a directory with the tables, and what is asserted of the two.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    num::NonZeroUsize,
    path::PathBuf,
    time::Duration,
};

use futures::{
    TryStreamExt as _,
    future::join_all,
};
use object_store::{
    ObjectStore as _,
    ObjectStoreExt as _,
};
use tests::{
    ctx::{
        TestCtx,
        TestCtxBuilder,
    },
    fixtures::anvil::{
        Anvil,
        CHAIN_ID,
        Tx,
    },
    journal::Journal,
};
use zoubun_extractor_evm_rpc::{
    Backfill,
    Config,
    FinalitySource,
    RowKind,
};
use zoubun_extractor_evm_rpc_testing::tables::defaults;
use zoubun_file_store::GroupId;
use zoubun_schema::block::BlockNum;
use zoubun_table_manager::TableName;

use super::{
    expected::{
        ExpectedBlock,
        blocks_from,
    },
    extractor::{
        Extractor,
        Stop,
    },
    log::{
        self,
        Changes,
        TableLog,
        sum,
        tail_of,
    },
    store::files,
};

pub const TABLES: [RowKind; 3] = [RowKind::Block, RowKind::Transaction, RowKind::Log];

/// Far more than a step takes, so that only a run that hangs meets it.
const DEADLINE: Duration = Duration::from_secs(30);

/// How often a new extractor looks at the chain until every table has gone back to where it resumes:
/// once to find that place, and once when it is there.
const LOOKS_TO_RESUME: usize = 2;

/// What is there of each table, in the order of [`TABLES`].
pub type Logs = [TableLog; 3];

pub struct World {
    pub anvil: Anvil,
    pub config: Config,
    journal: Journal,
    // Dropped last: the node and the tables have their files there.
    ctx: TestCtx,
}

impl World {
    /// A chain of the genesis block and one that creates the emitter. A block is final when
    /// `2 * slots` blocks are above it.
    pub async fn new(test_name: &str, slots: u64, ring_length: usize) -> Self {
        let ctx = TestCtxBuilder::new(test_name).build();
        let ctx = ctx.expect("there should be a directory for the test");
        std::fs::create_dir(ctx.path().join("tables")).expect("the directory should be empty");
        let journal = Journal::default();
        let anvil = Anvil::start(ctx.path(), slots, journal.clone()).await;
        let anvil = anvil.expect("Anvil should start");
        let world = Self {
            anvil,
            config: config(ring_length),
            journal,
            ctx,
        };
        world.mine(&[&[Tx::CreateEmitter]]).await;
        world
    }

    fn root(&self) -> PathBuf {
        self.ctx.test_dir().file_path("tables")
    }

    fn name(&self, table: RowKind) -> &TableName {
        let mut tables = self.config.tables.iter();
        let table = tables.find(|config| config.kind == table);
        &table.expect("each kind should have a table").name
    }

    /// Mines one block with each of these lists of transactions.
    pub async fn mine(&self, blocks: &[&[Tx]]) {
        for transactions in blocks {
            self.anvil.mine(transactions).await;
        }
    }

    /// Starts an extractor that knows nothing but the node, the directory and the names.
    pub fn start(&self) -> Extractor {
        self.journal.note("an extractor starts");
        Extractor::start(&self.config, self.anvil.url(), &self.root())
    }

    /// Lets the extractor go on until every table is at the newest block, and then holds it between
    /// two looks at the chain. Returns what the tables hold.
    pub async fn follow(&self, extractor: &Extractor) -> Logs {
        let head = self.anvil.tagged("latest").await;
        extractor.wire.release();
        // The tables of an extractor that is gone can be at the head already.
        self.until("the extractor has resumed", extractor, async || {
            extractor.wire.looks() >= LOOKS_TO_RESUME
        })
        .await;
        self.until(
            &format!("the tables are at {head}"),
            extractor,
            async || {
                let progress = join_all(TABLES.map(|table| self.progress(table))).await;
                let mut tables = progress.iter();
                tables.all(|table| table.as_ref().is_some_and(|table| table.is_at(&head)))
            },
        )
        .await;
        extractor.wire.hold();
        self.until("the extractor looks again", extractor, async || {
            extractor.wire.is_waiting()
        })
        .await;
        self.logs().await
    }

    /// Waits until `condition` holds.
    ///
    /// # Panics
    ///
    /// When it does not in time, or when the extractor ends.
    pub async fn until(
        &self,
        what: &str,
        extractor: &Extractor,
        condition: impl AsyncFn() -> bool,
    ) {
        self.journal.note(format_args!("until {what}"));
        let reached = async {
            while !condition().await {
                assert!(!extractor.has_ended(), "it ended, and not until {what}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let reached = tokio::time::timeout(DEADLINE, reached).await;
        // What the tables are at is in the journal.
        assert!(reached.is_ok(), "it took too long until {what}");
    }

    /// Waits until the extractor ends by itself.
    pub async fn end_of(&self, extractor: Extractor) -> Stop {
        extractor.wire.release();
        let stop = tokio::time::timeout(DEADLINE, extractor.ended()).await;
        let stop = stop.expect("the extractor should end in time");
        self.journal
            .note(format_args!("the extractor ended: {stop:?}"));
        stop
    }

    async fn progress(&self, table: RowKind) -> Option<log::Progress> {
        let progress = log::progress(&self.root(), self.name(table)).await;
        if let Some(log::Progress { head, settled, end }) = &progress {
            let position = end.position;
            self.journal.note(format_args!(
                "{table:?}: commit {head}, settled {settled}, next block {position}"
            ));
        }
        progress
    }

    /// Reads all tables, by their names alone.
    pub async fn logs(&self) -> Logs {
        let root = self.root();
        let [blocks, transactions, logs] = TABLES.map(|table| log::read(&root, self.name(table)));
        [blocks.await, transactions.await, logs.await]
    }

    /// Waits until the table of traces is at the newest block as well, and reads it. No other method
    /// waits for this table, because it is not among [`TABLES`].
    pub async fn traces(&self, extractor: &Extractor) -> TableLog {
        let head = self.anvil.tagged("latest").await;
        self.until(
            &format!("the traces are at {head}"),
            extractor,
            async || {
                let progress = self.progress(RowKind::Trace).await;
                progress.is_some_and(|table| table.is_at(&head))
            },
        )
        .await;
        log::read(&self.root(), self.name(RowKind::Trace)).await
    }

    /// Every table that the registry holds.
    pub async fn registered(&self) -> Vec<(TableName, GroupId)> {
        log::registered(&self.root()).await
    }

    /// Where these tables are stored.
    pub async fn groups(&self, tables: &[RowKind]) -> BTreeSet<GroupId> {
        let registered = self.registered().await.into_iter();
        let names: Vec<_> = tables.iter().map(|table| self.name(*table)).collect();
        let wanted = registered.filter(|(name, _)| names.contains(&name));
        wanted.map(|(_, group)| group).collect()
    }

    /// Every file of the tables and of the registry, with its content.
    pub async fn stored(&self) -> BTreeMap<String, Vec<u8>> {
        let files = files(&self.root());
        let listed = files.list(None).try_collect::<Vec<_>>().await;
        let mut stored = BTreeMap::new();
        for file in listed.expect("the directory should be listed") {
            let content = files.get(&file.location).await;
            let content = content.expect("a listed file should exist").bytes().await;
            let content = content.expect("a file should be read").to_vec();
            stored.insert(file.location.to_string(), content);
        }
        stored
    }

    /// The blocks from number `from` to the newest one, as the node has them now.
    pub async fn chain_from(&self, from: u64) -> Vec<ExpectedBlock> {
        blocks_from(&self.anvil, from).await
    }

    /// The weights of every table sum to the rows of the chain, each once.
    pub async fn assert_equal_chain(&self, logs: &Logs) {
        let chain = self.chain_from(0).await;
        for (table, log) in TABLES.into_iter().zip(logs) {
            let expected = sum(changes(table, &[], &chain));
            assert!(
                !expected.is_empty(),
                "{table:?} should have rows to compare"
            );
            assert_eq!(log.sum(), expected, "{table:?} should sum to the chain");
        }
    }

    /// Each table had one restart since `before`: its first new commit takes back a part of the old
    /// ones with their very values, and nothing else takes back a commit. That part begins after a
    /// block that is final and on the chain.
    pub async fn assert_undone_once(&self, before: &Logs, after: &Logs) {
        let finalized = self.anvil.tagged("finalized").await;
        for ((table, before), after) in TABLES.into_iter().zip(before).zip(after) {
            assert_eq!(before.undos().count(), 0, "{table:?} should be new to this");
            let undos: Vec<_> = after.undos().collect();
            let [undo] = undos[..] else {
                panic!("{table:?} should have one undo commit, not {}", undos.len());
            };
            assert_eq!(
                undo.seq,
                before.head() + 1,
                "{table:?}: the undo comes first"
            );
            let undone = undo.entry.undoes.expect("it should be an undo commit");
            assert_eq!(
                undone.to.get(),
                before.head(),
                "{table:?}: nothing is left out"
            );
            assert!(
                undone.from.get() > before.settled(),
                "{table:?}: what is settled should stay"
            );

            let undone = before.after(undone.from.get() - 1);
            let negated = undone.iter().flat_map(|commit| &commit.changes);
            let mut negated: Changes = negated
                .map(|(row, weight)| (row.clone(), -weight))
                .collect();
            let mut changes = undo.changes.clone();
            negated.sort();
            changes.sort();
            assert_eq!(changes, negated, "{table:?}: each change is negated once");

            // A table whose tail had read nothing goes on at the first block of it, which is final.
            if let Some(last) = tail_of(&undo.entry.end) {
                assert!(
                    last.number <= finalized.number,
                    "{table:?}: {last} is final"
                );
                let known = self.anvil.at(last.number).await;
                assert_eq!(last, known, "{table:?}: the end is on the chain");
            }
        }
    }
}

impl Drop for World {
    /// Says what happened, if the test failed.
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("{}:\n{}", self.ctx.test_name(), self.journal);
        }
    }
}

/// The rows of `old` taken back, the newest block first, and then those of `new`.
pub fn changes(table: RowKind, old: &[ExpectedBlock], new: &[ExpectedBlock]) -> Changes {
    let rows = |block: &ExpectedBlock, weight| {
        let rows = block.rows(table).iter();
        rows.map(|row| (row.clone(), weight)).collect::<Vec<_>>()
    };
    let old = old.iter().rev().flat_map(|block| rows(block, -1));
    let new = new.iter().flat_map(|block| rows(block, 1));
    old.chain(new).collect()
}

/// Whether every table holds every row of `blocks`.
///
/// # Panics
///
/// When a table has none of these rows to begin with, so that finding them says nothing.
pub fn assert_stored(logs: &Logs, blocks: &[ExpectedBlock]) {
    for (table, log) in TABLES.into_iter().zip(logs) {
        let sum = log.sum();
        let mut rows = blocks.iter().flat_map(|block| block.rows(table)).peekable();
        assert!(rows.peek().is_some(), "{table:?} should have rows of these");
        assert!(
            rows.all(|row| sum.get(row) == Some(&1)),
            "{table:?} should hold the blocks before they are replaced"
        );
    }
}

fn config(ring_length: usize) -> Config {
    let two = NonZeroUsize::MIN.saturating_add(1);
    Config {
        chain_id: CHAIN_ID,
        start_block: BlockNum::new(0),
        backfill: Backfill {
            partitions: two,
            requests: two,
            request_blocks: NonZeroUsize::MIN,
            reorder_blocks: 4,
            commit_blocks: two,
        },
        finality: FinalitySource::Reported,
        ring_length: ring_length.try_into().expect("the ring should have slots"),
        poll_interval: Duration::from_millis(20),
        max_restart_delay: Duration::from_millis(100),
        tables: defaults(),
    }
}
