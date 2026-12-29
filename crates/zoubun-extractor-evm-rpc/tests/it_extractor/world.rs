//! A node, a store, and one extractor at a time between them.

use std::{
    collections::BTreeMap,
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

use zoubun_extractor_evm_rpc::{
    Backfill,
    BackfillError,
    Config,
    FinalitySource,
    PrepareError,
    RunError,
    StartError,
    TableConfig,
    TableError,
    rpc::{
        self,
        Client,
        Transport,
    },
};
use zoubun_extractor_evm_rpc_testing::{
    node::ScriptedNode,
    tables,
    zset::ZSet,
};
use zoubun_schema::{
    block::BlockNum,
    weighted::append_weight,
};
use zoubun_table_manager::{
    TableManager,
    Zail,
    ZailWriter,
};
use zoubun_table_zail::{
    IdSource,
    Seq,
    TableDeclaration,
    WriterSetup,
    entry::{
        ColumnBounds,
        FIRST,
        Source,
        WriterId,
    },
    file::FileOptions,
};

use crate::store::StallingStore;

/// Long enough for every retry and many polls. The clock of the tests is paused, so it costs nothing.
const PATIENCE: Duration = Duration::from_secs(600);

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// IDs that never repeat in this process.
#[derive(Debug)]
struct Ids;

impl IdSource for Ids {
    fn unix_millis(&mut self) -> u64 {
        0
    }

    fn random(&mut self) -> [u8; 10] {
        let mut random = [0; 10];
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        random[2..].copy_from_slice(&id.to_be_bytes());
        random
    }
}

pub fn new_writer() -> WriterSetup {
    let id = u128::from(NEXT_ID.fetch_add(1, Ordering::Relaxed));
    WriterSetup {
        id: WriterId::new(id.to_be_bytes()),
        ids: Box::new(Ids),
        options: FileOptions::default(),
    }
}

/// What a table looks like to someone who opens it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    pub content: ZSet,
    /// The sum of all positive weights, and that of all negative ones.
    pub inserted: i64,
    pub retracted: i64,
    pub head: Seq,
    pub settled: Seq,
    /// The rows that a start may still take back: those after the settled commit.
    pub unsettled: i64,
    /// The lowest unread block.
    pub position: u64,
}

/// How an extractor ended.
#[derive(Debug)]
pub enum Stop {
    AtStart(StartError),
    Later(RunError),
}

impl Stop {
    /// Why the first table stopped.
    pub fn table_error(self) -> TableError {
        match self {
            Self::Later(RunError::Table { source, .. }) => *source,
            err => panic!("a table should have stopped, not {err:?}"),
        }
    }

    /// Why the history was not read.
    pub fn backfill_error(self) -> BackfillError {
        match self {
            Self::Later(RunError::Backfill(err)) => err,
            err => panic!("the history should have stopped, not {err:?}"),
        }
    }

    /// Why no table was written to.
    pub fn prepare_error(self) -> PrepareError {
        match self {
            Self::AtStart(StartError::Table { source, .. }) => *source,
            err => panic!("a table should not have started, not {err:?}"),
        }
    }

    /// The messages of the error and of all that caused it.
    pub fn describe(&self) -> String {
        let err: &dyn std::error::Error = match self {
            Self::AtStart(err) => err,
            Self::Later(err) => err,
        };
        let causes = std::iter::successors(Some(err), |cause| cause.source());
        causes
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(": ")
    }
}

pub struct World {
    pub node: ScriptedNode,
    pub config: Config,
    pub options: rpc::Options,
    pub store: Arc<StallingStore>,
}

impl World {
    /// A chain of a genesis block and one block with each of these numbers of transactions.
    pub fn new(transactions: &[usize]) -> Self {
        let node = ScriptedNode::new(1, 7);
        node.change(|chain| transactions.iter().for_each(|count| chain.mine(*count)));
        Self {
            node,
            config: Config {
                chain_id: 1,
                start_block: BlockNum::new(0),
                backfill: Backfill {
                    partitions: size(2),
                    requests: size(4),
                    request_blocks: size(1),
                    reorder_blocks: 4,
                    commit_blocks: size(2),
                },
                finality: FinalitySource::Reported,
                ring_length: 16.try_into().expect("16 slots should do"),
                poll_interval: Duration::from_secs(1),
                max_restart_delay: Duration::from_secs(8),
                tables: tables::defaults(),
            },
            options: rpc::Options::default(),
            store: Arc::default(),
        }
    }

    /// A manager that knows nothing but the store.
    fn tables(&self) -> TableManager {
        TableManager::new(Arc::clone(&self.store) as _, Box::new(Ids))
    }

    /// Runs a new extractor until it fails.
    pub async fn run(&self) -> Stop {
        self.run_through(self.node.clone()).await
    }

    /// As [`run`](Self::run), with another way to the node.
    pub async fn run_through(&self, transport: impl Transport + 'static) -> Stop {
        let client = Arc::new(Client::new(transport, self.options.clone()));
        let tables = self.tables();
        let started = zoubun_extractor_evm_rpc::new(&self.config, &client, &tables, new_writer);
        match started.await {
            Err(err) => Stop::AtStart(err),
            Ok(running) => {
                let Err(err) = running.await;
                Stop::Later(err)
            }
        }
    }

    /// Runs a new extractor until every table has read up to `position`, and then drops it.
    pub async fn run_to(&self, positions: impl Into<Vec<u64>>) {
        self.run_through_to(self.node.clone(), positions).await;
    }

    /// As [`run_to`](Self::run_to), with another way to the node.
    pub async fn run_through_to(
        &self,
        transport: impl Transport + 'static,
        positions: impl Into<Vec<u64>>,
    ) {
        let positions = positions.into();
        let tables = &self.config.tables;
        assert_eq!(positions.len(), tables.len(), "each table should have one");
        let arrived = async {
            loop {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let mut arrived = true;
                for (table, position) in tables.iter().zip(&positions) {
                    let at = self.position(table).await;
                    arrived &= at == Some(*position);
                }
                if arrived {
                    break;
                }
            }
        };
        tokio::select! {
            err = self.run_through(transport) => panic!("the extractor should go on: {err:?}"),
            () = arrived => {}
            () = tokio::time::sleep(PATIENCE) => panic!(
                "the tables should arrive at {positions:?}, not {:?}",
                self.read_every().await.iter().map(|stored| stored.position).collect::<Vec<_>>(),
            ),
        }
    }

    /// As [`run_to`](Self::run_to), up to the head of the chain.
    pub async fn run_to_head(&self) {
        let next = self.node.chain(|chain| chain.now().head()) + 1;
        self.run_to(vec![next; self.config.tables.len()]).await;
    }

    /// As [`run_to_head`](Self::run_to_head), for a chain whose head will be `number`.
    pub async fn run_to_head_of(&self, number: u64) {
        self.run_to(vec![number + 1; self.config.tables.len()])
            .await;
    }

    /// Lets a new extractor run for some time, without a goal.
    pub async fn run_for(&self, time: Duration) {
        tokio::select! {
            err = self.run() => panic!("the extractor should go on: {err:?}"),
            () = tokio::time::sleep(time) => {}
        }
    }

    async fn position(&self, table: &TableConfig) -> Option<u64> {
        let writer = ZailWriter {
            setup: new_writer(),
            table: declaration(table),
            source: Source {
                name: "evm-rpc".to_owned(),
                fingerprint: format!("eip155:{}", self.config.chain_id),
            },
        };
        // Until the extractor has created it, there is no table to open.
        let opened = self
            .tables()
            .writer::<Zail>(&table.name, writer)
            .await
            .ok()?;
        let (_, end, _) = opened.candidates().last()?;
        Some(end.position)
    }

    /// Whether the store has any table.
    pub async fn has_tables(&self) -> bool {
        let listed = self.tables().list().await;
        !listed.expect("the names should be read").is_empty()
    }

    /// The names of the tables that the store has.
    pub async fn table_names(&self) -> Vec<String> {
        let listed = self.tables().list().await;
        let listed = listed.expect("the names should be read").into_iter();
        listed.map(|table| table.name.to_string()).collect()
    }

    /// Finds the table by its name alone, and reads all of it.
    pub async fn read(&self, name: &str) -> Stored {
        let mut tables = self.config.tables.iter();
        let table = tables.find(|table| table.name.as_ref() == name);
        let table = table.expect("the table should be configured");
        let opened = self.tables().open::<Zail>(&table.name).await;
        let opened = opened.expect("the table should be found by its name");
        let mut stored = Stored {
            content: ZSet::default(),
            inserted: 0,
            retracted: 0,
            unsettled: 0,
            head: opened.head(),
            settled: opened.settled(),
            position: self.position(table).await.expect("the table should open"),
        };
        let files = opened.files(FIRST, opened.head());
        for file in files.expect("the head should be known") {
            for batch in opened.read(&file).await.expect("a file should be read") {
                stored.content.add(&batch);
                for weight in weights(&batch) {
                    if file.commit > opened.settled() {
                        stored.unsettled += weight;
                    }
                    if weight > 0 {
                        stored.inserted += weight;
                    } else {
                        stored.retracted += weight;
                    }
                }
            }
        }
        stored
    }

    /// The bounds that each file of the table is stored with.
    pub async fn bounds(&self, table: &TableConfig) -> Vec<BTreeMap<String, ColumnBounds>> {
        let opened = self.tables().open::<Zail>(&table.name).await;
        let opened = opened.expect("the table should be found by its name");
        let files = opened.files(FIRST, opened.head());
        let files = files.expect("the head should be known").into_iter();
        let bounds = files.map(|file| file.record.stats.expect("a file should have bounds"));
        bounds.collect()
    }

    /// The three default tables.
    pub async fn read_all(&self) -> [Stored; 3] {
        let stored = self.read_every().await;
        stored.try_into().expect("there should be three tables")
    }

    /// As [`read_all`](Self::read_all), for any number of tables.
    pub async fn read_every(&self) -> Vec<Stored> {
        let mut stored = Vec::new();
        for table in &self.config.tables {
            stored.push(self.read(table.name.as_ref()).await);
        }
        stored
    }

    /// Every table sums to what a batch over the chain gives, from the start block on.
    pub async fn assert_equals_chain(&self) {
        let start = self.config.start_block.get();
        for table in &self.config.tables {
            let stored = self.read(table.name.as_ref()).await.content;
            let expected = self.node.chain(|chain| chain.content(table, start));
            assert!(
                !expected.is_empty(),
                "{} should have rows to compare",
                table.name
            );
            assert_eq!(stored, expected, "{} should equal the chain", table.name);
        }
    }
}

/// What a table should be created with.
fn declaration(table: &TableConfig) -> TableDeclaration {
    let empty = arrow_array::RecordBatch::new_empty(Arc::clone(&table.schema));
    let weighted = append_weight(&empty).expect("the schema should have no weight");
    TableDeclaration {
        name: table.name.to_string(),
        schema: weighted.schema(),
        stats_columns: vec!["block_num".to_owned(), "timestamp".to_owned()],
    }
}

/// # Panics
///
/// When it is 0.
pub fn size(size: usize) -> NonZeroUsize {
    NonZeroUsize::new(size).expect("a size should not be 0")
}

fn weights(batch: &arrow_array::RecordBatch) -> Vec<i64> {
    use arrow_array::cast::AsArray as _;
    let weights = batch.column(batch.num_columns() - 1);
    let weights = weights.as_primitive::<arrow_array::types::Int64Type>();
    weights.values().to_vec()
}
