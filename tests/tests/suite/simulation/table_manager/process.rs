//! One process: a manager of its own, and one call after another on tables that it knows by name.
//!
//! Each call is written to the [`Journal`] before it begins and when it ends, which is what the
//! oracle judges it by.

use std::{
    cell::RefCell,
    rc::Rc,
    sync::Arc,
};

use arrow_array::{
    Int64Array,
    RecordBatch,
    UInt64Array,
    cast::AsArray as _,
    types::UInt64Type,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    SchemaRef,
};
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_file_store_testing::faults::FaultStore;
use zoubun_schema::weight;
use zoubun_table_manager::{
    LookupError,
    OpenError,
    TableManager,
    TableName,
    WriterError,
    Zail,
    ZailCreation,
    ZailWriter,
};
use zoubun_table_zail::{
    self as zail,
    AppendError,
    Batch,
    CommitError,
    IdSource,
    Opened,
    Settled,
    Table,
    TableDeclaration,
    WriterSetup,
    entry::{
        Boundary,
        FIRST,
        Source,
        WriterId,
    },
    file::FileOptions,
};

pub const NAMES: [&str; 3] = ["blocks", "logs", "transactions"];

/// How a call ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The row was committed.
    Wrote(u64),
    /// These rows were read.
    Read(Vec<u64>),
    /// No table has the name.
    Unregistered,
    /// The name is registered, and has no table yet.
    NoTable,
    /// Another writer was first.
    Conflict,
    /// Anything else
    Failed(String),
}

/// One call of a process.
#[derive(Debug, Clone)]
pub struct Call {
    pub process: usize,
    pub name: &'static str,
    pub outcome: Option<Outcome>,
}

/// Every call, in the order in which they began.
pub type Journal = Rc<RefCell<Vec<Call>>>;

#[derive(Debug)]
struct SeededIds(ChaCha8Rng);

impl IdSource for SeededIds {
    fn unix_millis(&mut self) -> u64 {
        self.0.random_range(0..1 << 47)
    }

    fn random(&mut self) -> [u8; 10] {
        self.0.random()
    }
}

pub fn ids(rng: &mut ChaCha8Rng) -> Box<dyn IdSource> {
    Box::new(SeededIds(ChaCha8Rng::seed_from_u64(rng.random())))
}

/// Runs until it is dropped. Its first row is `process` times a million, so no two rows are equal.
pub async fn run(store: FaultStore, journal: Journal, process: usize, seed: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let tables = TableManager::new(Arc::new(store), ids(&mut rng));
    let mut row = process as u64 * 1_000_000;
    loop {
        let name = NAMES[rng.random_range(0..NAMES.len())];
        let call = journal.borrow().len();
        journal.borrow_mut().push(Call {
            process,
            name,
            outcome: None,
        });
        row += 1;
        let outcome = match rng.random_range(0..10) {
            0..6 => create(&tables, name, row, &mut rng).await,
            6..8 => write(&tables, name, row, &mut rng).await,
            _ => read(&tables, name).await,
        };
        journal.borrow_mut()[call].outcome = Some(outcome.unwrap_or_else(|failed| failed));
        // The oracle looks at each call before the next one begins.
        give_up_the_turn().await;
    }
}

/// Creates the table and commits a row to it.
pub async fn create(
    tables: &TableManager,
    name: &str,
    row: u64,
    rng: &mut ChaCha8Rng,
) -> Result<Outcome, Outcome> {
    let creation = ZailCreation {
        setup: setup(rng),
        table: declaration(name),
        source: source(),
        start: at(0),
    };
    let created = tables.create::<Zail>(&table_name(name), creation).await;
    append(created.map_err(failed)?, row).await
}

/// Opens the table to write and commits a row to it.
async fn write(
    tables: &TableManager,
    name: &str,
    row: u64,
    rng: &mut ChaCha8Rng,
) -> Result<Outcome, Outcome> {
    let writer = ZailWriter {
        setup: setup(rng),
        table: declaration(name),
        source: source(),
    };
    let opened = tables.writer::<Zail>(&table_name(name), writer).await;
    let opened = opened.map_err(|err| match err {
        WriterError::Lookup(LookupError::Unregistered(_)) => Outcome::Unregistered,
        WriterError::Table(zail::OpenError::NoTable) => Outcome::NoTable,
        err => failed(err),
    })?;
    append(opened, row).await
}

pub async fn read(tables: &TableManager, name: &str) -> Result<Outcome, Outcome> {
    let opened = tables.open::<Zail>(&table_name(name)).await;
    let table = opened.map_err(|err| match err {
        OpenError::Lookup(LookupError::Unregistered(_)) => Outcome::Unregistered,
        OpenError::Table(zail::OpenError::NoTable) => Outcome::NoTable,
        err => failed(err),
    })?;
    Ok(Outcome::Read(rows(&table).await?))
}

async fn rows(table: &Table) -> Result<Vec<u64>, Outcome> {
    let mut rows = Vec::new();
    for file in table.files(FIRST, table.head()).map_err(failed)? {
        for batch in table.read(&file).await.map_err(failed)? {
            rows.extend(batch.column(0).as_primitive::<UInt64Type>().values());
        }
    }
    Ok(rows)
}

async fn append(opened: Opened, row: u64) -> Result<Outcome, Outcome> {
    let head = opened.head();
    let mut appender = opened.resume_at(head).await.map_err(failed)?;
    let start = appender.end().clone();
    let columns: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(UInt64Array::from_iter_values([row])),
        Arc::new(Int64Array::from_iter_values([1])),
    ];
    let rows = RecordBatch::try_new(schema(), columns);
    let batch = Batch {
        end: at(start.position + 1),
        start,
        cut: None,
        rows: vec![rows.expect("the columns should have the types of the schema")],
        settled: Settled::Keep,
    };
    match appender.append(batch).await {
        Ok(_) => Ok(Outcome::Wrote(row)),
        Err(AppendError::Commit(CommitError::Conflict { .. })) => Err(Outcome::Conflict),
        Err(err) => Err(failed(err)),
    }
}

fn table_name(name: &str) -> TableName {
    name.parse().expect("the name should be valid")
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Arc::new(Field::new("row", DataType::UInt64, false)),
        Arc::clone(&weight::FIELD),
    ]))
}

fn declaration(name: &str) -> TableDeclaration {
    TableDeclaration {
        name: name.to_owned(),
        schema: schema(),
        stats_columns: Vec::new(),
    }
}

fn source() -> Source {
    Source {
        name: "chain".to_owned(),
        fingerprint: "simulated".to_owned(),
    }
}

fn setup(rng: &mut ChaCha8Rng) -> WriterSetup {
    WriterSetup {
        id: WriterId::new(rng.random()),
        ids: ids(rng),
        options: FileOptions::default(),
    }
}

fn at(position: u64) -> Boundary {
    Boundary {
        position,
        token: None,
    }
}

/// The message of an error and of everything that caused it.
fn failed(err: impl std::error::Error) -> Outcome {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        text = format!("{text}: {err}");
        source = err.source();
    }
    Outcome::Failed(text)
}

async fn give_up_the_turn() {
    let mut paused = false;
    std::future::poll_fn(|_| {
        // The world polls without being woken.
        if std::mem::replace(&mut paused, true) {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
}
