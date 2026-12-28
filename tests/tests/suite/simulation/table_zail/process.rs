//! One process of the extractor: it keeps both tables open and feeds them the same batches.
//!
//! It is the caller that the table asks for: it resumes at the newest commit that the chain has
//! settled, and opens a table again after every error. Each thing it is about to do is written to
//! the [`Journal`] first, which is what the oracle judges the tables by.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    num::NonZeroU64,
    rc::Rc,
    sync::{
        Arc,
        Mutex,
        PoisonError,
        atomic::{
            AtomicU64,
            Ordering,
        },
    },
};

use arrow_array::{
    Int64Array,
    RecordBatch,
    StringArray,
    UInt64Array,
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
use zoubun_file_store::{
    FileId,
    meta::Seq,
};
use zoubun_file_store_testing::faults::FaultStore;
use zoubun_schema::weight;
use zoubun_table_zail::{
    Appender,
    Batch,
    IdSource,
    Settled,
    Storage,
    TableDeclaration,
    WriterSetup,
    create,
    entry::{
        Boundary,
        Source,
        WriterId,
    },
    file::FileOptions,
    open,
};

use super::chain::{
    Chain,
    Changes,
    Row,
};

pub const TABLES: usize = 2;

/// What a writer means by the commit it is about to publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Meaning {
    Adds(Vec<(Row, i64)>),
    /// Takes back these commits.
    Undoes(u64, u64),
}

/// The newest intention of one writer.
#[derive(Debug, Clone)]
pub struct Intent {
    pub process: usize,
    pub table: usize,
    pub seq: Seq,
    pub meaning: Meaning,
    pub start: Boundary,
    /// How many requests the store had got before.
    pub first_request: usize,
}

/// What a writer did or was told, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// It opened the table with this head, and resumes at that entry.
    Resumes { head: Seq, target: Seq },
    /// It can append, from this boundary on.
    Resumed { end: Boundary },
    /// Its commit counts.
    Counts { seq: Seq, end: Boundary },
    /// Anything that ended it.
    Failed(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Noted {
    pub process: usize,
    pub table: usize,
    pub writer: WriterId,
    pub event: Event,
}

/// What the processes leave behind for the oracle.
#[derive(Debug, Default)]
pub struct Journal {
    pub events: Vec<Noted>,
    /// By the writer, whose commit carries its ID.
    pub intents: BTreeMap<String, Intent>,
}

impl Journal {
    /// The last thing that the process did or was told about the table.
    pub fn last_event(&self, process: usize, table: usize) -> Option<&Event> {
        let mut events = self.events.iter().rev();
        let last = events.find(|noted| noted.process == process && noted.table == table);
        last.map(|noted| &noted.event)
    }
}

/// The head that each file's writer knew when it named the file.
pub type KnownHeads = Arc<Mutex<BTreeMap<FileId, Seq>>>;

/// What the processes share with the world.
#[derive(Debug, Clone)]
pub struct Shared {
    pub chain: Rc<RefCell<Chain>>,
    pub journal: Rc<RefCell<Journal>>,
    pub known: KnownHeads,
    pub tables: [Storage; TABLES],
    /// The store below the tables. A process asks it only how many requests it got.
    pub backend: FaultStore,
}

/// File IDs from the seed. Each is noted with the head that its writer knows.
#[derive(Debug)]
struct SeededIds {
    rng: ChaCha8Rng,
    millis: u64,
    head: Arc<AtomicU64>,
    known: KnownHeads,
}

impl IdSource for SeededIds {
    fn unix_millis(&mut self) -> u64 {
        self.millis += self.rng.random_range(0..3);
        self.millis
    }

    fn random(&mut self) -> [u8; 10] {
        let random = self.rng.random();
        let head = Seq::new(self.head.load(Ordering::Relaxed));
        // Nothing panics while it holds the lock.
        let mut known = self.known.lock().unwrap_or_else(PoisonError::into_inner);
        known.insert(FileId::new(self.millis, random), head);
        random
    }
}

pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Arc::new(Field::new("block", DataType::UInt64, false)),
        Arc::new(Field::new("to", DataType::Utf8, false)),
        Arc::new(Field::new("amount", DataType::Int64, false)),
        Arc::clone(&weight::FIELD),
    ]))
}

fn declaration() -> TableDeclaration {
    TableDeclaration {
        name: "transfers".to_owned(),
        schema: schema(),
        stats_columns: vec!["block".to_owned()],
    }
}

fn source() -> Source {
    Source {
        name: "chain".to_owned(),
        fingerprint: "simulated".to_owned(),
    }
}

/// One table that this process can append to.
struct Session {
    appender: Appender,
    writer: WriterId,
    resumed: Boundary,
    head: Arc<AtomicU64>,
    /// The ends of the entries from the last settled one on.
    ends: BTreeMap<Seq, Boundary>,
}

/// Runs until it is dropped.
pub async fn run(shared: Shared, process: usize, seed: u64) {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let mut sessions = [const { None }; TABLES];
    loop {
        // The batch that the first table got, for the second one.
        let mut last: Option<Changes> = None;
        let mut idle = true;
        for (table, slot) in sessions.iter_mut().enumerate() {
            let Some(session) = slot else {
                *slot = resume(&shared, process, table, &mut rng).await;
                give_up_the_turn().await;
                idle = false;
                continue;
            };
            let start = session.appender.end().clone();
            let changes = match last.take() {
                Some(changes) if changes.start == start => Some(changes),
                _ => {
                    let blocks = rng.random_range(1..4);
                    let chain = shared.chain.borrow();
                    chain.changes(&start, &session.resumed, blocks)
                }
            };
            let Some(changes) = changes else {
                continue;
            };
            idle = false;
            if !append(&shared, process, table, session, changes.clone(), &mut rng).await {
                *slot = None;
            }
            // The oracle looks at each result before anything else happens.
            give_up_the_turn().await;
            last = Some(changes);
        }
        if idle {
            give_up_the_turn().await;
        }
    }
}

/// Opens the table and resumes at an entry that the chain has settled, mostly the newest one.
async fn resume(
    shared: &Shared,
    process: usize,
    table: usize,
    rng: &mut ChaCha8Rng,
) -> Option<Session> {
    let writer = WriterId::new(rng.random());
    let note = |event| {
        shared.journal.borrow_mut().events.push(Noted {
            process,
            table,
            writer,
            event,
        });
    };
    let head = Arc::new(AtomicU64::new(0));
    let setup = WriterSetup {
        id: writer,
        ids: Box::new(SeededIds {
            rng: ChaCha8Rng::seed_from_u64(rng.random()),
            millis: rng.random_range(0..1 << 47),
            head: Arc::clone(&head),
            known: Arc::clone(&shared.known),
        }),
        // Each batch of rows gets a file of its own.
        options: FileOptions {
            file_size: NonZeroU64::MIN,
            ..FileOptions::default()
        },
    };
    let storage = shared.tables[table].clone();
    let opened = if rng.random_bool(0.5) {
        let opened = open(storage, setup, &declaration(), &source()).await;
        opened.map_err(|err| describe(&err))
    } else {
        let opened = create(storage, setup, declaration(), source(), Chain::origin()).await;
        opened.map_err(|err| describe(&err))
    };
    let opened = match opened {
        Ok(opened) => opened,
        Err(err) => {
            note(Event::Failed(err));
            return None;
        }
    };

    let candidates = opened.candidates().to_vec();
    let (target, end) = {
        let chain = shared.chain.borrow();
        let settled = candidates
            .iter()
            .filter(|(_, end, _)| chain.is_settled(end));
        let mut settled: Vec<_> = settled.collect();
        // The newest is the one to take. An older one is as right, and undoes more.
        if rng.random_bool(0.2) {
            settled.truncate(rng.random_range(1..=settled.len()));
        }
        let (target, end, _) = settled
            .pop()
            .expect("the settled entry should stay settled");
        (*target, end.clone())
    };
    let known = opened.head();
    head.store(known.get(), Ordering::Relaxed);
    note(Event::Resumes {
        head: known,
        target,
    });
    let mut ends: BTreeMap<_, _> = candidates
        .into_iter()
        .map(|(seq, end, _)| (seq, end))
        .collect();
    if target < known {
        let undo = Seq::new(known.get() + 1);
        let intent = Intent {
            process,
            table,
            seq: undo,
            meaning: Meaning::Undoes(target.get() + 1, known.get()),
            start: ends[&known].clone(),
            first_request: shared.backend.requests().len(),
        };
        let mut journal = shared.journal.borrow_mut();
        journal.intents.insert(writer.to_string(), intent);
        ends.insert(undo, end.clone());
    }
    match opened.resume_at(target).await {
        Ok(appender) => {
            let newest = ends.last_key_value().expect("the head should be known");
            head.store(newest.0.get(), Ordering::Relaxed);
            note(Event::Resumed { end: end.clone() });
            Some(Session {
                appender,
                writer,
                resumed: end,
                head,
                ends,
            })
        }
        Err(err) => {
            note(Event::Failed(describe(&err)));
            None
        }
    }
}

/// Hands one batch to a table. False if the table must be opened again.
async fn append(
    shared: &Shared,
    process: usize,
    table: usize,
    session: &mut Session,
    changes: Changes,
    rng: &mut ChaCha8Rng,
) -> bool {
    let head = session.ends.last_key_value().map(|(seq, _)| *seq);
    let head = head.expect("the head should be known");
    let next = Seq::new(head.get() + 1);
    let settled = {
        let chain = shared.chain.borrow();
        let mut ends = session.ends.iter().rev();
        let through = ends.find(|(_, end)| chain.is_settled(end));
        match through {
            _ if rng.random_bool(0.4) => Settled::Keep,
            _ if chain.is_settled(&changes.end) => Settled::ThisCommit,
            Some((seq, _)) => Settled::Through(*seq),
            None => Settled::Keep,
        }
    };
    let batch = Batch {
        start: changes.start.clone(),
        end: changes.end.clone(),
        cut: None,
        rows: batches(&changes.rows, rng),
        settled,
    };
    shared.journal.borrow_mut().intents.insert(
        session.writer.to_string(),
        Intent {
            process,
            table,
            seq: next,
            meaning: Meaning::Adds(changes.rows),
            start: changes.start,
            first_request: shared.backend.requests().len(),
        },
    );
    let result = session.appender.append(batch).await;
    let event = match &result {
        Ok(committed) => {
            session.head.store(committed.seq.get(), Ordering::Relaxed);
            session.ends.insert(committed.seq, changes.end.clone());
            match settled {
                Settled::Keep => {}
                Settled::Through(seq) => session.ends = session.ends.split_off(&seq),
                Settled::ThisCommit => session.ends = session.ends.split_off(&committed.seq),
            }
            Event::Counts {
                seq: committed.seq,
                end: changes.end,
            }
        }
        Err(err) => Event::Failed(describe(err)),
    };
    shared.journal.borrow_mut().events.push(Noted {
        process,
        table,
        writer: session.writer,
        event,
    });
    result.is_ok()
}

/// The rows as one batch or two.
fn batches(rows: &[(Row, i64)], rng: &mut ChaCha8Rng) -> Vec<RecordBatch> {
    let cut = rng.random_range(0..=rows.len());
    let parts = [&rows[..cut], &rows[cut..]];
    let parts = parts.into_iter().filter(|rows| !rows.is_empty());
    parts.map(batch).collect()
}

fn batch(rows: &[(Row, i64)]) -> RecordBatch {
    let blocks = UInt64Array::from_iter_values(rows.iter().map(|((block, ..), _)| *block));
    let receivers = StringArray::from_iter_values(rows.iter().map(|((_, to, _), _)| to));
    let amounts = Int64Array::from_iter_values(rows.iter().map(|((.., amount), _)| *amount));
    let weights = Int64Array::from_iter_values(rows.iter().map(|(_, weight)| *weight));
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(blocks),
            Arc::new(receivers),
            Arc::new(amounts),
            Arc::new(weights),
        ],
    )
    .expect("the columns should have the types of the schema")
}

/// The message of an error and of everything that caused it.
pub fn describe(err: &dyn std::error::Error) -> String {
    let mut text = err.to_string();
    let mut source = err.source();
    while let Some(err) = source {
        text = format!("{text}: {err}");
        source = err.source();
    }
    text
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
