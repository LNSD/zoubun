//! The processes, the readers, their store and the reference, advanced one step at a time.

use std::{
    cell::RefCell,
    collections::{
        BTreeMap,
        BTreeSet,
    },
    ops::RangeInclusive,
    pin::Pin,
    rc::Rc,
    sync::{
        Arc,
        PoisonError,
    },
    task::{
        Context,
        Poll,
        Waker,
    },
};

use arrow_array::{
    RecordBatch,
    cast::AsArray as _,
    types::{
        Int64Type,
        UInt64Type,
    },
};
use futures::executor::block_on;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_file_store::{
    FileId,
    GroupId,
    Vfs,
    meta::Seq,
};
use zoubun_file_store_testing::{
    calls::Object,
    faults::{
        Effect,
        Fate,
        FaultStore,
        Operation,
        Request,
    },
    snapshot::{
        Named,
        read_key,
    },
};
use zoubun_table_zail::{
    Storage,
    Table,
    entry::{
        Commit,
        Entry,
        FIRST,
        Tip,
    },
    invariants,
};

use super::{
    chain::{
        Chain,
        Row,
        ZSet,
        sum,
    },
    process::{
        self,
        Event,
        Intent,
        Journal,
        KnownHeads,
        Meaning,
        Shared,
        TABLES,
        describe,
    },
};

/// Processes that can run at the same time.
const PROCESSES: usize = 2;

/// One request, who sent it, and what became of it.
#[derive(Debug, Clone)]
pub struct Sent {
    pub at: usize,
    pub by: Actor,
    /// The object it is for. `None` for a listing.
    pub object: Option<Object>,
    pub request: Request,
    /// When it was applied, and what it did.
    pub applied: Option<(usize, Effect)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Actor {
    /// A process, by its number. A restart gives a new number.
    Process(usize),
    Reader,
}

/// A process that was stopped, and where.
#[derive(Debug, Clone)]
pub struct Crash {
    /// It had stored files for a commit that it had not begun to publish: these.
    pub between_files_and_commit: Vec<Meaning>,
    /// One table had a batch that the other one was still to get.
    pub between_tables: bool,
}

/// A commit in the log of a table.
#[derive(Debug, Clone)]
pub struct Logged {
    /// When it appeared
    pub at: usize,
    pub commit: Commit,
    pub meaning: Meaning,
    /// What it adds to the table
    change: ZSet,
}

/// One table as the oracle knows it.
#[derive(Debug, Default)]
pub struct Content {
    pub log: Vec<Logged>,
    /// The sum after each entry, from the reference.
    sums: Vec<ZSet>,
    /// The rows that were read back from the commits so far.
    stored: Vec<(Row, i64)>,
}

/// A read that succeeded, and how long it took.
#[derive(Debug, Clone, Copy)]
pub struct Read {
    pub table: usize,
    pub began: usize,
    pub ended: usize,
}

/// One run.
pub struct World {
    now: usize,
    rng: ChaCha8Rng,
    backend: FaultStore,
    groups: [GroupId; TABLES],
    shared: Shared,
    processes: [Option<Process>; PROCESSES],
    started: usize,
    reader: Option<Reader>,
    tables: [Content; TABLES],
    sent: Vec<Sent>,
    effects: usize,
    crashes: Vec<Crash>,
    reads: Vec<Read>,
    /// Every resume, in order.
    pub resumes: Vec<Resume>,
    events: Vec<String>,
    /// How many events of the journal were looked at.
    noted: usize,
    /// The number of the block that is to have a large row, in the runs that have one.
    large: Option<u64>,
}

/// A process went on from an entry.
#[derive(Debug, Clone, Copy)]
pub struct Resume {
    pub process: usize,
    pub head: Seq,
    pub target: Seq,
    /// A block that the table held was replaced while no process ran.
    pub after_unseen_fork: bool,
}

struct Process {
    number: usize,
    future: Pin<Box<dyn Future<Output = ()>>>,
}

type Reading = Result<(Seq, Vec<(Row, i64)>), String>;

struct Reader {
    table: usize,
    began: usize,
    /// The table was there when it began.
    exists: bool,
    fates: Vec<Fate>,
    future: Pin<Box<dyn Future<Output = Reading>>>,
}

impl World {
    /// No process on an empty store. `seed` decides everything that follows.
    pub fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let backend = FaultStore::seeded(rng.random());
        let groups =
            [(); TABLES].map(|()| GroupId::new(rng.random_range(0..1 << 48), rng.random()));
        let shared = Shared {
            chain: Rc::default(),
            journal: Rc::<RefCell<Journal>>::default(),
            known: KnownHeads::default(),
            tables: storages(&backend, groups),
            backend: backend.clone(),
        };
        let large = rng.random_bool(0.06).then(|| rng.random_range(0..8));
        Self {
            now: 0,
            rng,
            backend,
            groups,
            shared,
            processes: [const { None }; PROCESSES],
            started: 0,
            reader: None,
            tables: [(); TABLES].map(|()| Content::default()),
            sent: Vec::new(),
            effects: 0,
            crashes: Vec::new(),
            reads: Vec::new(),
            resumes: Vec::new(),
            events: Vec::new(),
            noted: 0,
            large,
        }
    }

    /// Lets one thing happen: mostly, a process or a reader goes on by one turn.
    pub fn step(&mut self) {
        self.now += 1;
        let slot = self.rng.random_range(0..PROCESSES);
        match self.rng.random_range(0..1000) {
            0..30 => self.land(),
            30..35 => self.crash(slot),
            35 => (0..PROCESSES).for_each(|slot| self.crash(slot)),
            36..60 if self.processes[slot].is_none() => self.start(slot),
            60..90 => self.mine(),
            90..100 => {
                let unseen = self.processes.iter().all(Option::is_none);
                let depth = {
                    let mut chain = self.shared.chain.borrow_mut();
                    chain.fork(&mut self.rng, unseen)
                };
                self.log(format_args!(
                    "{depth} blocks are replaced, unseen: {unseen}"
                ));
            }
            100..112 => {
                let mut chain = self.shared.chain.borrow_mut();
                chain.finalize(&mut self.rng);
            }
            112..300 => self.advance_reader(),
            _ => self.advance(slot),
        }
    }

    /// Stops everything, applies what is in flight, and lets one more process bring both tables to
    /// the end of the chain on a store that does not fail. Then compares each with the chain.
    pub fn settle(&mut self) {
        (0..PROCESSES).for_each(|slot| self.crash(slot));
        while self.reader.is_some() {
            self.now += 1;
            self.advance_reader();
        }
        while !self.backend.in_flight().is_empty() {
            self.now += 1;
            self.land();
        }
        self.backend.calm();
        let tip = self.shared.chain.borrow().tip();
        self.start(0);
        let behind = |world: &Self| {
            let mut tables = world.tables.iter();
            tables.any(|table| table.log.last().map(|logged| &logged.commit.end) != Some(&tip))
        };
        let limit = self.now + 1000;
        while tip != Chain::origin() && behind(self) {
            self.now += 1;
            assert!(
                self.now < limit,
                "a process alone should reach the end of the chain"
            );
            self.advance(0);
        }
        for table in 0..TABLES {
            if self.tables[table].log.is_empty() {
                continue;
            }
            let storage = storages(&self.backend, self.groups)[table].clone();
            let (head, rows) = block_on(read(storage, false)).expect("the table should be read");
            let content = self.shared.chain.borrow().content(&tip);
            assert_eq!(head.get() - 1, self.tables[table].log.len() as u64);
            assert!(
                invariants::sums_agree(rows, &content),
                "Z-7: table {table} should hold what the chain does"
            );
        }
    }

    /// Every request, in the order sent.
    pub fn sent(&self) -> &[Sent] {
        &self.sent
    }

    /// Both tables.
    pub fn tables(&self) -> &[Content; TABLES] {
        &self.tables
    }

    /// Every process that was stopped.
    pub fn crashes(&self) -> &[Crash] {
        &self.crashes
    }

    /// Every read that succeeded.
    pub fn reads(&self) -> &[Read] {
        &self.reads
    }

    /// Everything that happened, one line each.
    pub fn events(&self) -> &[String] {
        &self.events
    }

    /// The events of all writers.
    pub fn journal(&self) -> std::cell::Ref<'_, Journal> {
        self.shared.journal.borrow()
    }

    fn log(&mut self, event: impl std::fmt::Display) {
        self.events.push(format!("{} {event}", self.now));
    }

    fn mine(&mut self) {
        let mut chain = self.shared.chain.borrow_mut();
        let large = self.large == Some(chain.tip().position);
        if large {
            self.large = None;
        }
        chain.mine(&mut self.rng, large);
    }

    fn land(&mut self) {
        let in_flight = self.backend.in_flight();
        if in_flight.is_empty() {
            return;
        }
        let write = &in_flight[self.rng.random_range(0..in_flight.len())];
        self.backend.land(write.request);
        self.log(format_args!("lands {}", write.request));
        self.follow_the_store(None);
    }

    fn start(&mut self, slot: usize) {
        let number = self.started;
        self.started += 1;
        let future = process::run(self.shared.clone(), number, self.rng.random());
        self.processes[slot] = Some(Process {
            number,
            future: Box::pin(future),
        });
        self.log(format_args!("process {number} starts"));
    }

    /// Drops a process in the middle of what it does. What it sent stays in flight.
    fn crash(&mut self, slot: usize) {
        let Some(Process { number, .. }) = self.processes[slot].take() else {
            return;
        };
        let crash = Crash {
            between_files_and_commit: self.commits_with_files_only(number),
            between_tables: self.is_between_tables(number),
        };
        let commits = crash.between_files_and_commit.len();
        self.log(format_args!(
            "process {number} crashes in {commits} commits"
        ));
        self.crashes.push(crash);
        // The writes it was in the middle of are in flight from now on.
        self.follow_the_store(None);
    }

    /// The commits that the process was busy with, and had stored files for but not begun to publish.
    fn commits_with_files_only(&self, process: usize) -> Vec<Meaning> {
        let journal = self.shared.journal.borrow();
        let intents = journal.intents.values();
        let running = intents.filter(|intent| {
            // The last event of a commit that is under way is the one before it.
            intent.process == process
                && journal
                    .last_event(process, intent.table)
                    .is_some_and(|event| match event {
                        Event::Resumes { .. } => matches!(intent.meaning, Meaning::Undoes(..)),
                        Event::Resumed { end } | Event::Counts { end, .. } => {
                            *end == intent.start && matches!(intent.meaning, Meaning::Adds(_))
                        }
                        Event::Failed(_) => false,
                    })
        });
        let stopped = running.filter(|intent| self.has_files_only(intent));
        stopped.map(|intent| intent.meaning.clone()).collect()
    }

    /// Whether the first table has a batch of the process that the second was still to get: the
    /// second ends where the last commit of the first one starts.
    fn is_between_tables(&self, process: usize) -> bool {
        let journal = self.shared.journal.borrow();
        let Some(Event::Counts { end: first, .. }) = journal.last_event(process, 0) else {
            return false;
        };
        let Some(Event::Resumed { end: second } | Event::Counts { end: second, .. }) =
            journal.last_event(process, 1)
        else {
            return false;
        };
        let mut commits = self.tables[0].log.iter().rev();
        let last = commits.find(|logged| logged.commit.end == *first);
        last.is_some_and(|logged| logged.commit.start == *second)
    }

    /// Whether a file for `intent` was stored and its commit not sent.
    fn has_files_only(&self, intent: &Intent) -> bool {
        let group = self.groups[intent.table];
        let requests = self.sent[intent.first_request..].iter();
        let own = requests.filter(|sent| sent.by == Actor::Process(intent.process));
        let (mut files, mut commit) = (false, false);
        for sent in own {
            match sent.object {
                Some(Object::File(owner, _)) if owner == group => {
                    files |= sent.applied.is_some() && sent.request.fate == Fate::Answer;
                }
                Some(Object::Entry(owner, seq)) if owner == group => commit |= seq == intent.seq,
                _ => {}
            }
        }
        files && !commit
    }

    /// Polls a process once.
    fn advance(&mut self, slot: usize) {
        let Some(process) = &mut self.processes[slot] else {
            return;
        };
        let number = process.number;
        let mut context = Context::from_waker(Waker::noop());
        let polled = process.future.as_mut().poll(&mut context);
        assert!(
            polled.is_pending(),
            "a process should run until it is dropped"
        );
        self.follow_the_store(Some(Actor::Process(number)));
        self.follow_the_journal();
    }

    /// Starts a reader, or polls the one that reads.
    fn advance_reader(&mut self) {
        if self.reader.is_none() {
            let table = self.rng.random_range(0..TABLES);
            let storage = self.shared.tables[table].clone();
            self.reader = Some(Reader {
                table,
                began: self.now,
                exists: !self.tables[table].sums.is_empty(),
                fates: Vec::new(),
                future: Box::pin(read(storage, self.rng.random_bool(0.3))),
            });
        }
        let reader = self.reader.as_mut().expect("there should be a reader");
        let mut context = Context::from_waker(Waker::noop());
        let polled = reader.future.as_mut().poll(&mut context);
        self.follow_the_store(Some(Actor::Reader));
        if let Poll::Ready(reading) = polled {
            let reader = self.reader.take().expect("there should be a reader");
            self.judge_reading(&reader, reading);
        }
    }

    /// A reader gets a whole version. It fails only if one of its requests did.
    fn judge_reading(&mut self, reader: &Reader, reading: Reading) {
        let Reader { table, began, .. } = *reader;
        match reading {
            Ok((head, rows)) => {
                let version = self.tables[table].sum(head);
                assert!(
                    invariants::sums_agree(rows, version),
                    "a reader should see version {head} of table {table} whole"
                );
                self.log(format_args!(
                    "a reader sees version {head} of table {table}"
                ));
                self.reads.push(Read {
                    table,
                    began,
                    ended: self.now,
                });
            }
            Err(err) => {
                assert!(
                    !reader.exists || reader.fates.iter().any(|fate| *fate != Fate::Answer),
                    "a reader of table {table} should not fail on a store that answers: {err}"
                );
                self.log(format_args!("a reader of table {table} fails: {err}"));
            }
        }
    }

    /// Takes note of the requests that `by` just sent, and of every write that was applied.
    fn follow_the_store(&mut self, by: Option<Actor>) {
        for request in self.backend.requests_from(self.sent.len()) {
            let by = by.expect("only a process or a reader should send requests");
            if let (Actor::Reader, Some(reader)) = (by, &mut self.reader) {
                reader.fates.push(request.fate);
            }
            self.events
                .push(format!("{} {by:?} sends {request:?}", self.now));
            let listing = request.operation == Operation::List;
            let object = (!listing).then(|| match read_key(&request.key) {
                Named::Object(object) => object,
                Named::Foreign(name) => panic!("{name:?} should not be there"),
            });
            self.sent.push(Sent {
                at: self.now,
                by,
                object,
                request,
                applied: None,
            });
        }
        let effects = self.backend.effects().split_off(self.effects);
        self.effects += effects.len();
        for (request, effect) in effects {
            self.log(format_args!("{request} is applied: {effect:?}"));
            self.sent[request].applied = Some((self.now, effect));
            if let (Some(Object::Entry(group, seq)), Effect::Stored) =
                (self.sent[request].object, effect)
            {
                let table = self.groups.iter().position(|it| *it == group);
                let table = table.expect("an entry should be in one of the tables");
                self.judge_entry(table, seq);
            }
        }
    }

    /// Judges the log of a table and the rows of its new entry.
    fn judge_entry(&mut self, table: usize, seq: Seq) {
        let view = self.backend.without_faults();
        let entries = entries(&view, self.groups[table]);
        let commits = || {
            entries.values().filter_map(|entry| match entry {
                Entry::Append(commit) => Some(commit),
                Entry::Create(_) => None,
            })
        };
        let log: Vec<_> = entries.values().cloned().collect();
        assert!(invariants::is_chain(&log), "Z-1 at {seq}");
        let files = stored_files(&view, self.groups[table]);
        assert!(
            invariants::named_files_exist(commits(), &files),
            "Z-2 at {seq}"
        );
        assert!(invariants::no_file_named_twice(commits()), "Z-3 at {seq}");
        let seqs: BTreeSet<_> = entries.keys().copied().collect();
        assert!(invariants::is_dense(&seqs), "Z-4 at {seq}");
        let Some(Entry::Create(creation)) = entries.get(&FIRST) else {
            panic!("entry 1 should be the creation");
        };
        let mut tip = Tip::of_creation(creation);
        let known = self.shared.known.lock();
        // Nothing panics while it holds the lock.
        let known = known.unwrap_or_else(PoisonError::into_inner).clone();
        for commit in commits() {
            assert!(invariants::settled_advances(&tip, commit), "Z-5 at {seq}");
            assert!(
                invariants::undo_spares_settled(&tip, commit),
                "Z-6 at {seq}"
            );
            tip = tip.after(commit);
            let heads = commit.files.iter().map(|record| known[&record.file]);
            assert!(
                invariants::follows_known_heads(tip.seq, heads),
                "Z-8 at {seq}"
            );
        }

        let content = &mut self.tables[table];
        let Some(Entry::Append(commit)) = entries.get(&seq) else {
            content.sums.push(ZSet::new());
            return;
        };
        let journal = self.shared.journal.borrow();
        let intent = &journal.intents[&commit.writer.to_string()];
        assert_eq!(
            intent.seq, seq,
            "a writer should publish what it last meant"
        );
        content.add(self.now, commit.clone(), intent.meaning.clone());
        let storage = storages(&view, self.groups)[table].clone();
        content.stored.extend(block_on(async {
            let opened = Table::open(storage).await.expect("the table should open");
            let before = Seq::new(seq.get() - 1);
            let rows = rows(&opened, before, seq).await;
            rows.expect("a commit should be readable when it appears")
        }));
        assert!(
            invariants::sums_agree(content.stored.iter().cloned(), content.sum(seq)),
            "Z-7: commit {seq} of table {table} should be what its writer was handed"
        );
        let history = self.shared.chain.borrow().content(&commit.end);
        assert!(
            *content.sum(seq) == history,
            "commit {seq} of table {table} should hold the stream up to its end"
        );
    }

    /// Judges what writers were told. The step in which a writer learns that its commit counts is
    /// the one in which its listing ended, so no later entry may be there yet.
    fn follow_the_journal(&mut self) {
        let news = self.shared.journal.borrow().events[self.noted..].to_vec();
        self.noted += news.len();
        for noted in news {
            self.log(format_args!("{noted:?}"));
            let content = &self.tables[noted.table];
            match noted.event {
                Event::Counts { seq, .. } => {
                    let seqs: Vec<_> = (1..=content.sums.len() as u64).map(Seq::new).collect();
                    assert!(invariants::is_highest(seq, &seqs), "Z-9 at {seq}");
                    let logged = content.commits(seq.get()..=seq.get());
                    assert_eq!(
                        logged[0].commit.writer, noted.writer,
                        "a commit that counts should be in the log"
                    );
                }
                Event::Resumes { head, target } => {
                    let chain = self.shared.chain.borrow();
                    let undone = content.commits(target.get() + 1..=head.get());
                    let mut ends = undone.iter().map(|logged| &logged.commit.end);
                    self.resumes.push(Resume {
                        process: noted.process,
                        head,
                        target,
                        after_unseen_fork: ends.any(|end| chain.was_replaced_unseen(end)),
                    });
                }
                Event::Resumed { .. } | Event::Failed(_) => {}
            }
        }
    }
}

impl Content {
    /// The commits with these numbers. The first one is 2, because entry 1 is the creation, which
    /// `sums` has and `log` has not.
    pub fn commits(&self, numbers: RangeInclusive<u64>) -> &[Logged] {
        let places = *numbers.start() as usize - 2..*numbers.end() as usize - 1;
        let commits = self.log.get(places);
        commits.unwrap_or_else(|| panic!("commits {numbers:?} should be in the log"))
    }

    /// The reference at entry `seq`.
    fn sum(&self, seq: Seq) -> &ZSet {
        &self.sums[seq.get() as usize - 1]
    }

    /// Applies a commit to the reference. An undo is the negation of the commits it names.
    fn add(&mut self, at: usize, commit: Commit, meaning: Meaning) {
        let change = match &meaning {
            Meaning::Adds(rows) => sum(rows.iter().cloned()),
            Meaning::Undoes(from, to) => {
                let undone = self.commits(*from..=*to).iter();
                let rows = undone.flat_map(|logged| logged.change.clone());
                sum(rows.map(|(row, weight)| (row, -weight)))
            }
        };
        let before = self.sums.last().cloned().unwrap_or_default();
        self.sums
            .push(sum(before.into_iter().chain(change.clone())));
        self.log.push(Logged {
            at,
            commit,
            meaning,
            change,
        });
    }
}

fn storages(backend: &FaultStore, groups: [GroupId; TABLES]) -> [Storage; TABLES] {
    let vfs = Vfs::new(Arc::new(backend.clone()));
    groups.map(|group| Storage::new(&vfs, group))
}

/// Opens the table and reads every row of its newest version, or of a newer one after a refresh.
async fn read(storage: Storage, refresh: bool) -> Reading {
    let mut table = Table::open(storage).await.map_err(|err| describe(&err))?;
    if refresh {
        table.refresh().await.map_err(|err| describe(&err))?;
    }
    Ok((table.head(), rows(&table, FIRST, table.head()).await?))
}

/// The stored rows of the commits in `(from, to]`.
async fn rows(table: &Table, from: Seq, to: Seq) -> Result<Vec<(Row, i64)>, String> {
    let files = table.files(from, to).map_err(|err| describe(&err))?;
    let mut rows = Vec::new();
    for file in files {
        let batches = table.read(&file).await.map_err(|err| describe(&err))?;
        rows.extend(batches.iter().flat_map(decode));
    }
    Ok(rows)
}

fn decode(batch: &RecordBatch) -> impl Iterator<Item = (Row, i64)> {
    let blocks = batch.column(0).as_primitive::<UInt64Type>();
    let receivers = batch.column(1).as_string::<i32>();
    let amounts = batch.column(2).as_primitive::<Int64Type>();
    let weights = batch.column(3).as_primitive::<Int64Type>();
    (0..batch.num_rows()).map(|row| {
        let receiver = receivers.value(row).into();
        (
            (blocks.value(row), receiver, amounts.value(row)),
            weights.value(row),
        )
    })
}

/// Every object of `group`, read from its key and past the filesystem.
fn objects(store: &FaultStore, group: GroupId) -> impl Iterator<Item = (Object, bytes::Bytes)> {
    let objects = store.objects().into_iter();
    objects.filter_map(move |stored| match read_key(&stored.key) {
        Named::Object(object) if object.group() == group => Some((object, stored.content)),
        _ => None,
    })
}

fn entries(store: &FaultStore, group: GroupId) -> BTreeMap<Seq, Entry> {
    let entries = objects(store, group).filter_map(|(object, content)| match object {
        Object::Entry(_, seq) => {
            let entry = Entry::decode(&content);
            Some((seq, entry.expect("a stored entry should decode")))
        }
        Object::File(..) => None,
    });
    entries.collect()
}

fn stored_files(store: &FaultStore, group: GroupId) -> BTreeSet<FileId> {
    let files = objects(store, group).filter_map(|(object, _)| match object {
        Object::File(_, file) => Some(file),
        Object::Entry(..) => None,
    });
    files.collect()
}
