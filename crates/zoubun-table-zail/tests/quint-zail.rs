//! Replays traces of `specs/zail.qnt` on the real log and the protocol core of its writers.
//!
//! An action of the specification is a writer that opens the table, a batch or one answer. The
//! driver does what the core asked for last, on the real filesystem over a scripted backend, and
//! hands the core the answer. Then it compares every variable of the specification with the core,
//! with what the backend holds and with what the driver itself was asked. An action that the core
//! did not ask for fails the replay.
//!
//! The specification has no files: a commit carries its rows. The driver names and stores the files
//! of a commit within the step that starts it, and compares the rows it reads back from the files
//! that the commit names.

use std::{
    collections::{
        BTreeMap,
        HashMap,
    },
    sync::Arc,
};

use anyhow::{
    Context as _,
    bail,
    ensure,
};
use arrow_schema::Schema;
use bytes::Bytes;
use futures::{
    TryStreamExt as _,
    executor::block_on,
};
use quint_connect::{
    Config,
    Driver,
    Result,
    State,
    Step,
    quint_run,
    quint_test,
    switch,
};
use serde::Deserialize;
use zoubun_file_store::{
    Extension,
    FileId,
    GroupId,
    Vfs,
    data::{
        FileWrite as _,
        Files,
    },
    meta::{
        Catalog,
        EntryError,
        PublishError,
        Seq,
    },
};
use zoubun_file_store_testing::{
    calls::Object,
    faults::{
        Effect,
        Fate,
        FaultStore,
    },
    snapshot::{
        self,
        Named,
    },
};
use zoubun_schema::weight;
use zoubun_table_zail::{
    Log,
    Settled,
    TableDeclaration,
    entry::{
        self,
        Boundary,
        Creation,
        Entry,
        FIRST,
        FileRecord,
        Source,
        WriterId,
    },
    protocol::{
        Action,
        Committer,
        Event,
        Failure,
        Request,
    },
};

const GROUP: GroupId = GroupId::new(1, [1; 10]);
/// The places for a writer in the instance.
const WRITERS: [i64; 3] = [1, 2, 3];
macro_rules! replay_sampled_traces {
    ($($name:ident: $seed:literal,)+) => {$(
        #[quint_run(
            spec = "specs/zail_test.qnt",
            main = "zail_test",
            step = "weightedStep",
            seed = $seed,
            max_samples = 125,
            max_steps = 50
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

// Four seeds and not one with four times the traces, so that they run at the same time.
replay_sampled_traces! {
    writers_with_traces_of_seed_30_match_the_specification: "30",
    writers_with_traces_of_seed_31_match_the_specification: "31",
    writers_with_traces_of_seed_32_match_the_specification: "32",
    writers_with_traces_of_seed_33_match_the_specification: "33",
}

macro_rules! replay_fixed_runs {
    ($($name:ident: $run:literal,)+) => {$(
        #[quint_test(
            spec = "specs/zail_test.qnt",
            main = "zail_test",
            test = $run,
            seed = "30",
            max_samples = 1
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

replay_fixed_runs! {
    writer_with_lost_reply_matches_the_specification: "lostReplyTest",
    writer_with_own_late_publish_matches_the_specification: "latePublishMeetsItselfTest",
    writer_with_publish_landing_after_crash_matches_the_specification: "publishLandsAfterCrashTest",
    writer_with_late_publish_refused_matches_the_specification: "latePublishRefusedTest",
    writers_with_one_number_match_the_specification: "twoWritersTest",
    writers_with_commit_built_on_before_listing_match_the_specification: "builtOnBeforeListedTest",
    writer_with_undo_matches_the_specification: "undoTest",
    writer_with_undo_undone_matches_the_specification: "undoUndoneTest",
    writer_with_crash_after_undo_matches_the_specification: "crashAfterUndoTest",
}

/// The core of every writer, and the real filesystem on a scripted backend.
struct Replay {
    backend: FaultStore,
    catalog: Catalog,
    files: Files,
    slots: BTreeMap<i64, Option<Slot>>,
    /// The writers in the order in which they opened the table. The specification numbers them from
    /// 1.
    writers: Vec<WriterId>,
    /// How many files were named.
    named: u8,
    /// Every content that a core asked to publish, in the order in which it was first asked.
    attempts: Vec<Bytes>,
    counted: BTreeMap<i64, Counted>,
    /// The ETags each entry has had, in order. The specification numbers them from 1.
    e_tags: BTreeMap<Key, Vec<String>>,
}

/// One writer and what it was asked.
struct Slot {
    id: i64,
    committer: Committer,
    waits: Waits,
    /// The content that it asked to publish last.
    content: i64,
    /// What the files of its commit are to hold, one row each.
    rows: Vec<i64>,
}

enum Waits {
    ForWork,
    /// For the answer to what the core asked.
    For(Action),
    /// For nothing: another writer has the number.
    Conflicted,
}

impl Driver for Replay {
    type State = Specified;

    fn config() -> Config {
        Config {
            nondet: &["zail_test::zail::taken"],
            ..Config::default()
        }
    }

    fn step(&mut self, step: &Step) -> Result {
        self.take(step)?;
        self.follow_the_backend();
        Ok(())
    }
}

impl Replay {
    /// Every action of the specification.
    fn take(&mut self, step: &Step) -> Result {
        switch!(step {
            init => { *self = Self::new(); },
            resume(writer) => self.open(writer, None)?,
            undo(writer, entry) => self.open(writer, Some(entry))?,
            appendBatch(writer, label, settles) => self.append(writer, label, settles)?,
            published(writer) => self.publish(writer, None)?,
            publishUnclear(writer, fault: Fault) => self.publish(writer, Some(fault))?,
            readBack(writer) => self.read_back(writer)?,
            listed(writer) => self.list(writer)?,
            landEntry(entry, content) => self.land(entry, content, Effect::Stored)?,
            landEntryRefused(entry, content) => self.land(entry, content, Effect::Refused)?,
        })
    }

    fn new() -> Self {
        let backend = FaultStore::scripted();
        let vfs = Vfs::new(Arc::new(backend.clone()));
        let catalog = vfs.catalog(GROUP, extension("json"));
        let created = catalog.publish(FIRST, Entry::Create(creation()).encode());
        block_on(created).expect("the first entry should be free");
        let mut replay = Self {
            backend,
            catalog,
            files: vfs.files(GROUP, extension("parquet")),
            slots: WRITERS.map(|writer| (writer, None)).into(),
            writers: Vec::new(),
            named: 0,
            attempts: Vec::new(),
            counted: BTreeMap::new(),
            e_tags: BTreeMap::new(),
        };
        replay.follow_the_backend();
        replay
    }

    /// A new writer reads the log. It goes on from the head, or takes back what is after `entry`.
    fn open(&mut self, writer: i64, entry: Option<i64>) -> Result {
        let log = self.read_log()?;
        let undo = log.undo_to(entry.map_or(log.tip().seq, seq))?;
        ensure!(
            undo.is_some() == entry.is_some(),
            "only a writer below the head has something to undo"
        );
        let id = WriterId::new([u8::try_from(self.writers.len() + 1)?; 16]);
        self.writers.push(id);
        let slot = Slot {
            id: number(self.writers.len()),
            committer: Committer::new(id, log.tip().clone()),
            waits: Waits::ForWork,
            content: 0,
            rows: Vec::new(),
        };
        self.slots.insert(writer, Some(slot));
        let Some(undo) = undo else {
            return Ok(());
        };
        let taken_back = undo.files.iter();
        let rows = taken_back.map(|record| Ok(-self.row_of(record.file)?));
        let rows = rows.collect::<Result<_>>()?;
        self.slot(writer)?.rows = rows;
        self.deliver(writer, Event::Undo(undo))
    }

    /// The table as a writer reads it.
    fn read_log(&self) -> Result<Log> {
        let mut seqs = block_on(self.catalog.seqs().try_collect::<Vec<_>>())?;
        seqs.sort_unstable();
        let mut entries = seqs.into_iter().map(|seq| {
            let content = block_on(self.catalog.entry(seq))?;
            Ok::<_, anyhow::Error>(Entry::decode(&content)?)
        });
        let mut log = Log::start(entries.next().context("the table should exist")??)?;
        for entry in entries {
            log.push(entry?)?;
        }
        Ok(log)
    }

    fn append(&mut self, writer: i64, label: i64, settles: bool) -> Result {
        let slot = self.slot(writer)?;
        ensure!(
            matches!(slot.waits, Waits::ForWork),
            "a writer should be done with one batch before the next"
        );
        let start = slot.committer.tip().end.clone();
        let mut blocks = path(&start);
        blocks.push(label);
        slot.rows = vec![10 * number(blocks.len()) + label];
        let request = Request {
            start,
            end: boundary(&blocks),
            cut: None,
            settled: if settles {
                Settled::ThisCommit
            } else {
                Settled::Keep
            },
            rows: 1,
        };
        self.deliver(writer, Event::Append(request))
    }

    /// Stores the rows from `from_row` that go in one file, which is one row.
    fn store(&mut self, writer: i64, file: FileId, from_row: u64) -> Result<FileRecord> {
        let row = self.slot(writer)?.rows.get(usize::try_from(from_row)?);
        let row = *row.context("the core should ask for a row of the commit")?;
        let mut upload = self.files.writer(file);
        let written = block_on(async {
            upload.write(Bytes::from(row.to_string())).await?;
            Ok::<_, anyhow::Error>(upload.close().await?)
        })?;
        Ok(FileRecord {
            file,
            rows: 1,
            bytes: written.size,
            stats: None,
        })
    }

    /// Publishes the entry that the core asked for, and requires the outcome that `fault` has.
    fn publish(&mut self, writer: i64, fault: Option<Fault>) -> Result {
        let Waits::For(Action::Publish { seq, content }) = &self.slot(writer)?.waits else {
            bail!("the core did not ask for a publish");
        };
        let (seq, content) = (*seq, content.clone());
        self.backend.script(fate(fault));
        let event = match (block_on(self.catalog.publish(seq, content)), fault) {
            (Ok(()), None) => Event::Published,
            (Err(PublishError::Taken(_)), Some(Fault::Taken))
            | (
                Err(PublishError::Indeterminate(_)),
                Some(Fault::Unsent | Fault::LostReply | Fault::Late),
            ) => Event::PublishUnclear,
            (reply, fault) => bail!("a publish with the fault {fault:?} returned {reply:?}"),
        };
        self.deliver(writer, event)
    }

    fn read_back(&mut self, writer: i64) -> Result {
        let Waits::For(Action::ReadBack(seq)) = self.slot(writer)?.waits else {
            bail!("the core did not ask for an entry");
        };
        let found = match block_on(self.catalog.entry(seq)) {
            Ok(content) => Some(content),
            Err(EntryError::NotFound(_)) => None,
            Err(err) => return Err(err.into()),
        };
        self.deliver(writer, Event::ReadBack(found))
    }

    fn list(&mut self, writer: i64) -> Result {
        let Waits::For(Action::ListAbove(seq)) = self.slot(writer)?.waits else {
            bail!("the core did not ask for a listing");
        };
        let above = block_on(self.catalog.seqs_after(seq).try_collect())?;
        self.deliver(writer, Event::Listed(above))
    }

    /// Hands an event to the core, and keeps what the core asks for. Files are named and stored at
    /// once: the specification has no step for them.
    fn deliver(&mut self, writer: i64, event: Event) -> Result {
        let mut action = self.slot(writer)?.committer.step(event);
        loop {
            let event = match action {
                Action::Name => {
                    self.named += 1;
                    Event::Named(FileId::new(1, [self.named; 10]))
                }
                Action::Store { file, from_row } => {
                    Event::Stored(self.store(writer, file, from_row)?)
                }
                _ => break,
            };
            action = self.slot(writer)?.committer.step(event);
        }
        let waits = match action {
            Action::Done(seq) => {
                let counted = Counted {
                    content: self.slot(writer)?.content,
                    highest: self.highest(),
                };
                self.counted.insert(seq_number(seq), counted);
                Waits::ForWork
            }
            Action::Fail(Failure::Conflict(_)) => Waits::Conflicted,
            Action::Publish { ref content, .. } => {
                let known = self.attempts.iter().position(|known| known == content);
                let index = known.unwrap_or_else(|| {
                    self.attempts.push(content.clone());
                    self.attempts.len() - 1
                });
                self.slot(writer)?.content = number(index + 1);
                Waits::For(action)
            }
            Action::ReadBack(_) | Action::ListAbove(_) => Waits::For(action),
            action => bail!("the specification has no {action:?}"),
        };
        self.slot(writer)?.waits = waits;
        Ok(())
    }

    /// Applies a publish that is in flight, and requires the given effect.
    fn land(&mut self, entry: i64, content: i64, expected: Effect) -> Result {
        let mut writes = self.backend.in_flight().into_iter();
        let write = writes
            .find(|write| {
                let sent = write.content.as_ref();
                entry_number(&write.key) == Some(entry)
                    && sent.is_some_and(|sent| self.commit_number(sent) == content)
            })
            .context("the publish should be in flight")?;
        let effect = self.backend.land(write.request);
        ensure!(
            effect == expected,
            "entry {entry} should be {expected:?}: {effect:?}"
        );
        Ok(())
    }

    fn slot(&mut self, writer: i64) -> Result<&mut Slot> {
        let slot = self.slots.get_mut(&writer).and_then(Option::as_mut);
        slot.context("the writer should have opened the table")
    }

    /// Notes which entries are new.
    fn follow_the_backend(&mut self) {
        for object in self.backend.objects() {
            let Some(entry) = entry_number(&object.key) else {
                continue;
            };
            let e_tags = self.e_tags.entry(Key::of(entry)).or_default();
            if e_tags.last() != Some(&object.e_tag) {
                e_tags.push(object.e_tag);
            }
        }
    }

    /// The highest entry that the backend holds.
    fn highest(&self) -> i64 {
        let objects = self.backend.objects().into_iter();
        let entries = objects.filter_map(|object| entry_number(&object.key));
        entries.max().expect("the table should exist")
    }

    /// The row that a stored file holds.
    fn row_of(&self, file: FileId) -> Result<i64> {
        let mut objects = self.backend.objects().into_iter();
        let stored = objects.find(|stored| read_object(&stored.key) == Object::File(GROUP, file));
        let stored = stored.context("a named file should exist")?;
        Ok(std::str::from_utf8(&stored.content)?.parse()?)
    }

    /// The number that stands for the content of an entry in the specification.
    fn commit_number(&self, content: &Bytes) -> i64 {
        let index = self.attempts.iter().position(|known| known == content);
        // Only the creation was not asked for by a core.
        index.map_or(0, |index| number(index + 1))
    }

    /// A commit that a core asked to publish, in the words of the specification.
    fn commit(&self, content: &Bytes) -> Result<Commit> {
        let Entry::Append(commit) = Entry::decode(content)? else {
            bail!("a writer should publish commits only");
        };
        let writer = self.writers.iter().position(|id| *id == commit.writer);
        let rows = commit.files.iter().map(|record| self.row_of(record.file));
        Ok(Commit {
            writer: number(writer.context("a commit should have a known writer")? + 1),
            start: path(&commit.start),
            end: path(&commit.end),
            settled: seq_number(commit.settled),
            undoes: undone(commit.undoes),
            rows: rows.collect::<Result<_>>()?,
        })
    }

    fn writer(&self, slot: Option<&Slot>) -> Result<Writer> {
        let Some(slot) = slot else {
            return Ok(Writer {
                id: 0,
                head: 0,
                end: Vec::new(),
                settled: 0,
                phase: Phase::Absent,
            });
        };
        let phase = match &slot.waits {
            Waits::ForWork => Phase::Idle,
            Waits::Conflicted => Phase::Conflicted,
            Waits::For(Action::Publish { .. }) => Phase::Publishing(slot.content),
            Waits::For(Action::ReadBack(_)) => Phase::ReadingBack(slot.content),
            Waits::For(Action::ListAbove(_)) => Phase::Listing(slot.content),
            Waits::For(action) => bail!("a writer should not wait for {action:?}"),
        };
        let tip = slot.committer.tip();
        Ok(Writer {
            id: slot.id,
            head: seq_number(tip.seq),
            end: path(&tip.end),
            settled: seq_number(tip.settled),
            phase,
        })
    }
}

/// The variables of the specification. `taken` is not among them: it is the step itself.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Specified {
    #[serde(rename = "zail_test::zail::objects")]
    objects: BTreeMap<Key, Stored>,
    #[serde(rename = "zail_test::zail::versions")]
    versions: BTreeMap<Key, i64>,
    #[serde(rename = "zail_test::zail::inFlight")]
    in_flight: BTreeMap<InFlight, i64>,
    #[serde(rename = "zail_test::zail::attempts")]
    attempts: Vec<Commit>,
    #[serde(rename = "zail_test::zail::writers")]
    writers: BTreeMap<i64, Writer>,
    #[serde(rename = "zail_test::zail::opens")]
    opens: i64,
    #[serde(rename = "zail_test::zail::faults")]
    faults: i64,
    #[serde(rename = "zail_test::zail::counted")]
    counted: BTreeMap<i64, Counted>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Key {
    group: i64,
    segment: Segment,
    name: Name,
    extension: String,
}

impl Key {
    /// The key of an entry.
    fn of(entry: i64) -> Self {
        Self {
            group: 1,
            segment: Segment::Meta,
            name: Name::Numbered(entry),
            extension: "entry".to_owned(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Segment {
    Meta,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Name {
    Numbered(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Stored {
    content: i64,
    version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum InFlight {
    LateCreate { key: Key, content: i64 },
}

/// `Option` of the specification.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Maybe<T> {
    Some(T),
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Undone {
    from: i64,
    to: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Commit {
    writer: i64,
    start: Vec<i64>,
    end: Vec<i64>,
    settled: i64,
    undoes: Maybe<Undone>,
    rows: Vec<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Phase {
    Absent,
    Idle,
    Publishing(i64),
    ReadingBack(i64),
    Listing(i64),
    Conflicted,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Writer {
    id: i64,
    head: i64,
    end: Vec<i64>,
    settled: i64,
    phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Counted {
    content: i64,
    highest: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Fault {
    Taken,
    Unsent,
    LostReply,
    Late,
}

impl State<Replay> for Specified {
    fn from_driver(driver: &Replay) -> Result<Self> {
        let versions = driver.e_tags.iter();
        let versions = versions.map(|(key, e_tags)| (key.clone(), number(e_tags.len())));
        let versions = versions.collect::<BTreeMap<_, _>>();
        let objects = driver.backend.objects().into_iter().filter_map(|stored| {
            let key = Key::of(entry_number(&stored.key)?);
            let stored = Stored {
                content: driver.commit_number(&stored.content),
                version: versions[&key],
            };
            Some((key, stored))
        });
        let mut in_flight = BTreeMap::new();
        for write in driver.backend.in_flight() {
            let entry = entry_number(&write.key).context("only a publish should be in flight")?;
            let content = write.content.context("nothing should be deleted")?;
            let write = InFlight::LateCreate {
                key: Key::of(entry),
                content: driver.commit_number(&content),
            };
            *in_flight.entry(write).or_default() += 1;
        }
        let attempts = driver.attempts.iter().map(|content| driver.commit(content));
        let writers = driver.slots.iter();
        let writers = writers.map(|(slot, writer)| Ok((*slot, driver.writer(writer.as_ref())?)));
        let failed = driver.backend.requests().into_iter();
        let failed = failed.filter(|fate| *fate != Fate::Answer).count();
        Ok(Self {
            objects: objects.collect(),
            in_flight,
            attempts: attempts.collect::<Result<_>>()?,
            writers: writers.collect::<Result<_>>()?,
            opens: number(driver.writers.len()),
            faults: number(failed),
            counted: driver.counted.clone(),
            versions,
        })
    }
}

/// What the backend is told to do. It finds out by itself that a number is taken.
fn fate(fault: Option<Fault>) -> Fate {
    match fault {
        None | Some(Fault::Taken) => Fate::Answer,
        Some(Fault::Unsent) => Fate::FailBefore,
        Some(Fault::LostReply) => Fate::LostReply,
        Some(Fault::Late) => Fate::Late,
    }
}

fn creation() -> Creation {
    Creation {
        table: TableDeclaration {
            name: "blocks".to_owned(),
            schema: Arc::new(Schema::new_with_metadata(
                vec![Arc::clone(&weight::FIELD)],
                HashMap::new(),
            )),
            stats_columns: Vec::new(),
        },
        source: Source {
            name: "chain".to_owned(),
            fingerprint: "genesis".to_owned(),
        },
        end: boundary(&[]),
    }
}

/// The boundary after these blocks. Its token tells two forks of one length apart.
fn boundary(blocks: &[i64]) -> Boundary {
    let labels = blocks.iter();
    let labels = labels.map(|label| u8::try_from(*label).expect("labels are small"));
    Boundary {
        position: blocks.len() as u64,
        token: Some(labels.collect()),
    }
}

/// The blocks before a boundary.
fn path(end: &Boundary) -> Vec<i64> {
    let labels = end.token.as_ref().expect("every boundary has a token");
    let blocks = labels.iter().map(|label| i64::from(*label));
    let blocks = blocks.collect::<Vec<_>>();
    assert_eq!(blocks.len() as u64, end.position, "a block is one position");
    blocks
}

fn undone(undoes: Option<entry::Undone>) -> Maybe<Undone> {
    undoes.map_or(Maybe::None, |undoes| {
        Maybe::Some(Undone {
            from: seq_number(undoes.from),
            to: seq_number(undoes.to),
        })
    })
}

fn read_object(key: &str) -> Object {
    match snapshot::read_key(key) {
        Named::Object(object) => object,
        Named::Foreign(name) => panic!("{name:?} should not be there"),
    }
}

/// The number of the entry under a key. `None` for a file.
fn entry_number(key: &str) -> Option<i64> {
    match read_object(key) {
        Object::Entry(_, seq) => Some(seq_number(seq)),
        Object::File(..) => None,
    }
}

fn extension(name: &str) -> Extension {
    name.parse().expect("the extension should be valid")
}

fn seq(number: i64) -> Seq {
    Seq::new(u64::try_from(number).expect("numbers are not negative"))
}

fn seq_number(seq: Seq) -> i64 {
    i64::try_from(seq.get()).expect("the numbers are small")
}

fn number(count: usize) -> i64 {
    i64::try_from(count).expect("counts are small")
}
