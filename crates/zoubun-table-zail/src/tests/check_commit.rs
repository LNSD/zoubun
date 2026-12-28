//! Model check of the writer: its protocol through every order of its requests, their failures,
//! crashes and the steps of a rival, within the bounds of [`World`].
//!
//! The world answers only what the writer asked for. Its store is the filesystem's own model, and a
//! failed write is one of three things: not applied, applied, or applied later. The way a table is
//! opened and rows are negated is written here once more, as the shell does it, because the shell
//! is async. Every decision is the production code's: [`Log`] and [`Committer`].

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    num::NonZeroUsize,
};

use bytes::Bytes;
use stateright::{
    Checker as _,
    Expectation,
    Model,
    Property,
};
use zoubun_file_store::{
    Extension,
    FileId,
    GroupId,
    meta::Seq,
    model::Namespace,
};

use super::shared::{
    declaration,
    seq,
    source,
};
use crate::{
    entry::{
        Boundary,
        Commit,
        Creation,
        Entry,
        FIRST,
        FileRecord,
        Tip,
        WriterId,
    },
    invariants,
    log::Log,
    protocol::{
        Action,
        Committer,
        Event,
        Failure,
        Request,
        Settled,
        Undo,
    },
};

/// The bounds of the check, and what the world does besides.
#[derive(Debug, Clone)]
struct World {
    /// Writers at once.
    writers: usize,
    /// The most commits after the creation.
    commits: u64,
    /// How often a writer opens the table, over all of them. Each time after the first two loses the
    /// writer that was there.
    opens: u8,
    /// Requests that fail.
    faults: u8,
    /// Commits that settle themselves.
    settles: u8,
    also: Also,
}

/// What only a later version does to a table. The writer's rules must allow for it already.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Also {
    Nothing,
    /// One entry below the head is retired. A listing takes one step per entry, also before.
    ///
    /// The world does not follow the log past the retirement, because the shared predicates judge a
    /// whole one. From then on only Z-9 is judged. Z-1 to Z-8 and the two properties after Z-9 are
    /// judged on the commits before it.
    Retires,
    /// A collector lists the files, reads the head, and deletes those files that no commit names
    /// once the head has advanced by this many commits.
    CollectsAfter(u64),
}

/// A row: the length of the history it ends, and which of two blocks it is there.
type Row = (u8, u8);

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    store: Namespace,
    writers: Vec<Slot>,
    /// Writes whose caller has an error, and that will still be applied.
    late: Vec<Write>,
    /// What the producer meant by each commit in the log, in its order. Ends where an entry is
    /// retired.
    log: Vec<Logged>,
    /// The head that the writer of each file knew when it named the file.
    known: BTreeMap<FileId, Seq>,
    /// The commits that a writer was told count: who, and the entries above it at that moment.
    counted: BTreeMap<Seq, (WriterId, Vec<Seq>)>,
    opens: u8,
    faults: u8,
    settles: u8,
    retired: bool,
    collector: Collector,
    /// The invariants that the store contradicts.
    broken: BTreeSet<&'static str>,
    /// What the last step showed.
    note: Option<Note>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Slot {
    /// How many writers were here.
    opened: u8,
    writer: Option<Writer>,
}

/// One writer, from its resume point on.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Writer {
    id: WriterId,
    committer: Committer,
    /// What it asked for, and has no answer to.
    pending: Option<Action>,
    /// What it is to commit.
    work: Option<Work>,
    /// How many files it named.
    named: u8,
    /// A publish of the current commit was applied, and it was told that it failed.
    lost_reply: bool,
    /// The entries that the current listing has shown.
    listed: Vec<Seq>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Work {
    Batch(Row),
    Undo(Undo),
}

/// A commit in the log, as the world knows it without reading the table.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Logged {
    writer: WriterId,
    meaning: Meaning,
    /// The stored entry, decoded once.
    commit: Commit,
}

impl std::hash::Hash for Logged {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        // The commit is in the store as well, and is hashed there.
        self.writer.hash(state);
        self.meaning.hash(state);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Meaning {
    Adds(Row),
    /// Takes back these commits.
    Undoes(u64, u64),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Write {
    File(FileId, Bytes),
    Entry(Seq, Bytes, Box<Logged>),
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
enum Collector {
    #[default]
    Idle,
    Listed(BTreeSet<FileId>),
    ReadHead(BTreeSet<FileId>, Seq),
    /// It deleted this many files.
    Done(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Note {
    CountsAfterLostReply,
    Conflict,
    /// The writer is told of a conflict, and its commit is in the log all the same.
    ConflictOfLogged,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Happening {
    /// The writer in this slot, if any, is lost. Another opens the table and resumes there.
    Open(usize, Seq),
    /// The producer hands over a batch that starts at this boundary, settled or not.
    Append(usize, Boundary, bool),
    /// What the writer asked for is done, and it gets the answer.
    Perform(usize),
    /// What the writer asked for fails.
    Fail(usize, Fault),
    /// The late write with this index is applied.
    Land(usize),
    Retire(Seq),
    Collect,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    NotApplied,
    LostReply,
    Late,
}

const CHAIN: &str = "Z-1 every commit starts where the entry before it ends";
const FILES_EXIST: &str = "Z-2 every file that a commit names exists";
const NAMED_ONCE: &str = "Z-3 no file is named twice";
const DENSE: &str = "Z-4 the log has no gap";
const SETTLED: &str = "Z-5 what is settled stays settled";
const SPARES_SETTLED: &str = "Z-6 nothing settled is undone";
const SUMS: &str = "Z-7 the sum at every commit is the reference";
const KNOWN_HEADS: &str = "Z-8 a file is named only by the commit after the head its writer knew";
const HIGHEST: &str = "Z-9 a commit that counted was the highest entry";
const HISTORY: &str = "the sum at every commit is the stream up to its end";
const REPORTED: &str = "a commit that a writer was told counts is the one in the log";

const COUNTS_AFTER_LOST_REPLY: &str = "a commit counts after a lost reply";
const UNDOES_UNDO: &str = "an undo commit undoes an undo";

const GROUP: GroupId = GroupId::new(1, [1; 10]);

fn entries() -> Extension {
    "json".parse().expect("the extension should be valid")
}

fn files() -> Extension {
    "parquet".parse().expect("the extension should be valid")
}

/// The boundary after a history of blocks. Its token tells two histories of one length apart.
fn end_of(history: &[u8]) -> Boundary {
    Boundary {
        position: history.len() as u64,
        token: Some(Bytes::copy_from_slice(history)),
    }
}

fn history_of(end: &Boundary) -> &[u8] {
    end.token.as_deref().unwrap_or_default()
}

/// A file holds one row and its weight.
fn encode((length, block): Row, weight: i64) -> Bytes {
    Bytes::from(vec![length, block, u8::from(weight > 0)])
}

fn decode(content: &[u8]) -> (Row, i64) {
    let [length, block, inserted] = *content else {
        panic!("{content:?} should be one row");
    };
    ((length, block), if inserted == 1 { 1 } else { -1 })
}

fn creation() -> Creation {
    Creation {
        table: declaration(),
        source: source(),
        end: end_of(&[]),
    }
}

impl State {
    fn new(writers: usize) -> Self {
        let mut store = Namespace::default();
        store
            .publish(GROUP, &entries(), FIRST, Entry::Create(creation()).encode())
            .expect("the first entry should be free");
        Self {
            store,
            writers: vec![Slot::default(); writers],
            late: Vec::new(),
            log: Vec::new(),
            known: BTreeMap::new(),
            counted: BTreeMap::new(),
            opens: 0,
            faults: 0,
            settles: 0,
            retired: false,
            collector: Collector::default(),
            broken: BTreeSet::new(),
            note: None,
        }
    }

    fn seqs(&self) -> BTreeSet<Seq> {
        let seqs = self.store.seqs(GROUP, &entries());
        seqs.expect("the model should list the entries")
    }

    fn head(&self) -> Seq {
        // The newest entry is never retired.
        self.seqs().pop_last().expect("the table should exist")
    }

    fn stored_files(&self) -> BTreeSet<FileId> {
        let files = self.store.list(GROUP);
        let files = files.expect("the model should list the files");
        files.into_iter().map(|entry| entry.file).collect()
    }

    fn entry(&self, seq: Seq) -> Option<Entry> {
        // The model has one error: there is no such entry.
        let content = self.store.entry(GROUP, &entries(), seq).ok()?;
        Some(Entry::decode(&content).expect("a writer should write what it can read"))
    }

    fn read(&self, file: FileId) -> (Row, i64) {
        let content = self.store.read(GROUP, &files(), file);
        decode(&content.expect("a named file should exist"))
    }

    /// The log as a writer reads it, each entry checked by the production code.
    fn read_log(&self) -> Option<Log> {
        let mut log = Log::start(Entry::Create(creation())).ok()?;
        for commit in self.commits() {
            log.push(Entry::Append(commit.clone())).ok()?;
        }
        Some(log)
    }

    /// Loses the writer in `slot`, and resumes at `target` with a new one.
    fn open(&mut self, slot: usize, target: Seq) -> Option<()> {
        let log = self.read_log()?;
        let undo = log.undo_to(target).ok()?;
        self.opens += 1;
        let place = &mut self.writers[slot];
        place.opened += 1;
        let mut id = [0; 16];
        id[0] = slot as u8 + 1;
        id[1] = place.opened;
        let id = WriterId::new(id);
        place.writer = Some(Writer {
            id,
            committer: Committer::new(id, log.tip().clone()),
            pending: None,
            work: None,
            named: 0,
            lost_reply: false,
            listed: Vec::new(),
        });
        if let Some(undo) = undo {
            self.writer(slot).work = Some(Work::Undo(undo.clone()));
            self.deliver(slot, Event::Undo(undo));
        }
        Some(())
    }

    fn writer(&mut self, slot: usize) -> &mut Writer {
        let writer = &mut self.writers[slot].writer;
        writer.as_mut().expect("the slot should have a writer")
    }

    /// Hands a batch of one new block to the writer. `None` when it is refused, which changes
    /// nothing.
    fn append(&mut self, slot: usize, start: Boundary, settles: bool) -> Option<()> {
        self.settles += u8::from(settles);
        // Each writer sees blocks of its own, as if the chain had forked before it started.
        let block = (slot as u8 + 1) * 10 + self.writers[slot].opened;
        let mut history = history_of(&start).to_vec();
        history.push(block);
        let row = (history.len() as u8, block);
        self.writer(slot).work = Some(Work::Batch(row));
        let request = Request {
            start,
            end: end_of(&history),
            cut: None,
            settled: if settles {
                Settled::ThisCommit
            } else {
                Settled::Keep
            },
            rows: 1,
        };
        self.deliver(slot, Event::Append(request)).then_some(())
    }

    /// Tells the writer what happened, and keeps what it asks for next. False if it refuses.
    fn deliver(&mut self, slot: usize, event: Event) -> bool {
        let opened = self.writers[slot].opened;
        let writer = self.writer(slot);
        let mut action = writer.committer.step(event);
        while action == Action::Name {
            let writer = self.writer(slot);
            writer.named += 1;
            let mut random = [0; 10];
            random[..3].copy_from_slice(&[slot as u8 + 1, opened, writer.named]);
            let file = FileId::new(1, random);
            let head = writer.committer.tip().seq;
            action = writer.committer.step(Event::Named(file));
            self.known.insert(file, head);
        }
        match action {
            Action::Refuse(_) => return false,
            Action::Done(seq) => {
                let above = self.store.seqs_after(GROUP, &entries(), seq);
                let above = above.expect("the model should list the entries");
                let writer = self.writer(slot);
                writer.pending = None;
                writer.work = None;
                let lost_reply = std::mem::take(&mut writer.lost_reply);
                let counted = (writer.id, above.into_iter().collect());
                self.counted.insert(seq, counted);
                self.note = lost_reply.then_some(Note::CountsAfterLostReply);
            }
            Action::Fail(failure) => {
                if let Failure::Conflict(seq) = failure {
                    let id = self.writer(slot).id;
                    let logged = !self.retired
                        && matches!(self.entry(seq), Some(Entry::Append(commit)) if commit.writer == id);
                    self.note = Some(if logged {
                        Note::ConflictOfLogged
                    } else {
                        Note::Conflict
                    });
                }
                // It has ended, and is as good as lost.
                self.writers[slot].writer = None;
            }
            action => self.writer(slot).pending = Some(action),
        }
        true
    }

    /// The write that the writer asked for.
    fn asked(&self, slot: usize) -> Option<Write> {
        let writer = self.writers[slot].writer.as_ref()?;
        match (writer.pending.as_ref()?, writer.work.as_ref()?) {
            (Action::Store { file, .. }, Work::Batch(row)) => {
                Some(Write::File(*file, encode(*row, 1)))
            }
            // Every file has one row, so the row is the index of the file.
            (Action::Store { file, from_row }, Work::Undo(undo)) => {
                let (row, weight) = self.read(undo.files[*from_row as usize].file);
                Some(Write::File(*file, encode(row, -weight)))
            }
            (Action::Publish { seq, content }, work) => {
                let meaning = match work {
                    Work::Batch(row) => Meaning::Adds(*row),
                    // Taken from the resume point and the head, not from what the commit says.
                    Work::Undo(undo) => Meaning::Undoes(undo.undoes.from.get(), seq.get() - 1),
                };
                let Ok(Entry::Append(commit)) = Entry::decode(content) else {
                    panic!("a writer should publish commits that can be read");
                };
                let logged = Logged {
                    writer: writer.id,
                    meaning,
                    commit,
                };
                Some(Write::Entry(*seq, content.clone(), Box::new(logged)))
            }
            _ => None,
        }
    }

    /// Applies a write. False if the entry was there.
    fn apply(&mut self, write: Write) -> bool {
        match write {
            Write::File(file, content) => {
                let written = self
                    .store
                    .write(GROUP, &files(), file, content, NonZeroUsize::MIN);
                written.expect("the model should store the file");
            }
            Write::Entry(seq, content, logged) => {
                // `Taken` is the only error of the model.
                if self.store.publish(GROUP, &entries(), seq, content).is_err() {
                    return false;
                }
                if !self.retired {
                    self.log.push(*logged);
                    self.judge();
                }
            }
        }
        true
    }

    /// Does what the writer asked for, and gives it the answer.
    fn perform(&mut self, slot: usize, one_by_one: bool) -> Option<()> {
        if let Some(write) = self.asked(slot) {
            let record = match &write {
                Write::File(file, content) => Some(FileRecord {
                    file: *file,
                    rows: 1,
                    bytes: content.len() as u64,
                    stats: None,
                }),
                Write::Entry(..) => None,
            };
            let applied = self.apply(write);
            self.deliver(
                slot,
                match record {
                    Some(record) => Event::Stored(record),
                    None if applied => Event::Published,
                    None => Event::PublishUnclear,
                },
            );
            return Some(());
        }
        let writer = self.writers[slot].writer.as_mut()?;
        match writer.pending.clone()? {
            Action::ReadBack(seq) => {
                // The model has one error: there is no such entry.
                let found = self.store.entry(GROUP, &entries(), seq).ok();
                self.deliver(slot, Event::ReadBack(found));
            }
            Action::ListAbove(seq) => {
                let after = writer.listed.last().copied().unwrap_or(seq);
                let above = self.store.seqs_after(GROUP, &entries(), after);
                let mut above = above.expect("the model should list the entries");
                if one_by_one && let Some(next) = above.pop_first() {
                    writer.listed.push(next);
                    return Some(());
                }
                let mut listed = std::mem::take(&mut writer.listed);
                listed.extend(above);
                self.deliver(slot, Event::Listed(listed));
            }
            action => panic!("{action:?} should not wait for an answer"),
        }
        Some(())
    }

    fn fail(&mut self, slot: usize, fault: Fault) -> Option<()> {
        let write = self.asked(slot)?;
        let failure = match &write {
            Write::File(..) => Event::StoreFailed,
            // A name that is taken gives the same answer without a fault.
            Write::Entry(seq, ..) if self.entry(*seq).is_some() => return None,
            Write::Entry(..) => Event::PublishUnclear,
        };
        self.faults += 1;
        match fault {
            Fault::NotApplied => {}
            Fault::LostReply => {
                self.writer(slot).lost_reply |= matches!(write, Write::Entry(..));
                self.apply(write);
            }
            Fault::Late => self.late.push(write),
        }
        self.deliver(slot, failure);
        Some(())
    }

    /// One step of the collector.
    fn collect(&mut self, wait: u64) -> Option<()> {
        self.collector = match std::mem::take(&mut self.collector) {
            Collector::Idle => Collector::Listed(self.stored_files()),
            Collector::Listed(files) => Collector::ReadHead(files, self.head()),
            Collector::ReadHead(listed, head) => {
                if self.head().get() < head.get() + wait {
                    return None;
                }
                let unnamed: Vec<_> = listed.difference(&self.named()).copied().collect();
                for file in &unnamed {
                    let deleted = self.store.delete(GROUP, &files(), *file);
                    deleted.expect("the model should delete the file");
                }
                Collector::Done(unnamed.len())
            }
            Collector::Done(_) => return None,
        };
        Some(())
    }

    /// The commits of the log, until an entry is retired.
    fn commits(&self) -> impl Iterator<Item = &Commit> {
        self.log.iter().map(|logged| &logged.commit)
    }

    /// The files that a commit names.
    fn named(&self) -> BTreeSet<FileId> {
        let records = self.commits().flat_map(|commit| &commit.files);
        records.map(|record| record.file).collect()
    }

    /// Judges the whole log with the shared predicates. Called when it has a new entry.
    fn judge(&mut self) {
        let seqs = self.seqs();
        let log: Vec<Entry> = std::iter::once(Entry::Create(creation()))
            .chain(self.commits().cloned().map(Entry::Append))
            .collect();
        let stored = self.stored_files();
        let mut broken = std::mem::take(&mut self.broken);
        let mut expect = |holds: bool, name| {
            if !holds {
                broken.insert(name);
            }
        };
        expect(invariants::is_chain(&log), CHAIN);
        expect(invariants::is_dense(&seqs), DENSE);
        expect(invariants::no_file_named_twice(self.commits()), NAMED_ONCE);
        let files_exist = invariants::named_files_exist(self.commits(), &stored);
        expect(files_exist, FILES_EXIST);

        let mut tip = Tip {
            seq: FIRST,
            end: end_of(&[]),
            settled: FIRST,
        };
        let mut rows = Vec::new();
        for (number, commit) in (1..).zip(self.commits()) {
            expect(invariants::settled_advances(&tip, commit), SETTLED);
            expect(
                invariants::undo_spares_settled(&tip, commit),
                SPARES_SETTLED,
            );
            tip = tip.after(commit);
            let heads = commit.files.iter().map(|record| self.known[&record.file]);
            expect(invariants::follows_known_heads(tip.seq, heads), KNOWN_HEADS);
            if files_exist {
                rows.extend(commit.files.iter().map(|record| self.read(record.file)));
                let reference = reference(&self.log[..number]);
                expect(
                    invariants::sums_agree(rows.iter().copied(), &reference),
                    SUMS,
                );
                let history = (1..).zip(history_of(&commit.end));
                let history = history.map(|(length, block)| ((length, *block), 1));
                let history = history.collect();
                expect(
                    invariants::sums_agree(rows.iter().copied(), &history),
                    HISTORY,
                );
            }
        }
        self.broken = broken;
    }

    /// Whether a file is stored that no commit names or ever will. False once an entry was retired,
    /// because the log is not followed from there.
    fn has_orphan(&self) -> bool {
        let head = self.head();
        let named = self.named();
        let mut stored = self.stored_files().into_iter();
        !self.retired && stored.any(|file| self.known[&file] < head && !named.contains(&file))
    }

    fn undoes(&self, wanted: impl Fn(&[Logged]) -> bool) -> bool {
        self.log.iter().any(|logged| match logged.meaning {
            Meaning::Undoes(from, to) => wanted(&self.log[index(from)..=index(to)]),
            Meaning::Adds(_) => false,
        })
    }
}

/// The place of commit `number` in the reference. Commit 2 is the first.
fn index(number: u64) -> usize {
    number as usize - 2
}

/// The reference Z-set after `log`: the rows handed over, with each undo as their negation.
fn reference(log: &[Logged]) -> BTreeMap<Row, i64> {
    let mut changes: Vec<BTreeMap<Row, i64>> = Vec::new();
    let mut sums = BTreeMap::new();
    for logged in log {
        let mut change = BTreeMap::new();
        match logged.meaning {
            Meaning::Adds(row) => {
                change.insert(row, 1);
            }
            Meaning::Undoes(from, to) => {
                for (row, weight) in changes[index(from)..=index(to)].iter().flatten() {
                    *change.entry(*row).or_insert(0) -= weight;
                }
            }
        }
        for (row, weight) in &change {
            *sums.entry(*row).or_insert(0) += weight;
        }
        changes.push(change);
    }
    sums.retain(|_, weight| *weight != 0);
    sums
}

impl World {
    /// Whether the log may still grow after `head`.
    fn has_room(&self, head: Seq) -> bool {
        head.get() <= self.commits
    }
}

impl Model for World {
    type State = State;
    type Action = Happening;

    fn init_states(&self) -> Vec<State> {
        vec![State::new(self.writers)]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        // What follows a broken invariant shows nothing more.
        if !state.broken.is_empty() {
            return;
        }
        let head = state.head();
        let mut ends = vec![end_of(&[])];
        for commit in state.commits() {
            if !ends.contains(&commit.end) {
                ends.push(commit.end.clone());
            }
        }
        for (slot, place) in state.writers.iter().enumerate() {
            // The slots are alike, so the first writer can be taken to be in the first one.
            if place.opened == 0 && slot > 0 && state.writers[slot - 1].opened == 0 {
                continue;
            }
            // Any entry, also one that the table must refuse to go back to.
            if state.opens < self.opens && !state.retired {
                let targets = (1..=head.get()).map(Seq::new);
                let targets = targets.filter(|target| *target == head || self.has_room(head));
                happenings.extend(targets.map(|target| Happening::Open(slot, target)));
            }
            let Some(writer) = &place.writer else {
                continue;
            };
            if writer.pending.is_some() {
                happenings.push(Happening::Perform(slot));
                if state.faults < self.faults {
                    let faults = [Fault::NotApplied, Fault::LostReply, Fault::Late];
                    happenings.extend(faults.map(|fault| Happening::Fail(slot, fault)));
                }
            } else if self.has_room(writer.committer.tip().seq) {
                // Any boundary, also one at which the last commit does not end.
                for end in &ends {
                    happenings.push(Happening::Append(slot, end.clone(), false));
                    if state.settles < self.settles {
                        happenings.push(Happening::Append(slot, end.clone(), true));
                    }
                }
            }
        }
        happenings.extend((0..state.late.len()).map(Happening::Land));
        match self.also {
            Also::Nothing => {}
            Also::Retires if state.retired => {}
            Also::Retires => {
                happenings.extend((2..head.get()).map(|number| Happening::Retire(seq(number))));
            }
            Also::CollectsAfter(_) => happenings.push(Happening::Collect),
        }
    }

    fn next_state(&self, last: &State, happening: Happening) -> Option<State> {
        let mut next = last.clone();
        next.note = None;
        match happening {
            Happening::Open(slot, target) => next.open(slot, target)?,
            Happening::Append(slot, start, settles) => next.append(slot, start, settles)?,
            Happening::Perform(slot) => next.perform(slot, self.also == Also::Retires)?,
            Happening::Fail(slot, fault) => next.fail(slot, fault)?,
            Happening::Land(index) => {
                let write = next.late.remove(index);
                next.apply(write);
            }
            Happening::Retire(seq) => {
                next.retired = true;
                let retired = next.store.retire(GROUP, &entries(), seq);
                retired.expect("the model should retire the entry");
            }
            Happening::Collect => {
                let Also::CollectsAfter(wait) = self.also else {
                    return None;
                };
                next.collect(wait)?;
                next.judge();
            }
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        let mut properties = vec![
            Property::always(CHAIN, |_, state: &State| !state.broken.contains(CHAIN)),
            Property::always(FILES_EXIST, |_, state: &State| {
                !state.broken.contains(FILES_EXIST)
            }),
            Property::always(NAMED_ONCE, |_, state: &State| {
                !state.broken.contains(NAMED_ONCE)
            }),
            Property::always(DENSE, |_, state: &State| !state.broken.contains(DENSE)),
            Property::always(SETTLED, |_, state: &State| !state.broken.contains(SETTLED)),
            Property::always(SPARES_SETTLED, |_, state: &State| {
                !state.broken.contains(SPARES_SETTLED)
            }),
            Property::always(SUMS, |_, state: &State| !state.broken.contains(SUMS)),
            Property::always(KNOWN_HEADS, |_, state: &State| {
                !state.broken.contains(KNOWN_HEADS)
            }),
            Property::always(HIGHEST, |_, state: &State| {
                let mut counted = state.counted.iter();
                counted.all(|(seq, (_, above))| invariants::is_highest(*seq, above))
            }),
            Property::always(HISTORY, |_, state: &State| !state.broken.contains(HISTORY)),
            Property::always(REPORTED, |_, state: &State| {
                let mut counted = state.counted.iter();
                // The log is not followed any more once an entry was retired.
                counted.all(|(seq, (writer, _))| {
                    let logged = state.log.get(index(seq.get()));
                    logged.map_or(state.retired, |logged| logged.writer == *writer)
                })
            }),
            Property::sometimes("an appender gets a conflict", |_, state: &State| {
                state.note == Some(Note::Conflict)
            }),
            Property::sometimes(COUNTS_AFTER_LOST_REPLY, |_, state: &State| {
                state.note == Some(Note::CountsAfterLostReply)
            }),
            Property::sometimes("a file is left as an orphan", |_, state: &State| {
                state.has_orphan()
            }),
        ];
        // Each of the last two worlds looks at one rule, and has too few commits for these.
        match self.also {
            Also::Nothing => properties.extend([
                Property::sometimes("an undo commit is published", |_, state: &State| {
                    state.undoes(|_| true)
                }),
                Property::sometimes(UNDOES_UNDO, |_, state: &State| {
                    state.undoes(|undone| {
                        let mut undone = undone.iter();
                        undone.any(|logged| matches!(logged.meaning, Meaning::Undoes(..)))
                    })
                }),
                Property::sometimes(
                    "a writer is told of a conflict after its commit was built on",
                    |_, state: &State| state.note == Some(Note::ConflictOfLogged),
                ),
            ]),
            Also::Retires => properties.push(Property::sometimes(
                "a retired number is published again and does not count",
                |_, state: &State| {
                    state.retired && state.note == Some(Note::Conflict) && {
                        let number = state.seqs().len() as u64;
                        number == state.head().get()
                    }
                },
            )),
            Also::CollectsAfter(_) => properties.push(Property::sometimes(
                "the collector deletes a file",
                |_, state: &State| matches!(state.collector, Collector::Done(1..)),
            )),
        }
        properties
    }
}

/// Visits every state of `world`.
fn check(world: World) -> impl stateright::Checker<World> {
    let bounds = format!("{world:?}");
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let checker = world.checker().threads(threads).spawn_bfs().join();
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker
}

/// The bounds of the unit tests: two writers, and four commits after the creation.
const SMALL: World = World {
    writers: 2,
    commits: 4,
    opens: 2,
    faults: 0,
    settles: 1,
    also: Also::Nothing,
};

#[test]
fn step_with_every_order_of_resumes_keeps_the_invariants() {
    //* Given
    // Nothing fails here, so nothing counts after a lost reply. The next test has that.
    let world = World { opens: 3, ..SMALL };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_no_discovery(COUNTS_AFTER_LOST_REPLY);
    assert_every_property_but(&checker, &[COUNTS_AFTER_LOST_REPLY]);
}

#[test]
fn step_with_every_order_of_a_failed_request_keeps_the_invariants() {
    //* Given
    // Two writers in all, so there is one resume below the head and no undo of an undo.
    let world = World { faults: 1, ..SMALL };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_no_discovery(UNDOES_UNDO);
    assert_every_property_but(&checker, &[UNDOES_UNDO]);
}

#[test]
#[ignore = "large bound"]
fn step_with_every_order_of_resumes_and_a_failed_request_keeps_the_invariants() {
    //* Given
    let world = World {
        opens: 3,
        faults: 1,
        ..SMALL
    };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_properties();
}

#[test]
#[ignore = "large bound"]
fn step_with_every_order_of_two_failed_requests_keeps_the_invariants() {
    //* Given
    let world = World { faults: 2, ..SMALL };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_no_discovery(UNDOES_UNDO);
    assert_every_property_but(&checker, &[UNDOES_UNDO]);
}

/// Why a writer lists after a publish that was confirmed: its number can be free because it was
/// retired.
#[test]
fn step_with_a_retired_entry_counts_only_the_highest() {
    //* Given
    let world = World {
        commits: 3,
        faults: 1,
        settles: 0,
        also: Also::Retires,
        ..SMALL
    };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_properties();
}

#[test]
#[ignore = "large bound"]
fn step_with_a_retired_entry_and_more_writers_counts_only_the_highest() {
    //* Given
    let world = World {
        commits: 3,
        opens: 3,
        faults: 1,
        also: Also::Retires,
        ..SMALL
    };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_properties();
}

/// What a later collector rests on: a file that was stored when the files were listed is named by
/// the commit after the head that was read then, or by none.
#[test]
fn step_with_a_collector_that_waits_one_commit_keeps_named_files() {
    //* Given
    let world = World {
        commits: 2,
        faults: 1,
        settles: 0,
        also: Also::CollectsAfter(1),
        ..SMALL
    };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_properties();
}

#[test]
#[ignore = "large bound"]
fn step_with_a_collector_and_more_writers_keeps_named_files() {
    //* Given
    let world = World {
        commits: 3,
        opens: 3,
        faults: 1,
        settles: 0,
        also: Also::CollectsAfter(1),
        ..SMALL
    };

    //* When
    let checker = check(world);

    //* Then
    checker.assert_properties();
}

#[test]
fn counterexample_with_a_collector_that_does_not_wait_is_found() {
    //* Given
    let world = World {
        commits: 2,
        settles: 0,
        also: Also::CollectsAfter(0),
        ..SMALL
    };

    //* When
    let checker = check(world);

    //* Then
    let trace = checker.assert_any_discovery(FILES_EXIST).into_actions();
    println!("without waiting, not \"{FILES_EXIST}\": {trace:?}");
}

/// Asserts every property, without the scenarios that the bounds of a check leave out.
fn assert_every_property_but(checker: &impl stateright::Checker<World>, left_out: &[&str]) {
    for property in checker.model().properties() {
        if !left_out.contains(&property.name) {
            match property.expectation {
                Expectation::Always => checker.assert_no_discovery(property.name),
                _ => drop(checker.assert_any_discovery(property.name)),
            }
        }
    }
}
