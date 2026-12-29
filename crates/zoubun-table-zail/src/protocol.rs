//! The protocols of a writer, as state machines that ask for one thing at a time.
//!
//! [`Creator`] publishes the first entry of a table. [`Committer`] decides which files a commit
//! names, which number it takes, and whether it counts. Neither does I/O: the caller performs each
//! action and reports what came of it as an event.
//!
//! Two rules carry the safety. A file is uploaded once, under an ID of its own, and is named only by
//! the commit that follows the head known at that time, so a file of a lost attempt is never named.
//! And after a write whose result is unknown, the entry is read before it is written again, so a
//! writer never takes its own commit for another's.

use bytes::Bytes;
use zoubun_file_store::{
    FileId,
    meta::Seq,
};

use crate::{
    entry::{
        Boundary,
        Commit,
        Entry,
        FileRecord,
        Tip,
        Undone,
        WriterId,
    },
    invariants,
};

/// How often one request is repeated after its first failure.
pub const MAX_RETRIES: u32 = 5;

/// The state of one creation of a table. Several can run at the same time.
///
/// It ends when an entry 1 exists. Whose it is does not matter here: the caller opens the table and
/// compares what it declares.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Creator {
    content: Bytes,
    repeats: Repeats,
    phase: CreatePhase,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum CreatePhase {
    Idle,
    /// Waits for the outcome of a publish.
    Publishing,
    /// Waits to learn whether the entry exists, after a publish that did not succeed for certain.
    ReadingBack,
    Ended,
}

/// What happened to a creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CreateEvent {
    /// Create the table.
    Create,
    /// The entry was written.
    Published,
    /// The entry was there before, or may or may not have been written.
    PublishUnclear,
    /// The store has no conditional writes.
    Unsupported,
    /// The entry exists.
    Found,
    /// The entry does not exist.
    Absent,
    /// The read failed.
    Unanswered,
}

/// What a creation wants next. The last two end it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CreateAction {
    /// Claim entry 1 with this content.
    Publish(Bytes),
    /// Find out whether entry 1 exists.
    ReadBack,
    /// Open the table: it exists.
    Open,
    /// The table was not created, or it is not known whether it was.
    Fail(CreateFailure),
}

/// Why a creation ended without a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CreateFailure {
    /// The store has no conditional writes.
    Unsupported,
    /// The entry may still appear.
    Unresolved,
}

impl Creator {
    /// A creation that publishes `content` as the first entry.
    pub fn new(content: Bytes) -> Self {
        Self {
            content,
            repeats: Repeats::default(),
            phase: CreatePhase::Idle,
        }
    }

    /// Takes one event and says what the creation wants next.
    ///
    /// An answer to a question that was not asked ends it as unresolved.
    pub fn step(&mut self, event: CreateEvent) -> CreateAction {
        // The creation has ended from here on, unless a branch says how it goes on.
        match (
            std::mem::replace(&mut self.phase, CreatePhase::Ended),
            event,
        ) {
            (CreatePhase::Idle, CreateEvent::Create) => self.publish(),
            (CreatePhase::Publishing, CreateEvent::Published)
            | (CreatePhase::ReadingBack, CreateEvent::Found) => CreateAction::Open,
            (CreatePhase::Publishing, CreateEvent::PublishUnclear) => self.read_back(),
            (CreatePhase::Publishing, CreateEvent::Unsupported) => {
                CreateAction::Fail(CreateFailure::Unsupported)
            }
            (CreatePhase::ReadingBack, CreateEvent::Absent) if self.repeats.publish_again() => {
                self.publish()
            }
            (CreatePhase::ReadingBack, CreateEvent::Unanswered) if self.repeats.ask_again() => {
                self.read_back()
            }
            // Every event by name, so that a new one does not compile until it is handled above.
            (
                _,
                CreateEvent::Create
                | CreateEvent::Published
                | CreateEvent::PublishUnclear
                | CreateEvent::Unsupported
                | CreateEvent::Found
                | CreateEvent::Absent
                | CreateEvent::Unanswered,
            ) => CreateAction::Fail(CreateFailure::Unresolved),
        }
    }

    fn publish(&mut self) -> CreateAction {
        self.phase = CreatePhase::Publishing;
        CreateAction::Publish(self.content.clone())
    }

    fn read_back(&mut self) -> CreateAction {
        self.phase = CreatePhase::ReadingBack;
        CreateAction::ReadBack
    }
}

/// The state of one writer, from the moment it knows the head of the log.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Committer {
    writer: WriterId,
    tip: Tip,
    phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Phase {
    Idle,
    /// Waits for the ID of the next file.
    Naming(Draft),
    /// Waits for the upload of a file.
    Storing(Draft, FileId),
    /// Waits for the outcome of a publish.
    Publishing(Attempt),
    /// Waits for the content of the entry, after a publish that did not succeed for certain.
    ReadingBack(Attempt),
    /// Waits for the entries above the one written.
    Listing(Attempt),
    /// The log went on without this writer, or may have.
    Ended,
}

/// A commit whose files are not all stored.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Draft {
    end: Boundary,
    cut: Option<u64>,
    settled: Seq,
    undoes: Option<Undone>,
    /// How many rows the commit has to store.
    rows: u64,
    stored: Vec<StoredFile>,
    /// Failed uploads of the current file.
    failures: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct StoredFile {
    record: FileRecord,
    /// The head that was known when the file was named.
    head: Seq,
}

/// A commit whose content is fixed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Attempt {
    /// The tip of the log if the commit counts.
    tip: Tip,
    content: Bytes,
    repeats: Repeats,
}

/// How often the requests around one entry were repeated.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
struct Repeats {
    /// Publishes that turned out to have written nothing.
    lost: u32,
    /// Failed reads or listings, since the last one that was answered.
    unanswered: u32,
}

impl Repeats {
    /// Whether the entry, which was read and is absent, may be published again. Counts it.
    fn publish_again(&mut self) -> bool {
        self.unanswered = 0;
        self.lost += 1;
        self.lost <= MAX_RETRIES
    }

    /// Whether a read or a listing that failed may be sent again. Counts it.
    fn ask_again(&mut self) -> bool {
        self.unanswered += 1;
        self.unanswered <= MAX_RETRIES
    }

    fn answered(&mut self) {
        self.unanswered = 0;
    }
}

/// What happened: the caller wants a commit, or an action was performed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Event {
    /// Commit a batch.
    Append(Request),
    /// Commit the negation of the last commits.
    Undo(Undo),
    /// An ID that no file has had.
    Named(FileId),
    /// The file is stored whole.
    Stored(FileRecord),
    /// The file may or may not exist.
    StoreFailed,
    /// The entry was written.
    Published,
    /// The entry was there before, or may or may not have been written.
    PublishUnclear,
    /// The store has no conditional writes.
    Unsupported,
    /// The content of the entry, or `None` if there is none.
    ReadBack(Option<Bytes>),
    /// The entries above the one asked for.
    Listed(Vec<Seq>),
    /// A read or a listing failed.
    Unanswered,
}

/// What the writer wants next. The last three end the commit.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Action {
    /// Make an ID for a file.
    Name,
    /// Upload the rows from `from_row` on, or as many of them as fit in one file.
    Store {
        /// The ID of the file
        file: FileId,
        /// How many rows of the commit are stored already
        from_row: u64,
    },
    /// Claim `seq` with `content`.
    Publish {
        /// The number of the entry
        seq: Seq,
        /// Its content
        content: Bytes,
    },
    /// Read the entry with this number.
    ReadBack(Seq),
    /// List the entries above this number.
    ListAbove(Seq),
    /// The commit counts.
    Done(Seq),
    /// The request was not valid. Nothing was written.
    Refuse(Refusal),
    /// The commit does not count, or it is not known whether it does.
    Fail(Failure),
}

/// The part of a batch that the protocol looks at.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Request {
    /// Where the batch starts
    pub start: Boundary,
    /// Where it ends
    pub end: Boundary,
    /// Recorded with the end
    pub cut: Option<u64>,
    /// What the producer reports about earlier commits
    pub settled: Settled,
    /// How many rows it has
    pub rows: u64,
}

/// Which commits can no longer be withdrawn, as far as the producer knows from its source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Settled {
    /// The same as before
    Keep,
    /// Every one up to this entry
    Through(Seq),
    /// Every one, including the one that says so
    ThisCommit,
}

/// The commit that takes the table back to an earlier entry.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Undo {
    /// Where that entry ends
    pub end: Boundary,
    /// The commits after it
    pub undoes: Undone,
    /// Their files, in the order in which they are negated
    pub files: Vec<FileRecord>,
}

/// Why a commit ended without being known to count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Failure {
    /// Another writer holds the number, or a higher one. With a higher one, the commit may be in the
    /// log and count.
    Conflict(Seq),
    /// A file could not be stored. The writer can go on.
    Upload,
    /// The store has no conditional writes.
    Unsupported,
    /// The entry with this number may have been written, or may still appear.
    Unresolved(Seq),
    /// The writer had ended before.
    Ended,
}

impl Committer {
    /// A writer that knows the log up to `tip`.
    pub fn new(writer: WriterId, tip: Tip) -> Self {
        Self {
            writer,
            tip,
            phase: Phase::Idle,
        }
    }

    /// The last entry that is known to count.
    pub fn tip(&self) -> &Tip {
        &self.tip
    }

    /// Takes one event and says what the writer wants next.
    ///
    /// A request that arrives while files are being stored replaces the one before it: no entry was
    /// written, and its files are never named. One that arrives later ends the writer, because
    /// nobody learned whether the entry was written. So does an answer to a question that was not
    /// asked.
    pub fn step(&mut self, event: Event) -> Action {
        // The writer has ended from here on, unless a branch says how it goes on.
        match (std::mem::replace(&mut self.phase, Phase::Ended), event) {
            (Phase::Idle | Phase::Naming(_) | Phase::Storing(..), Event::Append(request)) => {
                match self.draft(request) {
                    Ok(draft) => self.advance(draft),
                    Err(refusal) => {
                        self.phase = Phase::Idle;
                        Action::Refuse(refusal)
                    }
                }
            }
            (Phase::Idle | Phase::Naming(_) | Phase::Storing(..), Event::Undo(undo)) => self
                .advance(Draft {
                    end: undo.end,
                    cut: None,
                    settled: self.tip.settled,
                    undoes: Some(undo.undoes),
                    rows: undo.files.iter().map(|record| record.rows).sum(),
                    stored: Vec::new(),
                    failures: 0,
                }),
            (Phase::Naming(draft), Event::Named(file)) => {
                let from_row = draft.stored_rows();
                self.phase = Phase::Storing(draft, file);
                Action::Store { file, from_row }
            }
            (Phase::Storing(mut draft, file), Event::Stored(record)) if record.file == file => {
                draft.failures = 0;
                draft.stored.push(StoredFile {
                    record,
                    head: self.tip.seq,
                });
                self.advance(draft)
            }
            (Phase::Storing(mut draft, _), Event::StoreFailed) => {
                if draft.failures == MAX_RETRIES {
                    self.phase = Phase::Idle;
                    return Action::Fail(Failure::Upload);
                }
                draft.failures += 1;
                self.advance(draft)
            }
            (Phase::Storing(..) | Phase::Publishing(_), Event::Unsupported) => {
                Action::Fail(Failure::Unsupported)
            }
            (Phase::Publishing(attempt), Event::Published) => self.list(attempt),
            (Phase::Publishing(attempt), Event::PublishUnclear) => self.read_back(attempt),
            (Phase::ReadingBack(mut attempt), Event::ReadBack(found)) => match found {
                Some(content) if content == attempt.content => {
                    attempt.repeats.answered();
                    self.list(attempt)
                }
                Some(_) => Action::Fail(Failure::Conflict(attempt.tip.seq)),
                None if attempt.repeats.publish_again() => self.publish(attempt),
                None => Action::Fail(Failure::Unresolved(attempt.tip.seq)),
            },
            (Phase::Listing(attempt), Event::Listed(above)) => {
                let seq = attempt.tip.seq;
                if !invariants::is_highest(seq, &above) {
                    return Action::Fail(Failure::Conflict(seq));
                }
                self.tip = attempt.tip;
                self.phase = Phase::Idle;
                Action::Done(seq)
            }
            (Phase::ReadingBack(mut attempt), Event::Unanswered) => {
                if attempt.repeats.ask_again() {
                    self.read_back(attempt)
                } else {
                    Action::Fail(Failure::Unresolved(attempt.tip.seq))
                }
            }
            (Phase::Listing(mut attempt), Event::Unanswered) => {
                if attempt.repeats.ask_again() {
                    self.list(attempt)
                } else {
                    Action::Fail(Failure::Unresolved(attempt.tip.seq))
                }
            }
            // Every event by name, so that a new one does not compile until it is handled above.
            (
                _,
                Event::Append(_)
                | Event::Undo(_)
                | Event::Named(_)
                | Event::Stored(_)
                | Event::StoreFailed
                | Event::Published
                | Event::PublishUnclear
                | Event::Unsupported
                | Event::ReadBack(_)
                | Event::Listed(_)
                | Event::Unanswered,
            ) => Action::Fail(Failure::Ended),
        }
    }

    fn draft(&self, request: Request) -> Result<Draft, Refusal> {
        if request.start != self.tip.end {
            return Err(Refusal::Start {
                start: request.start,
                end: self.tip.end.clone(),
            });
        }
        let settled = match request.settled {
            Settled::Keep => self.tip.settled,
            Settled::ThisCommit => self.tip.next(),
            Settled::Through(seq) if (self.tip.settled..=self.tip.seq).contains(&seq) => seq,
            Settled::Through(seq) => {
                return Err(Refusal::Settled {
                    seq,
                    settled: self.tip.settled,
                    head: self.tip.seq,
                });
            }
        };
        Ok(Draft {
            end: request.end,
            cut: request.cut,
            settled,
            undoes: None,
            rows: request.rows,
            stored: Vec::new(),
            failures: 0,
        })
    }

    /// Asks for the next file, or for the commit once every row is in one.
    fn advance(&mut self, draft: Draft) -> Action {
        if draft.stored_rows() < draft.rows {
            self.phase = Phase::Naming(draft);
            return Action::Name;
        }
        let seq = self.tip.next();
        debug_assert!(
            invariants::follows_known_heads(seq, draft.stored.iter().map(|file| file.head)),
            "a file is named only by the commit after the head its writer knew"
        );
        let commit = Commit {
            writer: self.writer,
            start: self.tip.end.clone(),
            end: draft.end,
            cut: draft.cut,
            settled: draft.settled,
            undoes: draft.undoes,
            files: draft.stored.into_iter().map(|file| file.record).collect(),
        };
        debug_assert!(
            invariants::continues(&self.tip, &commit),
            "a commit starts where the entry before it ends"
        );
        debug_assert!(
            invariants::no_file_named_twice([&commit]),
            "no file is named twice"
        );
        debug_assert!(
            invariants::settled_advances(&self.tip, &commit),
            "what is settled stays settled"
        );
        debug_assert!(
            invariants::undo_spares_settled(&self.tip, &commit),
            "nothing settled is undone"
        );
        self.publish(Attempt {
            tip: self.tip.after(&commit),
            content: Entry::Append(commit).encode(),
            repeats: Repeats::default(),
        })
    }

    fn publish(&mut self, attempt: Attempt) -> Action {
        let action = Action::Publish {
            seq: attempt.tip.seq,
            content: attempt.content.clone(),
        };
        self.phase = Phase::Publishing(attempt);
        action
    }

    fn read_back(&mut self, attempt: Attempt) -> Action {
        let seq = attempt.tip.seq;
        self.phase = Phase::ReadingBack(attempt);
        Action::ReadBack(seq)
    }

    fn list(&mut self, attempt: Attempt) -> Action {
        let seq = attempt.tip.seq;
        self.phase = Phase::Listing(attempt);
        Action::ListAbove(seq)
    }
}

/// Why a batch cannot follow the last commit. Nothing was written, and the writer can go on.
#[derive(Debug, Clone, PartialEq, Eq, Hash, thiserror::Error)]
pub enum Refusal {
    /// The batch starts elsewhere than the last commit ends
    ///
    /// Rows of the stream would be missing, or be there twice.
    #[error("The batch starts at {start}, but the last commit ends at {end}")]
    Start {
        /// Where the batch starts
        start: Boundary,
        /// Where the last commit ends
        end: Boundary,
    },

    /// The batch lowers what is settled, or settles an entry that does not exist
    #[error("Entry {seq} cannot be reported settled: {settled} is settled and {head} is the head")]
    Settled {
        /// The entry that was reported
        seq: Seq,
        /// The last settled entry
        settled: Seq,
        /// The head of the log
        head: Seq,
    },
}

impl Draft {
    fn stored_rows(&self) -> u64 {
        self.stored.iter().map(|file| file.record.rows).sum()
    }
}
