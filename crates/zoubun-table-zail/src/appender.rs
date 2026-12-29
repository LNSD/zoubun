//! Writing a table. Every decision about a commit is the [protocol](crate::protocol)'s; this module
//! performs what it asks for on the filesystem.

use std::convert::Infallible;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::TryStreamExt as _;
use zoubun_file_store::{
    FileId,
    data::{
        self,
        Writer,
    },
    meta::{
        EntryError,
        ListError,
        PublishError,
        Seq,
    },
};
use zoubun_schema::weighted::{
    NegateWeightError,
    negate_weight,
};

use crate::{
    entry::{
        Boundary,
        Creation,
        Entry,
        FIRST,
        FileRecord,
        Source,
        WriterId,
    },
    file::{
        FileOptions,
        FileWriter,
        ReadFileError,
        RowsError,
        WRITE_ROWS,
        WriteFileError,
        check_rows,
    },
    log::{
        Log,
        ResumeRangeError,
    },
    protocol::{
        Action,
        Committer,
        CreateAction,
        CreateEvent,
        CreateFailure,
        Creator,
        Event,
        Failure,
        Refusal,
        Request,
        Settled,
    },
    schema::{
        SchemaError,
        TableDeclaration,
    },
    storage::{
        OpenError,
        Storage,
        check_declaration,
    },
};

/// Where the IDs of new files come from.
///
/// The crate reads no clock and draws no random number itself. Two files must never get the same
/// ID, in this process or any other: the second would replace the first.
pub trait IdSource: std::fmt::Debug + Send {
    /// The time now, in milliseconds since the Unix epoch
    fn unix_millis(&mut self) -> u64;

    /// Bytes that were never returned before
    fn random(&mut self) -> [u8; 10];
}

/// What tells one writer from another, and how it writes files.
#[derive(Debug)]
pub struct WriterSetup {
    /// 128 random bits, new for each writer
    pub id: WriterId,
    /// The IDs of its files
    pub ids: Box<dyn IdSource>,
    /// The sizes of its files
    pub options: FileOptions,
}

/// Creates the table, or opens it if it was created with the same declaration.
///
/// Any number of callers may create one table at the same time. All that declare the same get it.
///
/// # Errors
///
/// See [`CreateError`]. After [`Unresolved`](CreateError::Unresolved) the table may exist.
pub async fn create(
    storage: Storage,
    setup: WriterSetup,
    table: TableDeclaration,
    source: Source,
    start: Boundary,
) -> Result<Opened, CreateError> {
    table.validate().map_err(CreateError::Table)?;
    let creation = Creation {
        table,
        source,
        end: start,
    };
    let mut creator = Creator::new(Entry::Create(creation.clone()).encode());
    let mut event = CreateEvent::Create;
    let mut cause = None;
    loop {
        event = match creator.step(event) {
            CreateAction::Publish(content) => match storage.catalog.publish(FIRST, content).await {
                Ok(()) => CreateEvent::Published,
                Err(err) => {
                    let outcome = match &err {
                        PublishError::Taken(_) | PublishError::Indeterminate(_) => {
                            CreateEvent::PublishUnclear
                        }
                        PublishError::Unsupported(_) => CreateEvent::Unsupported,
                    };
                    cause = Some(StorageError::Publish(err));
                    outcome
                }
            },
            CreateAction::ReadBack => match storage.catalog.entry(FIRST).await {
                Ok(_) => CreateEvent::Found,
                Err(EntryError::NotFound(_)) => CreateEvent::Absent,
                Err(err @ EntryError::Failed(_)) => {
                    cause = Some(StorageError::Read(err));
                    CreateEvent::Unanswered
                }
            },
            CreateAction::Open => break,
            CreateAction::Fail(CreateFailure::Unsupported) => {
                return Err(CreateError::Unsupported(cause));
            }
            CreateAction::Fail(CreateFailure::Unresolved) => {
                return Err(CreateError::Unresolved(cause));
            }
        };
    }
    let log = storage.read_log().await.map_err(CreateError::Open)?;
    let Creation { table, source, end } = &creation;
    check_declaration(log.creation(), table, source, Some(end))
        .map_err(|err| CreateError::Open(OpenError::Declaration(err)))?;
    Ok(Opened::new(storage, setup, log))
}

/// Errors returned by [`create`].
#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    /// The declaration is not valid. Nothing was written.
    #[error("The declared table is not valid")]
    Table(#[source] SchemaError),

    /// The store cannot decide between two creators. Nothing was written.
    #[error("ZAIL needs conditional writes, and the store has none")]
    Unsupported(#[source] Option<StorageError>),

    /// It is not known whether the first entry was written
    ///
    /// It may exist or still appear. Safe to retry with the same declaration.
    #[error("It is unknown whether the table was created")]
    Unresolved(#[source] Option<StorageError>),

    /// The table exists and cannot be opened, or is another one
    #[error("Failed to open the table")]
    Open(#[source] OpenError),
}

/// Opens a table to write to it. Reads the whole log and no file.
///
/// # Errors
///
/// See [`OpenError`].
pub async fn open(
    storage: Storage,
    setup: WriterSetup,
    table: &TableDeclaration,
    source: &Source,
) -> Result<Opened, OpenError> {
    let log = storage.read_log().await?;
    check_declaration(log.creation(), table, source, None).map_err(OpenError::Declaration)?;
    // The entry exists, so a store with conditional writes changes nothing and answers `Taken`. The
    // other failures say nothing about what the store can do, and the first commit will meet them.
    let first = Entry::Create(log.creation().clone()).encode();
    if let Err(err @ PublishError::Unsupported(_)) = storage.catalog.publish(FIRST, first).await {
        return Err(OpenError::Unsupported(err));
    }
    Ok(Opened::new(storage, setup, log))
}

/// A table that was opened to write, before it is known from where.
#[derive(Debug)]
pub struct Opened {
    storage: Storage,
    setup: WriterSetup,
    log: Log,
    candidates: Vec<(Seq, Boundary, Option<u64>)>,
}

impl Opened {
    fn new(storage: Storage, setup: WriterSetup, log: Log) -> Self {
        let tip = log.tip();
        let candidates = (tip.settled.get()..=tip.seq.get()).filter_map(|seq| {
            let seq = Seq::new(seq);
            let (end, cut) = log.end(seq)?;
            Some((seq, end.clone(), cut))
        });
        Self {
            candidates: candidates.collect(),
            storage,
            setup,
            log,
        }
    }

    /// The last entry.
    pub fn head(&self) -> Seq {
        self.log.tip().seq
    }

    /// The last entry that the producer has reported settled.
    pub fn settled(&self) -> Seq {
        self.log.tip().settled
    }

    /// The entries that the writer can resume at: number, end and cut, from the settled one to the
    /// head.
    pub fn candidates(&self) -> &[(Seq, Boundary, Option<u64>)] {
        &self.candidates
    }

    /// Takes the table back to the entry `seq`, and goes on from its end.
    ///
    /// At the head this writes nothing. Before it, it appends one commit that negates everything
    /// after `seq`.
    ///
    /// # Errors
    ///
    /// See [`ResumeError`]. The table must be opened again, and may have been taken back.
    pub async fn resume_at(self, seq: Seq) -> Result<Appender, ResumeError> {
        let undo = self.log.undo_to(seq).map_err(ResumeError::Range)?;
        let creation = self.log.creation();
        let mut appender = Appender {
            storage: self.storage,
            committer: Committer::new(self.setup.id, self.log.tip().clone()),
            setup: self.setup,
            table: creation.table.clone(),
        };
        if let Some(undo) = undo {
            let rows = Negated {
                files: undo.files.clone(),
                storage: appender.storage.clone(),
                schema: SchemaRef::clone(&appender.table.schema),
            };
            let undone = appender.commit(Event::Undo(undo), &rows).await;
            undone.map_err(|stopped| match stopped {
                Stopped::Commit(err) => ResumeError::Commit(err),
                Stopped::Refused(refusal) => ResumeError::Refused(refusal),
                Stopped::Rows(err) => ResumeError::Rows(err),
            })?;
        }
        Ok(appender)
    }
}

/// Errors returned by [`Opened::resume_at`].
#[derive(Debug, thiserror::Error)]
pub enum ResumeError {
    /// The entry does not exist, or later ones are settled
    #[error("The table cannot be resumed there")]
    Range(#[source] ResumeRangeError),

    /// The rows to negate could not be read
    #[error("Failed to negate the commits after the resume point")]
    Rows(#[source] NegateError),

    /// The undo commit was refused
    #[error("The undo commit was refused")]
    Refused(#[source] Refusal),

    /// The undo commit does not count, or may not
    #[error("Failed to commit the undo")]
    Commit(#[source] CommitError),
}

/// Changes to append: a part of the stream, from one boundary to another.
#[derive(Debug, Clone)]
pub struct Batch {
    /// Where the part starts: the [`end`](Appender::end) of the appender
    pub start: Boundary,
    /// Where it ends
    pub end: Boundary,
    /// Recorded with the end, and returned with it by [`Opened::candidates`]
    pub cut: Option<u64>,
    /// The rows, with the schema of the table. May be empty, which only moves the boundary.
    pub rows: Vec<RecordBatch>,
    /// What the producer learned about commits before
    pub settled: Settled,
}

/// A commit that counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Committed {
    /// Its number
    pub seq: Seq,
}

/// Appends commits to a table. Obtained from [`Opened::resume_at`].
#[derive(Debug)]
pub struct Appender {
    storage: Storage,
    setup: WriterSetup,
    table: TableDeclaration,
    committer: Committer,
}

impl Appender {
    /// Where the next batch must start.
    pub fn end(&self) -> &Boundary {
        &self.committer.tip().end
    }

    /// Appends `batch` as one commit. Every row of it becomes visible, or none.
    ///
    /// If the future is dropped, it is unknown whether the batch was committed. The next call then
    /// returns [`CommitError::Ended`], unless nothing had been published.
    ///
    /// # Errors
    ///
    /// After [`Refused`](AppendError::Refused), [`Rows`](AppendError::Rows) and
    /// [`CommitError::File`] nothing was committed and the appender can be used again. After every
    /// other error it has ended, and the table must be opened again.
    pub async fn append(&mut self, batch: Batch) -> Result<Committed, AppendError> {
        for rows in &batch.rows {
            check_rows(&self.table.schema, rows).map_err(AppendError::Rows)?;
        }
        let request = Request {
            start: batch.start,
            end: batch.end,
            cut: batch.cut,
            settled: batch.settled,
            rows: batch.rows.iter().map(|rows| rows.num_rows() as u64).sum(),
        };
        let rows = Given {
            batches: batch.rows,
            file_size: self.setup.options.file_size.get(),
        };
        let committed = self.commit(Event::Append(request), &rows).await;
        committed.map_err(|stopped| match stopped {
            Stopped::Commit(err) => AppendError::Commit(err),
            Stopped::Refused(refusal) => AppendError::Refused(refusal),
            Stopped::Rows(never) => match never {},
        })
    }

    /// Performs one commit: every action that the protocol asks for, until it ends.
    async fn commit<R: Rows>(
        &mut self,
        event: Event,
        rows: &R,
    ) -> Result<Committed, Stopped<R::Error>> {
        let mut event = event;
        let mut cause = None;
        loop {
            event = match self.committer.step(event) {
                Action::Name => {
                    let ids = &mut self.setup.ids;
                    Event::Named(FileId::new(ids.unix_millis(), ids.random()))
                }
                Action::Store { file, from_row } => {
                    match self.store(file, from_row, rows).await {
                        Ok(record) => Event::Stored(record),
                        // Not reported to the protocol, here and below: no entry was written, and it
                        // lets the next request replace one whose files are not all stored.
                        Err(StoreError::Rows(err)) => return Err(Stopped::Rows(err)),
                        Err(StoreError::File(err)) => {
                            let outcome = match &err {
                                WriteFileError::Close(data::CreateError::Unsupported(_)) => {
                                    Event::Unsupported
                                }
                                WriteFileError::Store(_) | WriteFileError::Close(_) => {
                                    Event::StoreFailed
                                }
                                // Not the store's failure, so another upload would fail as well.
                                WriteFileError::Table(_)
                                | WriteFileError::Rows(_)
                                | WriteFileError::Encode(_)
                                | WriteFileError::Ended => {
                                    let cause = Some(StorageError::File(err));
                                    return Err(Stopped::Commit(CommitError::File(cause)));
                                }
                            };
                            cause = Some(StorageError::File(err));
                            outcome
                        }
                    }
                }
                Action::Publish { seq, content } => {
                    match self.storage.catalog.publish(seq, content).await {
                        Ok(()) => Event::Published,
                        Err(err) => {
                            let outcome = match &err {
                                PublishError::Taken(_) | PublishError::Indeterminate(_) => {
                                    Event::PublishUnclear
                                }
                                PublishError::Unsupported(_) => Event::Unsupported,
                            };
                            cause = Some(StorageError::Publish(err));
                            outcome
                        }
                    }
                }
                Action::ReadBack(seq) => match self.storage.catalog.entry(seq).await {
                    Ok(content) => Event::ReadBack(Some(content)),
                    Err(EntryError::NotFound(_)) => Event::ReadBack(None),
                    Err(err @ EntryError::Failed(_)) => {
                        cause = Some(StorageError::Read(err));
                        Event::Unanswered
                    }
                },
                Action::ListAbove(seq) => {
                    match self.storage.catalog.seqs_after(seq).try_collect().await {
                        Ok(above) => Event::Listed(above),
                        Err(err) => {
                            cause = Some(StorageError::List(err));
                            Event::Unanswered
                        }
                    }
                }
                Action::Done(seq) => return Ok(Committed { seq }),
                Action::Refuse(refusal) => return Err(Stopped::Refused(refusal)),
                Action::Fail(failure) => {
                    return Err(Stopped::Commit(match failure {
                        Failure::Conflict(seq) => CommitError::Conflict { seq },
                        Failure::Upload => CommitError::File(cause),
                        Failure::Unsupported => CommitError::Unsupported(cause),
                        Failure::Unresolved(seq) => CommitError::Unresolved { seq, source: cause },
                        Failure::Ended => CommitError::Ended,
                    }));
                }
            };
        }
    }

    /// Writes one file with the rows from `from_row` on.
    // Mutable although nothing changes: an `IdSource` is not `Sync`, so a shared borrow across the
    // awaits would keep an append from moving between threads.
    async fn store<R: Rows>(
        &mut self,
        file: FileId,
        from_row: u64,
        rows: &R,
    ) -> Result<FileRecord, StoreError<R::Error>> {
        let sink = self.storage.files.writer(file);
        let mut writer = FileWriter::create(file, sink, &self.table, self.setup.options)
            .map_err(StoreError::File)?;
        if let Err(err) = rows.fill(from_row, &mut writer).await {
            writer.abort().await;
            return Err(err);
        }
        let closed = writer.close().await.map_err(StoreError::File)?;
        Ok(closed.record)
    }
}

/// Errors returned by [`Appender::append`].
#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    /// A row does not belong in the table. Nothing was written.
    #[error("The batch holds rows that the table cannot store")]
    Rows(#[source] RowsError),

    /// The batch does not follow the last commit. Nothing was written.
    #[error("The batch does not follow the last commit")]
    Refused(#[source] Refusal),

    /// The commit does not count, or may not
    #[error("Failed to commit the batch")]
    Commit(#[source] CommitError),
}

/// Why a commit did not succeed.
#[derive(Debug, thiserror::Error)]
pub enum CommitError {
    /// Another writer committed. This commit may count
    ///
    /// It does not if the other writer took its number. It does if the other writer went on from it
    /// before this one could confirm it, and then readers see its rows.
    ///
    /// Open the table again and read the stream on from its new end, which is right in both cases.
    /// Sending the same rows again at that end can store them twice.
    #[error(
        "Another writer holds entry {seq} or a later one, so this commit may count: \
         open the table again and go on from its end"
    )]
    Conflict {
        /// The number that this commit was to have
        seq: Seq,
    },

    /// A file could not be stored, each time under another ID
    ///
    /// Nothing was committed.
    #[error("Failed to store a file of the commit")]
    File(#[source] Option<StorageError>),

    /// The store cannot decide between two writers. Nothing was committed.
    #[error("ZAIL needs conditional writes, and the store has none")]
    Unsupported(#[source] Option<StorageError>),

    /// It is not known whether the commit counts
    ///
    /// The entry may exist or still appear. Open the table again to find out.
    #[error("It is unknown whether commit {seq} was written")]
    Unresolved {
        /// The number of the commit
        seq: Seq,
        /// The last failure
        source: Option<StorageError>,
    },

    /// An earlier call failed or was cancelled, and the log may have gone on
    ///
    /// Open the table again.
    #[error("The appender has ended")]
    Ended,
}

/// The request that failed.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// The upload of a file
    #[error("Failed to write a file")]
    File(#[source] WriteFileError),

    /// The write of an entry
    #[error("Failed to publish the entry")]
    Publish(#[source] PublishError),

    /// The read that finds out who wrote an entry
    #[error("Failed to read the entry back")]
    Read(#[source] EntryError),

    /// The listing that finds out whether a later entry exists
    #[error("Failed to list the entries after the commit")]
    List(#[source] ListError),
}

/// The rows of one commit, which can be read again from the start of any file.
trait Rows {
    /// Why the rows cannot be read.
    type Error;

    /// Writes the rows from `from_row` on until the file is full or none are left.
    async fn fill(
        &self,
        from_row: u64,
        writer: &mut FileWriter<Writer>,
    ) -> Result<(), StoreError<Self::Error>>;
}

/// The rows of a batch.
struct Given {
    batches: Vec<RecordBatch>,
    file_size: u64,
}

impl Rows for Given {
    type Error = Infallible;

    async fn fill(
        &self,
        from_row: u64,
        writer: &mut FileWriter<Writer>,
    ) -> Result<(), StoreError<Infallible>> {
        let mut skip = from_row;
        for batch in &self.batches {
            let rows = batch.num_rows() as u64;
            // At most `rows`, which came from a `usize`.
            let mut start = skip.min(rows) as usize;
            skip -= start as u64;
            while start < batch.num_rows() {
                let part = batch.slice(start, WRITE_ROWS.min(batch.num_rows() - start));
                writer.write(&part).await.map_err(StoreError::File)?;
                start += part.num_rows();
                if writer.size() >= self.file_size {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

/// The rows of earlier files with their weights negated. Each file becomes one file.
struct Negated {
    files: Vec<FileRecord>,
    storage: Storage,
    schema: SchemaRef,
}

impl Rows for Negated {
    type Error = NegateError;

    async fn fill(
        &self,
        from_row: u64,
        writer: &mut FileWriter<Writer>,
    ) -> Result<(), StoreError<NegateError>> {
        let mut before = 0;
        // Every file before this one was negated whole, so the row is the first one of a file.
        let source = self.files.iter().find(|record| {
            let found = before == from_row && record.rows > 0;
            before += record.rows;
            found
        });
        let Some(record) = source else {
            return Ok(());
        };
        let reader = self.storage.reader(record, SchemaRef::clone(&self.schema));
        let mut batches = std::pin::pin!(reader.into_batches());
        while let Some(batch) = batches
            .try_next()
            .await
            .map_err(|err| StoreError::Rows(NegateError::Read(err)))?
        {
            let negated =
                negate_weight(&batch).map_err(|err| StoreError::Rows(NegateError::Weight(err)))?;
            writer.write(&negated).await.map_err(StoreError::File)?;
        }
        Ok(())
    }
}

/// Why the rows of earlier commits cannot be negated.
#[derive(Debug, thiserror::Error)]
pub enum NegateError {
    /// A file of one of the commits cannot be read
    #[error("Failed to read a file of an undone commit")]
    Read(#[source] ReadFileError),

    /// A stored weight has no opposite, which no table should hold
    #[error("Failed to negate the weights of a file")]
    Weight(#[source] NegateWeightError),
}

/// Why a file was not stored.
enum StoreError<E> {
    File(WriteFileError),
    Rows(E),
}

/// Why a commit ended.
enum Stopped<E> {
    Commit(CommitError),
    Refused(Refusal),
    Rows(E),
}
