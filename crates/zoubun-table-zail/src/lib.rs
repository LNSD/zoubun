//! **ZAIL**, the Z-set Append-only Immutable Log: a table that keeps every change of a stream, in
//! files that are never rewritten.
//!
//! # Weighted rows
//!
//! A table is a Z-set: a collection in which every row has a signed multiplicity. Each stored row
//! ends in the column [`_weight`](zoubun_schema::weight), and what the table holds is the sum of the
//! weights per distinct row.
//!
//! | Stored rows | Meaning |
//! |---|---|
//! | `(bob, 2, +1)` | The row is inserted. |
//! | `(bob, 2, +1)` twice, or `(bob, 2, +2)` | The row is there two times: a duplicate is not an error. |
//! | `(bob, 2, +1)`, later `(bob, 2, -1)` | The row was retracted. Its sum is 0, so it is not in the table. |
//!
//! A retraction is one more row, so withdrawing a block that its chain replaced appends a file and
//! touches none. This crate stores and returns the rows as they were appended. Summing them is left
//! to the reader.
//!
//! # The log
//!
//! A table is one group of the [filesystem](zoubun_file_store). Its files are Parquet, and its
//! entries are JSON, numbered from 1. Entry 1 [creates](entry::Creation) the table. Every later one
//! is a [commit](entry::Commit): it names files, and the stream [boundaries](entry::Boundary) at
//! which it starts and ends. A commit starts where the one before it ends, so the log is one
//! unbroken read of the stream. A file that no commit names is not part of the table.
//!
//! # Writing
//!
//! [`create`] or [`open`] a table, choose the commit to go on from with [`Opened::resume_at`], and
//! [`append`](Appender::append) to it. A producer that restarts can seldom go on from the last
//! commit, because what it needs to withdraw that commit's rows was lost with it. It resumes at a
//! commit that its source reports as settled. The table then appends one **undo commit**, which
//! negates everything after that commit, and the producer reads the stream again from there.
//!
//! Any number of writers may try. Of two that write the same number, one commit counts, and the
//! other writer gets [`CommitError::Conflict`]. So does a writer whose commit was stored, if another
//! went on from it before the first could confirm it. That commit counts. In both cases the writer
//! must open the table again and go on from its new end, and never just send the rows again.
//!
//! # Reading
//!
//! [`Table`] reads the log without writing. Version *N* is the files of the commits up to *N*.
//!
//! # What the store must provide
//!
//! Conditional writes: a store that answers that it has none is refused. The other needs are those
//! of the [filesystem](zoubun_file_store). Two kinds of leftover are never removed here: files of
//! attempts that failed or lost, and unfinished uploads, which need a lifecycle rule of the bucket.
//!
//! # Limits
//!
//! - Opening a table lists and reads every entry of it.
//! - Resuming before the last commit rewrites what follows: one retraction of it, and one more
//!   insertion when the producer reads it again. A reader at the head sees the table roll back until
//!   the producer has caught up.
//! - No operation is atomic across two tables.

mod appender;
pub mod entry;
pub mod file;
pub mod invariants;
mod log;
pub mod protocol;
mod schema;
mod storage;
mod table;
#[cfg(test)]
mod tests;

// The number of an entry, which most of this API takes or returns.
pub use zoubun_file_store::meta::Seq;

pub use self::{
    appender::{
        AppendError,
        Appender,
        Batch,
        CommitError,
        Committed,
        CreateError,
        IdSource,
        NegateError,
        Opened,
        ResumeError,
        StorageError,
        WriterSetup,
        create,
        open,
    },
    log::{
        Log,
        LogError,
        ResumeRangeError,
    },
    protocol::Settled,
    schema::{
        DecodeSchemaError,
        SchemaError,
        TableDeclaration,
    },
    storage::{
        DeclarationError,
        OpenError,
        Storage,
    },
    table::{
        FileRef,
        ReadError,
        Table,
    },
};
