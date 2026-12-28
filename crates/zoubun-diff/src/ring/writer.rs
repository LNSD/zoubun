//! The writing end of a ring.

use std::{
    num::NonZeroUsize,
    sync::Arc,
};

use arrow_array::RecordBatch;
use arrow_schema::{
    DataType,
    SchemaRef,
};
use zoubun_schema::{
    weight,
    weighted,
};

use super::{
    entry::{
        Released,
        Seq,
        Settled,
    },
    link::Link,
    protocol::{
        AppendRefused,
        Length,
        ReplaceRefused,
        Ring,
        Start,
    },
    reader::Reader,
    shared::Shared,
};

/// How a ring is set up.
#[derive(Debug, Clone)]
pub struct Options {
    /// The number of slots. The deepest suffix that can be replaced is one entry shorter.
    pub length: Length,
    /// The columns of the source, without `_weight`.
    pub schema: SchemaRef,
    /// How many readers share the ring.
    pub readers: NonZeroUsize,
}

/// Opens a ring for a source that can replace what it delivered.
///
/// # Errors
///
/// Fails if the rows of the start entry, or the schema, cannot be stored.
pub fn open<L: Link>(
    options: &Options,
    start: Start<L, RecordBatch>,
) -> Result<(Writer<L>, Vec<Reader<L>>), RowsError> {
    let (end, readers) = End::open(options, start)?;
    Ok((Writer(end), readers))
}

/// Opens a ring for a source whose entries are all final on the word of `kind`.
///
/// # Errors
///
/// As [`open`].
pub fn open_finalized<L: Link>(
    options: &Options,
    start: Start<L, RecordBatch>,
    kind: Settled,
) -> Result<(FinalizedWriter<L>, Vec<Reader<L>>), RowsError> {
    let (end, readers) = End::open(options, start)?;
    Ok((FinalizedWriter { end, kind }, readers))
}

/// Rows that a ring does not store
#[derive(Debug, thiserror::Error)]
pub enum RowsError {
    /// The columns are not those the ring was opened with
    ///
    /// A retraction and an insertion with other columns could not cancel each other.
    #[error("the rows do not have the schema of the ring")]
    OtherSchema,

    /// The source has a `_weight` column of its own
    ///
    /// The ring is what gives rows their weight.
    #[error("the source has a column that is named as the weight")]
    Weighted {
        /// The type of that column.
        data_type: DataType,
    },
}

/// The only writer of a ring. Dropping it ends the stream: the readers get what is stored, and then
/// nothing more.
#[derive(Debug)]
pub struct Writer<L: Link>(End<L>);

impl<L: Link> Writer<L> {
    /// Finds the live entry, or the anchor, that `link` follows.
    ///
    /// It waits only when a [`replace`](Parent::replace) was dropped before its end, to finish that
    /// one first.
    ///
    /// # Errors
    ///
    /// Fails when the last reader is gone.
    pub async fn find(&mut self, link: &L) -> Result<Option<Parent<'_, L>>, NoReaders> {
        self.finish_replace().await?;
        let found = self.0.shared.read(|state| state.ring.find(link));
        Ok(found.map(|seq| Parent { writer: self, seq }))
    }

    /// Stores the entry that follows the newest one, and waits while no slot is free.
    ///
    /// When the future is dropped, the entry is stored or it is not, never in part.
    ///
    /// # Errors
    ///
    /// A refused entry is not stored.
    pub async fn append(&mut self, link: L, rows: Option<RecordBatch>) -> Result<(), AppendError> {
        let rows = self.0.weigh(rows).map_err(AppendError::Rows)?;
        self.finish_replace()
            .await
            .map_err(AppendError::NoReaders)?;
        let stored = self.0.write_when(|ring| match ring.append(&link, &rows) {
            Err(AppendRefused::NoRoom) => None,
            result => Some(result),
        });
        let stored = stored.await.map_err(AppendError::NoReaders)?;
        stored.map_err(AppendError::Refused)
    }

    /// Notes that an entry, and all it comes after, is never replaced.
    ///
    /// It takes effect once the entry is stored live and no replacement is under way. Until then
    /// only the newest call counts, so a call replaces one that still waits. For an entry before the
    /// anchor it never takes effect.
    pub fn settle(&mut self, link: L, kind: Settled) {
        let released = Released { link, kind };
        self.0.shared.change(|state| state.ring.settle(released));
    }

    /// The links that a replacement can come after: the live entries, newest first, and then the
    /// anchor.
    pub fn live(&self) -> Live<L> {
        self.0.shared.read(|state| Live {
            revisable: state.ring.revisable().map(|e| e.link().clone()).collect(),
            anchor: state.ring.anchor().released.link.clone(),
        })
    }

    /// Whether every reader is gone, so that nothing written is ever read.
    pub fn is_abandoned(&self) -> bool {
        self.0.shared.read(|state| is_abandoned(&state.ring))
    }

    async fn finish_replace(&mut self) -> Result<(), NoReaders> {
        // One entry per change, so that the readers are woken for each: this one may be what a
        // reader has to read before the next one has room.
        while self.0.shared.read(|state| state.ring.left().len() > 0) {
            let stored = self.0.write_when(|ring| ring.write_left().then_some(()));
            stored.await?;
        }
        Ok(())
    }
}

/// Errors returned by [`Writer::append`].
#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    /// The rows are not rows of this ring
    #[error("the rows cannot be stored")]
    Rows(#[source] RowsError),

    /// The ring did not take the entry
    #[error("the entry cannot be appended")]
    Refused(#[source] AppendRefused),

    /// Nobody would read the entry
    #[error("the entry has no reader")]
    NoReaders(#[source] NoReaders),
}

/// Every reader was dropped, so the stream is over
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("every reader is gone")]
pub struct NoReaders;

/// Where a replacement starts: an entry that was found, and stays there while this exists.
#[derive(Debug)]
pub struct Parent<'w, L: Link> {
    writer: &'w mut Writer<L>,
    seq: Seq,
}

impl<L: Link> Parent<'_, L> {
    /// Whether nothing comes after it, so that there is nothing to replace.
    pub fn is_newest(&self) -> bool {
        let newest = self.writer.0.shared.read(|state| state.ring.newest_seq());
        newest == self.seq
    }

    /// Replaces all that comes after the parent with `entries`, oldest first, and waits while no
    /// slot is free.
    ///
    /// Once taken, the replacement is complete for good: if the future is dropped, the next call of
    /// the writer that waits stores what is left first.
    ///
    /// # Errors
    ///
    /// After a refusal the ring is as it was, and no reader ever learns of it.
    pub async fn replace(self, entries: Vec<(L, Option<RecordBatch>)>) -> Result<(), ReplaceError> {
        let end = &self.writer.0;
        let weighted = entries
            .into_iter()
            .map(|(link, rows)| Ok((link, end.weigh(rows)?)))
            .collect::<Result<Vec<_>, _>>()
            .map_err(ReplaceError::Rows)?;
        end.shared
            .change(|state| state.ring.replace(self.seq, weighted))
            .map_err(ReplaceError::Refused)?;
        self.writer
            .finish_replace()
            .await
            .map_err(ReplaceError::NoReaders)
    }
}

/// Errors returned by [`Parent::replace`].
#[derive(Debug, thiserror::Error)]
pub enum ReplaceError {
    /// The rows of an entry are not rows of this ring
    #[error("the rows cannot be stored")]
    Rows(#[source] RowsError),

    /// The ring did not take the replacement, and nothing is retracted
    #[error("the entries cannot be replaced")]
    Refused(#[source] ReplaceRefused),

    /// The last reader went away before all of it was stored
    #[error("the replacement has no reader")]
    NoReaders(#[source] NoReaders),
}

/// The only writer of a ring whose entries are all final. It has nothing to replace them with.
///
/// Dropping it ends the stream, as with [`Writer`].
#[derive(Debug)]
pub struct FinalizedWriter<L: Link> {
    end: End<L>,
    kind: Settled,
}

impl<L: Link> FinalizedWriter<L> {
    /// Stores an entry, and waits while no slot is free. Nobody checks what the entry follows.
    ///
    /// When the future is dropped, the entry is stored or it is not, never in part.
    ///
    /// # Errors
    ///
    /// A refused entry is not stored.
    pub async fn append(
        &mut self,
        link: L,
        rows: Option<RecordBatch>,
    ) -> Result<(), AppendFinalError> {
        let rows = self.end.weigh(rows).map_err(AppendFinalError::Rows)?;
        let kind = self.kind;
        let released = Released { link, kind };
        self.end
            .write_when(|ring| ring.append_final(&released, &rows).then_some(()))
            .await
            .map_err(AppendFinalError::NoReaders)
    }
}

/// Errors returned by [`FinalizedWriter::append`].
#[derive(Debug, thiserror::Error)]
pub enum AppendFinalError {
    /// The rows are not rows of this ring
    #[error("the rows cannot be stored")]
    Rows(#[source] RowsError),

    /// Nobody would read the entry
    #[error("the entry has no reader")]
    NoReaders(#[source] NoReaders),
}

/// What a new entry can follow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Live<L> {
    /// The entries that can still be replaced, newest first.
    pub revisable: Vec<L>,
    /// The last entry that was let go as final.
    pub anchor: L,
}

impl<L: Eq> Live<L> {
    /// The newest one.
    pub fn newest(&self) -> &L {
        self.revisable.first().unwrap_or(&self.anchor)
    }

    /// Whether an entry is among them.
    pub fn contains(&self, link: &L) -> bool {
        self.anchor == *link || self.revisable.contains(link)
    }
}

/// The one thing that can store entries. It ends the stream when it goes away.
#[derive(Debug)]
struct End<L: Link> {
    shared: Arc<Shared<L>>,
    schema: SchemaRef,
}

impl<L: Link> End<L> {
    fn open(
        options: &Options,
        start: Start<L, RecordBatch>,
    ) -> Result<(Self, Vec<Reader<L>>), RowsError> {
        let schema = Arc::clone(&options.schema);
        if let Some((_, column)) = schema.column_with_name(weight::NAME) {
            let data_type = column.data_type().clone();
            return Err(RowsError::Weighted { data_type });
        }
        let start = match start {
            Start::Fresh { released, rows } => Start::Fresh {
                released,
                rows: weigh(&schema, rows)?,
            },
            Start::Resumed(released) => Start::Resumed(released),
        };
        let shared = Shared::new(Ring::new(options.length, start, options.readers));
        let readers = 0..options.readers.get();
        let readers = readers.map(|id| Reader::new(Arc::clone(&shared), id));
        let readers = readers.collect();
        Ok((Self { shared, schema }, readers))
    }

    fn weigh(&self, rows: Option<RecordBatch>) -> Result<Option<RecordBatch>, RowsError> {
        weigh(&self.schema, rows)
    }

    /// Tries a write until it gives a result, or until nobody reads any more.
    async fn write_when<T>(
        &self,
        mut attempt: impl FnMut(&mut Ring<L, RecordBatch>) -> Option<T>,
    ) -> Result<T, NoReaders> {
        self.shared
            .change_when(|state| {
                if is_abandoned(&state.ring) {
                    return Some(Err(NoReaders));
                }
                attempt(&mut state.ring).map(Ok)
            })
            .await
    }
}

impl<L: Link> Drop for End<L> {
    fn drop(&mut self) {
        self.shared.change(|state| state.ended = true);
    }
}

fn is_abandoned<L: Link>(ring: &Ring<L, RecordBatch>) -> bool {
    ring.readers().iter().all(Option::is_none)
}

/// Gives each row weight +1. A batch with no rows is the same as none.
fn weigh(schema: &SchemaRef, rows: Option<RecordBatch>) -> Result<Option<RecordBatch>, RowsError> {
    let Some(rows) = rows else {
        return Ok(None);
    };
    if rows.schema_ref() != schema {
        return Err(RowsError::OtherSchema);
    }
    if rows.num_rows() == 0 {
        return Ok(None);
    }
    // SAFETY: the schema is that of the ring, which was opened only without a weight column.
    let weighted = weighted::append_weight(&rows).expect("the rows should have no weight yet");
    Ok(Some(weighted))
}
