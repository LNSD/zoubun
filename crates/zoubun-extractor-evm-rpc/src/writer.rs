//! From the blocks of the tail and of the history to the commits of a table.

use arrow_array::RecordBatch;
use zoubun_diff::ring::{
    self,
    Boundary,
    Change,
    Delta,
    Released,
};
use zoubun_table_zail::{
    AppendError,
    Appender,
    Batch,
    Seq,
    Settled,
};

use crate::{
    backfill::Chunk,
    finality::FinalitySource,
    frontier::{
        Frontier,
        SeamError,
    },
    link::Link,
};

/// Commits the changes of one table: one commit per step of the tail, and one per chunk of history.
#[derive(Debug)]
pub struct TableWriter {
    appender: Appender,
    /// What is left after the last commit.
    frontier: Frontier,
    commits: Commits,
    /// The rows of the tail since its last boundary.
    rows: Vec<RecordBatch>,
    retracted: usize,
}

impl TableWriter {
    /// Goes on after commit `seq`, which `appender` ends at and which leaves `frontier`. `settled`
    /// is the newest settled commit.
    pub fn new(appender: Appender, seq: Seq, settled: Seq, frontier: Frontier) -> Self {
        Self {
            appender,
            commits: Commits::new(seq, settled, frontier.tail_link()),
            frontier,
            rows: Vec::new(),
            retracted: 0,
        }
    }

    /// Keeps the rows for the next commit of the tail.
    pub fn add(&mut self, delta: &Delta<Link>) {
        self.rows.extend(delta.rows().cloned());
        self.retracted += usize::from(delta.change() == Change::Retract);
    }

    /// Commits what was added, up to the block that `boundary` closes. Returns how many blocks were
    /// taken back in it.
    ///
    /// # Errors
    ///
    /// The table must be opened again. See [`WriteError`].
    pub async fn commit_tail(&mut self, boundary: &Boundary<Link>) -> Result<usize, WriteError> {
        let frontier = self.frontier.after_tail(&boundary.closed);
        let frontier = frontier.map_err(WriteError::Seam)?;
        let rows = std::mem::take(&mut self.rows);
        let settled = self.commits.settled_by(boundary);
        self.commit(frontier, rows, settled).await?;
        self.commits.release(&boundary.released.link);
        Ok(std::mem::take(&mut self.retracted))
    }

    /// Commits a chunk of history. Rows that were added for the tail stay for its next commit.
    ///
    /// # Errors
    ///
    /// The table must be opened again. See [`WriteError`].
    pub async fn commit_chunk(
        &mut self,
        chunk: Chunk,
        finality: FinalitySource,
    ) -> Result<(), WriteError> {
        let frontier = self
            .frontier
            .after_blocks(chunk.end, chunk.parent, &chunk.last);
        let frontier = frontier.map_err(WriteError::Seam)?;
        let settled = match finality {
            // Nothing before it can be taken back, and neither can this.
            FinalitySource::Reported if self.commits.all_settled() => Settled::ThisCommit,
            _ => Settled::Keep,
        };
        self.commit(frontier, chunk.rows, settled).await
    }

    /// Whether all of the history is in the table.
    pub fn is_backfilled(&self) -> bool {
        self.frontier.ranges().is_empty()
    }

    async fn commit(
        &mut self,
        frontier: Frontier,
        rows: Vec<RecordBatch>,
        settled: Settled,
    ) -> Result<(), WriteError> {
        let batch = Batch {
            start: self.appender.end().clone(),
            end: frontier.boundary(),
            cut: None,
            rows,
            settled,
        };
        let committed = self.appender.append(batch).await;
        let seq = committed.map_err(WriteError::Append)?.seq;
        self.commits.add(seq, settled, frontier.tail_link());
        self.frontier = frontier;
        Ok(())
    }
}

/// Why a commit was not made.
#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    /// The blocks do not fit to those in the table
    #[error("the blocks do not follow those in the table")]
    Seam(#[source] SeamError),

    /// The commit does not count, or may not
    #[error("failed to append")]
    Append(#[source] AppendError),
}

/// Which commit ends with the tail at which block, as far as one can still become settled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commits {
    /// Of commits in a row that leave the tail where it is, only the newest. Oldest first.
    ends: Vec<(Seq, Link)>,
    head: Seq,
    settled: Seq,
}

impl Commits {
    pub fn new(head: Seq, settled: Seq, tail: Option<Link>) -> Self {
        Self {
            ends: tail.into_iter().map(|tail| (head, tail)).collect(),
            head,
            settled,
        }
    }

    /// Whether no commit can be taken back any more.
    pub fn all_settled(&self) -> bool {
        self.settled == self.head
    }

    /// What the next commit of the tail, which ends at `boundary`, says about the commits up to
    /// itself.
    ///
    /// Only what the chain reported final is settled for good. A block that was let go for its depth
    /// or for the length of the ring can still be replaced, and then the table has to be taken back
    /// to a commit before it. A commit of history is final by itself, so it is settled with those of
    /// the tail before it.
    pub fn settled_by(&self, boundary: &Boundary<Link>) -> Settled {
        let Released { link, kind } = &boundary.released;
        match kind {
            ring::Settled::Assumed => Settled::Keep,
            ring::Settled::Reported if *link == boundary.closed => Settled::ThisCommit,
            // The newest: a branch that was left and taken again ends more than one commit at a
            // block, and the older ones have the other branch after them.
            ring::Settled::Reported => {
                let mut newest_first = self.ends.iter().rev();
                let commit = newest_first.find(|(_, end)| end == link);
                commit.map_or(Settled::Keep, |(seq, _)| Settled::Through(*seq))
            }
        }
    }

    /// Notes a commit after which the tail is at `tail`.
    pub fn add(&mut self, seq: Seq, settled: Settled, tail: Option<Link>) {
        self.head = seq;
        match settled {
            Settled::Keep => {}
            Settled::Through(through) => self.settled = through,
            Settled::ThisCommit => self.settled = seq,
        }
        let Some(tail) = tail else { return };
        match self.ends.last_mut() {
            Some((newest, end)) if *end == tail => *newest = seq,
            _ => self.ends.push((seq, tail)),
        }
    }

    /// Forgets the commits below `released`. The ring never lets go of a block below that one.
    pub fn release(&mut self, released: &Link) {
        self.ends.retain(|(_, end)| end.number >= released.number);
    }
}
