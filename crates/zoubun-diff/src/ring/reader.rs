//! The reading end of a ring.

use std::{
    collections::VecDeque,
    sync::Arc,
};

use arrow_array::RecordBatch;
use zoubun_schema::weighted;

use super::{
    entry::{
        Entry,
        Released,
    },
    link::Link,
    protocol::{
        BrokenLinks,
        Emission,
    },
    shared::Shared,
};

/// One consumer of a ring, at its own pace.
///
/// It is given every entry in the order it was stored, also one that was replaced in the meantime.
/// When it comes to a replacement, it is first given back what that replaced. A slow reader makes
/// the writer wait. Dropping the reader frees what was kept for it.
#[derive(Debug)]
pub struct Reader<L: Link> {
    shared: Arc<Shared<L>>,
    id: usize,
    /// What the ring gave it for one entry and the caller has not taken yet.
    ready: VecDeque<Emission<L, RecordBatch>>,
}

impl<L: Link> Reader<L> {
    pub(crate) const fn new(shared: Arc<Shared<L>>, id: usize) -> Self {
        Self {
            shared,
            id,
            ready: VecDeque::new(),
        }
    }

    /// Waits for the next item. `None` means that the writer is gone and everything was read.
    ///
    /// The writer knows why it ended, the reader does not. Dropping the future loses nothing.
    ///
    /// # Errors
    ///
    /// Fails if the links of the source contradict each other, before anything is retracted, and
    /// then on every later call.
    pub async fn next(&mut self) -> Result<Option<Item<L>>, BrokenLinks> {
        if self.ready.is_empty() {
            let id = self.id;
            let drained = self.shared.change_when(|state| match state.ring.drain(id) {
                Ok(None) if !state.ended => None,
                drained => Some(drained),
            });
            self.ready.extend(drained.await?.into_iter().flatten());
        }
        Ok(self.ready.pop_front().map(Item::new))
    }
}

impl<L: Link> Drop for Reader<L> {
    fn drop(&mut self) {
        self.shared.change(|state| state.ring.cancel(self.id));
    }
}

/// What a reader is given.
#[derive(Debug, Clone, PartialEq)]
pub enum Item<L> {
    /// Rows to add or to take back.
    Delta(Delta<L>),
    /// All deltas up to here make up the source up to one entry.
    Boundary(Boundary<L>),
}

impl<L: Link> Item<L> {
    fn new(emission: Emission<L, RecordBatch>) -> Self {
        match emission {
            Emission::Insert(entry) => Self::Delta(Delta::insert(&entry)),
            Emission::Retract(entry) => Self::Delta(Delta::retract(&entry)),
            Emission::Boundary { closed, released } => Self::Boundary(Boundary {
                closed: closed.link().clone(),
                released: released.released,
            }),
        }
    }
}

/// The rows of one entry, all added or all taken back.
///
/// Only the ring makes one, from an entry it stores. So a retraction equals the insertion it undoes
/// in every column but `_weight`.
#[derive(Debug, Clone, PartialEq)]
pub struct Delta<L> {
    link: L,
    change: Change,
    rows: Option<RecordBatch>,
}

impl<L: Link> Delta<L> {
    fn insert(entry: &Entry<L, RecordBatch>) -> Self {
        Self {
            link: entry.link().clone(),
            change: Change::Insert,
            rows: entry.rows().cloned(),
        }
    }

    fn retract(entry: &Entry<L, RecordBatch>) -> Self {
        let negate = |rows| {
            // SAFETY: the writer gave the rows their weights, and all are 1, which has an opposite.
            weighted::negate_weight(rows).expect("weights of 1 should have an opposite")
        };
        Self {
            link: entry.link().clone(),
            change: Change::Retract,
            rows: entry.rows().map(negate),
        }
    }

    /// The entry the rows belong to.
    pub const fn link(&self) -> &L {
        &self.link
    }

    /// Whether the rows are added or taken back.
    pub const fn change(&self) -> Change {
        self.change
    }

    /// The rows with `_weight` as their last column, or `None` for an entry without rows.
    pub const fn rows(&self) -> Option<&RecordBatch> {
        self.rows.as_ref()
    }
}

/// What a delta does with its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Change {
    /// Every weight is +1.
    Insert,
    /// Every weight is -1.
    Retract,
}

/// The end of a step. Only here is the sum of all deltas a state that the source had.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Boundary<L> {
    /// The entry that was just inserted.
    pub closed: L,
    /// The newest entry known as final among those this reader was given. The ring takes back
    /// nothing up to there.
    ///
    /// It moves to the entry that was settled, or that the full ring let go. An entry before a
    /// settled one is not named, so a slow reader can see this stand still for some steps.
    pub released: Released<L>,
}
