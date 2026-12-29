//! A bounded ring between a source that can replace what it delivered and those who read it.
//!
//! The ring keeps each delivered batch at weight +1. When the source replaces a suffix, every reader
//! is handed the batches it was given for that suffix at -1, newest first, and then the
//! replacements. What it takes back is what it was given, because it is the same batch.
//!
//! It knows entries and what each follows, and nothing of positions, blocks or chains. The source
//! says what an entry follows with a [`Link`].
//!
//! [`open`] gives the one [`Writer`] and the [`Reader`]s. The rules are in [`protocol`], which does
//! no waiting, and [`invariants`] says what they promise.
//!
//! # What a reader is promised
//!
//! At each completed boundary, applying the insertions and retractions delivered to that reader
//! yields exactly the branch ending at that boundary. A reader can only retract what it previously
//! received.
//!
//! Think of a history without bounds: a tree of every entry that the source ever had, each below the
//! one it follows. A boundary names one entry of the tree, and what the reader then has is the path
//! from the start down to it, each entry once. This holds for every reader at each of its own
//! boundaries, however far it lags, whatever was replaced meanwhile and whatever is final. Between
//! two boundaries it can have less. The model test keeps such a tree beside the ring and compares
//! the two at every boundary.
//!
//! The promise is about what a boundary means, not about when one comes. A replacement whose first
//! entry needs the slot of an entry it replaces is refused, and then no reader sees any of it. If
//! the links of the source contradict each other, a reader gets an error in place of a boundary.
//!
//! # How the bounded ring keeps it
//!
//! Slots and generations are not part of the promise. The ring has no tree, only its slots, so it has
//! to keep what a reader may still have to give back:
//!
//! - A replaced entry, an **orphan**, stays in its slot until every reader has met the replacement.
//!   Finality does not shorten that. It says that the source will not replace an entry again, not
//!   that a slow reader has given back the entry that was replaced.
//! - A **generation** counts the replacements. An entry of another generation than the last one read
//!   tells a reader that it has something to give back first.
//!
//! # What bounds it
//!
//! The ring has a fixed number of slots, and holds no more entries than that. An entry leaves its
//! slot when finality passed it and every reader has read it, and an orphan stays as long as said
//! above. A writer that needs a slot lets finality pass the oldest entry, which is then *assumed*
//! final, and waits if a reader still needs it. It never overwrites.

mod entry;
pub mod invariants;
mod link;
pub mod protocol;
mod reader;
mod shared;
#[cfg(test)]
mod tests;
mod writer;

pub use self::{
    entry::{
        Entry,
        Generation,
        Released,
        Seq,
        Settled,
    },
    link::Link,
    protocol::{
        AppendRefused,
        BrokenLinks,
        Length,
        LengthError,
        ReplaceRefused,
        Start,
    },
    reader::{
        Boundary,
        Change,
        Delta,
        Item,
        Reader,
    },
    writer::{
        AppendError,
        AppendFinalError,
        FinalizedWriter,
        Live,
        NoReaders,
        Options,
        Parent,
        ReplaceError,
        RowsError,
        Writer,
        open,
        open_finalized,
    },
};
