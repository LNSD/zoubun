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
//! # What bounds it
//!
//! The ring has a fixed number of slots, and holds no more entries than that. An entry leaves its
//! slot when finality passed it, every reader has read it and, if it was replaced, every reader has
//! met the replacement. A writer that needs a slot lets finality pass the oldest entry, which is
//! then *assumed* final, and waits if a reader still needs it. It never overwrites.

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
