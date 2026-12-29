//! The fields that a block has to offer, and how each becomes a column.
//!
//! There is one list for each kind of row. A [`Field`] has all that is known of it: the name, the
//! type, the call that supplies it, and the conversion. A new field is a new entry.

mod block;
mod field;
mod log;
mod trace;
mod transaction;

pub use self::{
    block::BLOCK,
    field::{
        ContentError,
        Field,
        Method,
    },
    log::LOG,
    trace::TRACE,
    transaction::TRANSACTION,
};
