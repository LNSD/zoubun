//! The rows of the `blocks`, `transactions` and `logs` tables.
//!
//! The name, the order, the type and the nullability of every column follow from the fields of
//! [`Block`], [`Transaction`] and [`Log`]. Tables are stored, so a change to a field is a change to
//! the format of existing files.
//!
//! A column is null only where the chain has no value: a field of a later upgrade in an older block,
//! or a field that other kinds of transaction have. An empty list or empty bytes are a value.
//!
//! # What the tables leave out
//!
//! - The withdrawals and the uncle hashes of a block, and its size.
//! - The address of a created contract, the cumulative gas and the blob gas of a receipt.
//! - The fields of transactions that only some networks have, such as deposits of a rollup.

use arrow_array::RecordBatch;
use zoubun_schema::typed_arrow::schema::{
    BuildRows,
    IntoRecordBatch as _,
    RowBuilder as _,
};

mod block;
mod log;
mod transaction;

pub use self::{
    block::Block,
    log::Log,
    transaction::{
        AccessListItem,
        Authorization,
        Transaction,
    },
};

/// Builds a batch of plain rows, in the order given. No rows make an empty batch of the full schema.
///
/// # Panics
///
/// Panics if one column holds 2^31 bytes or list items, which is past the reach of an Arrow offset.
pub fn to_batch<R: BuildRows>(rows: Vec<R>) -> RecordBatch {
    let mut builders = R::new_builders(rows.len());
    builders.append_rows(rows);
    builders.finish().into_record_batch()
}
