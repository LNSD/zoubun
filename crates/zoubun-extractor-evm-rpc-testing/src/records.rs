//! The rows of tables with every column, one typed record per kind of row.
//!
//! They state the columns a second time, apart from the catalog of the extractor and without its
//! conversions. So a column that the extractor fills from another field differs from its record.

use arrow_array::RecordBatch;
use zoubun_schema::typed_arrow::schema::{
    BuildRows,
    IntoRecordBatch as _,
    RowBuilder as _,
};

mod block;
mod log;
mod trace;
mod transaction;

pub use self::{
    block::Block,
    log::Log,
    trace::Trace,
    transaction::Transaction,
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
