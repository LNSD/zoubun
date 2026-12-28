//! Queries over [ZAIL](zoubun_table_zail) tables.
//!
//! A table stores changes: rows with a signed weight. There are two ways to look at them, and each
//! is a [`TableProvider`](datafusion::catalog::TableProvider) with the schema of the table,
//! `_weight` included.
//!
//! | Provider | Returns |
//! |---|---|
//! | [`Changes`] | The stored rows of a range of commits, in the order of the log |
//! | [`Snapshot`] | Each distinct row of one version once, with the sum of its weights |
//!
//! Neither writes to the table or holds a writer of it.
//!
//! # Versions
//!
//! A provider is pinned to one [`Version`] when it is built, and returns the same rows for its whole
//! life. Commits that are published later are for providers that are built later, from a
//! [`Table`](zoubun_table_zail::Table) that was opened or refreshed since.
//!
//! # Which rows are equal
//!
//! Two rows are the same row if every column but `_weight` holds the same Arrow value. Null equals
//! null. Floats are compared by their bits: a `NaN` equals only a `NaN` of the same bits, and `-0.0`
//! is not `0.0`. A `GROUP BY` of DataFusion is coarser, so one over [`Changes`] can merge rows that
//! a [`Snapshot`] keeps apart. Filters also follow DataFusion: `x = 0.0` selects both zeros.
//!
//! # Filters
//!
//! A file is not read if the bounds in its commit prove that no row of it passes the filter. The
//! bounds are used for nothing else, so a wrong one can hide rows from a query with a filter, and
//! never changes a query without one. Inside a file, row groups and pages are skipped by the
//! statistics that Parquet stores. Those of floats are not used, because they leave `NaN` out, which
//! DataFusion sorts above every number.
//!
//! The option `datafusion.execution.parquet.pruning` turns off the skipping of files and of row
//! groups, and `datafusion.execution.parquet.enable_page_index` that of pages.
//!
//! # Limits
//!
//! - Opening the table that a provider is built from lists and reads every commit of it.
//! - Bounds exist only for the integer and timestamp columns that the table declares.
//! - A writer that restarts takes back the commits that were not settled, and then adds their rows
//!   again. A provider built at the head in the meantime does not have them. One built at
//!   [`Version::Settled`] never sees a row that is taken back.
//! - A sum of weights that does not fit an `Int64` wraps around.

mod changes;
mod placeholder;
mod pruning;
mod reader;
mod retype;
mod scan;
mod snapshot;
#[cfg(test)]
mod tests;
mod version;

pub use self::{
    changes::Changes,
    snapshot::Snapshot,
    version::Version,
};
