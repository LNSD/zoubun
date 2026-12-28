//! Blocks, transactions and logs of an EVM chain, as rows of Arrow batches.
//!
//! [`records`] declares the three tables. Each record is the only source of the schema, the builders
//! and the reader of its table, for the extractor and for test fixtures alike. [`numeric`] holds the
//! numbers that Arrow has no unsigned integer for, and refuses those that do not fit their column.
//!
//! A record is a plain row. [`append_weight`](zoubun_schema::weighted::append_weight) turns a batch
//! of them into changes, and nothing here depends on that column.

pub mod numeric;
pub mod records;
#[cfg(test)]
mod tests;
