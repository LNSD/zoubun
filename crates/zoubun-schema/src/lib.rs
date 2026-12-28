//! The one definition of the columns that zoubun's crates pass to each other.
//!
//! A batch built by an extractor is read by the differentiator, by a table format and by tests. If
//! two of them disagree on the Arrow type of a column, the batch is rejected or, worse, misread.
//! So a shared column gets its name, its Arrow type and its Rust type here, and nowhere else.
//!
//! | To hold | Use | Arrow type |
//! |---|---|---|
//! | How many times a row is added or removed | [`weight::Weight`] | `Int64` |
//! | The position of a block on its chain | [`block::BlockNum`] | `UInt64` |
//! | The hash that names a block, or its parent | [`block::BlockHash`] | `FixedSizeBinary(32)` |
//! | The hash that names a transaction | [`block::TxHash`] | `FixedSizeBinary(32)` |
//! | Any other hash, such as a state root | [`block::Digest`] | `FixedSizeBinary(32)` |
//! | 32 bytes that are not a hash, such as a log topic | [`block::Word`] | `FixedSizeBinary(32)` |
//! | An account or a contract | [`block::Address`] | `FixedSizeBinary(20)` |
//! | An instant | [`block::Timestamp`] | `Timestamp(Nanosecond, "UTC")` |
//!
//! None of these types is nullable by itself. A column that may be null holds an [`Option`].
//!
//! # Two kinds of column
//!
//! **Payload** columns come from the source, and `block_num` and `timestamp` are among them. The
//! **control** column says what to do with the row. There is one, [`_weight`](weight), and it is
//! marked as [`reserved`] in its metadata. [`weighted`] holds the contract of a batch that carries
//! it and depends on nothing in [`block`], so a consumer of weights needs no notion of a chain.
//!
//! `_weight` is stored with the rows: a table of changes keeps it as its last column, metadata
//! included. A signal that is not a row, such as the end of a block, is never encoded as a column
//! or as a special weight.
//!
//! # Deriving a record
//!
//! The types work as fields of a [`typed_arrow::Record`], which derives the Arrow schema, the
//! builders and the reader from one declaration. Import `typed_arrow` from this crate: the types
//! implement the traits of that exact revision, for that Arrow version.
//!
//! ```
//! use zoubun_schema::{
//!     block::{
//!         Address,
//!         BlockNum,
//!     },
//!     typed_arrow::{
//!         self,
//!         schema::SchemaMeta as _,
//!     },
//! };
//!
//! #[derive(typed_arrow::Record)]
//! struct Transfer {
//!     block_num: BlockNum,
//!     to: Option<Address>,
//! }
//!
//! assert_eq!(
//!     Transfer::schema().field(0),
//!     zoubun_schema::block::block_num::FIELD.as_ref()
//! );
//! ```
//!
//! What the derive leaves to its caller:
//!
//! - **The weight.** Derive the payload only and call [`weighted::append_weight`]. An attribute of
//!   the derive takes literals, so a derived `_weight` would repeat its name and metadata.
//! - **Names.** The name of a column is the name of the Rust field. Reading matches columns by
//!   position and ignores their names, so compare the schemas first if the batch comes from outside.
//! - **Other representations.** A type without a mapping gets a newtype that implements
//!   [`ArrowBinding`](typed_arrow::bridge::ArrowBinding) through a type that has one, and checks in
//!   [`ArrowBindingView`](typed_arrow::bridge::ArrowBindingView) what the Arrow array class does not
//!   show. The types here do so for the width of a binary and for the time zone.

pub mod block;
pub mod reserved;
#[cfg(test)]
mod tests;
pub mod weight;
pub mod weighted;

pub use typed_arrow;
