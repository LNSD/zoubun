//! `block_hash`: which block a row belongs to, when two blocks share a number.

use std::sync::{
    Arc,
    LazyLock,
};

use arrow_schema::{
    DataType,
    Field,
    FieldRef,
};
use typed_arrow::bridge::ArrowBinding as _;

use super::fixed_bytes::{
    FixedBytes,
    kind,
};

/// The name of the column.
pub const NAME: &str = "block_hash";

/// The column: not nullable. Clone it instead of building another.
pub static FIELD: LazyLock<FieldRef> =
    LazyLock::new(|| Arc::new(Field::new(NAME, data_type(), false)));

/// The Arrow type of the column.
pub fn data_type() -> DataType {
    BlockHash::data_type()
}

/// The hash that names a block. The parent of a block is named by one too.
pub type BlockHash = FixedBytes<32, kind::Block>;
