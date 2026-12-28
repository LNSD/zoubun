//! `block_num`: the position of the block a row belongs to.

use std::sync::{
    Arc,
    LazyLock,
};

use arrow_array::{
    UInt64Array,
    builder::UInt64Builder,
};
use arrow_schema::{
    DataType,
    Field,
    FieldRef,
};
use typed_arrow::{
    bridge::{
        ArrowBinding,
        ArrowBindingView,
    },
    error::ViewAccessError,
};

/// The name of the column.
pub const NAME: &str = "block_num";

/// The column: not nullable. Clone it instead of building another.
pub static FIELD: LazyLock<FieldRef> =
    LazyLock::new(|| Arc::new(Field::new(NAME, data_type(), false)));

/// The Arrow type of the column.
pub fn data_type() -> DataType {
    BlockNum::data_type()
}

/// The position of a block on its chain: an EVM block number, a Solana slot.
///
/// Numbers are ordered but not dense. A chain may have no block at a number, so the next block is
/// not always at the next number. A number alone does not name a block, because a fork has another
/// block at the same number: that takes a [`BlockHash`](super::block_hash::BlockHash).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockNum(u64);

impl BlockNum {
    /// Every `u64` is a valid position.
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    /// The position as a number.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for BlockNum {
    /// Formats the position as a plain decimal number.
    ///
    /// ```
    /// # use zoubun_schema::block::BlockNum;
    /// assert_eq!(BlockNum::new(17_000_000).to_string(), "17000000");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl ArrowBinding for BlockNum {
    type Builder = UInt64Builder;
    type Array = UInt64Array;

    fn data_type() -> DataType {
        <u64 as ArrowBinding>::data_type()
    }

    fn new_builder(capacity: usize) -> Self::Builder {
        <u64 as ArrowBinding>::new_builder(capacity)
    }

    fn append_value(builder: &mut Self::Builder, value: &Self) {
        <u64 as ArrowBinding>::append_value(builder, &value.0);
    }

    fn append_null(builder: &mut Self::Builder) {
        <u64 as ArrowBinding>::append_null(builder);
    }

    fn finish(builder: Self::Builder) -> Self::Array {
        <u64 as ArrowBinding>::finish(builder)
    }
}

impl ArrowBindingView for BlockNum {
    type Array = UInt64Array;
    type View<'a> = Self;

    fn get_view(array: &Self::Array, index: usize) -> Result<Self, ViewAccessError> {
        <u64 as ArrowBindingView>::get_view(array, index).map(Self)
    }
}
