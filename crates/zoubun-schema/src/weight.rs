//! `_weight`: how many times a row is added to, or removed from, the result.
//!
//! Where the column sits in a batch is the contract of [`weighted`](crate::weighted).

use std::sync::{
    Arc,
    LazyLock,
};

use arrow_array::{
    Int64Array,
    builder::Int64Builder,
};
use arrow_schema::{
    DataType,
    FieldRef,
};
use typed_arrow::{
    bridge::{
        ArrowBinding,
        ArrowBindingView,
    },
    error::ViewAccessError,
};

use crate::reserved;

/// The name of the column.
pub const NAME: &str = "_weight";

/// The column: not nullable, and reserved. Clone it instead of building another.
pub static FIELD: LazyLock<FieldRef> =
    LazyLock::new(|| Arc::new(reserved::field(NAME, data_type(), false)));

/// The Arrow type of the column.
pub fn data_type() -> DataType {
    Weight::data_type()
}

/// The signed multiplicity of one row.
///
/// A positive weight adds the row that many times and a negative one removes it. The weights of
/// equal rows sum to how often the row is in the result. Zero changes nothing and has no other
/// meaning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Weight(i64);

impl Weight {
    /// The weight of a row that is inserted once.
    pub const INSERT: Self = Self(1);

    /// Every `i64` is a valid weight.
    pub const fn new(multiplicity: i64) -> Self {
        Self(multiplicity)
    }

    /// The weight as a number.
    pub const fn get(self) -> i64 {
        self.0
    }

    /// The weight that cancels this one, or `None` for [`i64::MIN`], which has no opposite.
    pub const fn checked_neg(self) -> Option<Self> {
        match self.0.checked_neg() {
            Some(multiplicity) => Some(Self(multiplicity)),
            None => None,
        }
    }
}

impl ArrowBinding for Weight {
    type Builder = Int64Builder;
    type Array = Int64Array;

    fn data_type() -> DataType {
        <i64 as ArrowBinding>::data_type()
    }

    fn new_builder(capacity: usize) -> Self::Builder {
        <i64 as ArrowBinding>::new_builder(capacity)
    }

    fn append_value(builder: &mut Self::Builder, value: &Self) {
        <i64 as ArrowBinding>::append_value(builder, &value.0);
    }

    fn append_null(builder: &mut Self::Builder) {
        <i64 as ArrowBinding>::append_null(builder);
    }

    fn finish(builder: Self::Builder) -> Self::Array {
        <i64 as ArrowBinding>::finish(builder)
    }
}

impl ArrowBindingView for Weight {
    type Array = Int64Array;
    type View<'a> = Self;

    fn get_view(array: &Self::Array, index: usize) -> Result<Self, ViewAccessError> {
        <i64 as ArrowBindingView>::get_view(array, index).map(Self)
    }
}
