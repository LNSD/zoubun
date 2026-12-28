//! Numbers of an EVM chain that are wider than the integers of Arrow.
//!
//! The chain counts in 256 bits, and Arrow has no unsigned type of that width. A column either holds
//! every value as text ([`Uint256`]) or can be summed and has a limit ([`Quantity`]). The limit is
//! checked when the number is decoded, because an Arrow builder does not check it.

use arrow_array::{
    Array as _,
    Decimal128Array,
    StringArray,
    builder::{
        Decimal128Builder,
        StringBuilder,
    },
};
use arrow_schema::DataType;
use ruint::aliases::U256;
use zoubun_schema::typed_arrow::{
    Decimal128,
    bridge::{
        ArrowBinding,
        ArrowBindingView,
    },
    error::ViewAccessError,
};

/// The Arrow representation of a [`Quantity`].
type QuantityRepr = Decimal128<38, 0>;

/// A fee per gas or a difficulty: a whole number of at most 38 decimal digits.
///
/// The column is `Decimal128(38, 0)`, which SQL can sum and compare.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Quantity(u128);

impl Quantity {
    /// The largest number of 38 digits. It is less than the largest `i128`.
    pub const MAX: Self = Self(10u128.pow(38) - 1);

    /// The number as an integer.
    pub const fn get(self) -> u128 {
        self.0
    }
}

impl TryFrom<U256> for Quantity {
    type Error = QuantityRangeError;

    fn try_from(value: U256) -> Result<Self, Self::Error> {
        // Past 128 bits and past 38 digits are one failure, which states the number itself.
        u128::try_from(value)
            .ok()
            .filter(|number| *number <= Self::MAX.0)
            .map(Self)
            .ok_or(QuantityRangeError(value))
    }
}

/// The number has more than 38 decimal digits
///
/// No public network comes near this. A development node with invented balances can.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0} has more than 38 decimal digits")]
pub struct QuantityRangeError(
    /// The rejected number
    pub U256,
);

impl ArrowBinding for Quantity {
    type Builder = Decimal128Builder;
    type Array = Decimal128Array;

    fn data_type() -> DataType {
        QuantityRepr::data_type()
    }

    fn new_builder(capacity: usize) -> Self::Builder {
        QuantityRepr::new_builder(capacity)
    }

    fn append_value(builder: &mut Self::Builder, value: &Self) {
        // At most `MAX`, which is less than the largest `i128`, so the cast keeps the value.
        QuantityRepr::append_value(builder, &QuantityRepr::new(value.0 as i128));
    }

    fn append_null(builder: &mut Self::Builder) {
        QuantityRepr::append_null(builder);
    }

    fn finish(builder: Self::Builder) -> Self::Array {
        QuantityRepr::finish(builder)
    }
}

impl ArrowBindingView for Quantity {
    type Array = Decimal128Array;
    type View<'a> = Self;

    fn get_view(array: &Self::Array, index: usize) -> Result<Self, ViewAccessError> {
        // Decimals of every scale have one array class, so hundredths get this far as units.
        if *array.data_type() != Self::data_type() {
            return Err(ViewAccessError::TypeMismatch {
                expected: Self::data_type(),
                actual: array.data_type().clone(),
                field_name: None,
            });
        }
        let number = QuantityRepr::get_view(array, index)?.into_value();
        // The only failure is a negative number, which the error states.
        u128::try_from(number)
            .ok()
            .filter(|number| *number <= Self::MAX.0)
            .map(Self)
            .ok_or_else(|| ViewAccessError::Custom(Box::new(StoredQuantityError(number))))
    }
}

/// A `Decimal128(38, 0)` column holds a number that no [`Quantity`] has
///
/// Occurs when the number is negative or, since Arrow does not enforce the precision it declares,
/// when it has more than 38 digits.
#[derive(Debug, thiserror::Error)]
#[error("{0} is not a whole number of at most 38 decimal digits")]
pub struct StoredQuantityError(
    /// The number in the column
    pub i128,
);

/// Any unsigned number of 256 bits, such as an amount of wei.
///
/// The column is `Utf8` and holds decimal digits without leading zeros, so equal numbers are equal
/// text. The order of the text is not the order of the numbers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Uint256(U256);

impl Uint256 {
    /// Every number of 256 bits is valid.
    pub const fn new(value: U256) -> Self {
        Self(value)
    }

    /// The number as an integer.
    pub const fn get(self) -> U256 {
        self.0
    }
}

impl ArrowBinding for Uint256 {
    type Builder = StringBuilder;
    type Array = StringArray;

    fn data_type() -> DataType {
        String::data_type()
    }

    fn new_builder(capacity: usize) -> Self::Builder {
        String::new_builder(capacity)
    }

    fn append_value(builder: &mut Self::Builder, value: &Self) {
        String::append_value(builder, &value.0.to_string());
    }

    fn append_null(builder: &mut Self::Builder) {
        String::append_null(builder);
    }

    fn finish(builder: Self::Builder) -> Self::Array {
        String::finish(builder)
    }
}

impl ArrowBindingView for Uint256 {
    type Array = StringArray;
    type View<'a> = Self;

    fn get_view(array: &Self::Array, index: usize) -> Result<Self, ViewAccessError> {
        let text = <String as ArrowBindingView>::get_view(array, index)?;
        // Why it does not parse shows in the text, which the error states.
        U256::from_str_radix(text, 10)
            .ok()
            // The parser skips underscores and leading zeros, which are never written.
            .filter(|number| number.to_string() == text)
            .map(Self)
            .ok_or_else(|| ViewAccessError::Custom(Box::new(StoredUint256Error(text.to_owned()))))
    }
}

/// A `Utf8` column holds a text that no [`Uint256`] is written as
///
/// Occurs when the text is not a number, has leading zeros, or needs more than 256 bits.
#[derive(Debug, thiserror::Error)]
#[error("'{0}' is not an unsigned number of 256 bits in decimal digits")]
pub struct StoredUint256Error(
    /// The text in the column
    pub String,
);
