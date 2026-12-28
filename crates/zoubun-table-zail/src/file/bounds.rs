//! The lowest and highest value of a column, gathered while its rows are encoded.

use arrow_array::{
    Array,
    ArrowPrimitiveType,
    cast::AsArray as _,
    types::{
        Int8Type,
        Int16Type,
        Int32Type,
        Int64Type,
        TimestampMicrosecondType,
        TimestampMillisecondType,
        TimestampNanosecondType,
        TimestampSecondType,
        UInt8Type,
        UInt16Type,
        UInt32Type,
        UInt64Type,
    },
};
use arrow_schema::{
    DataType,
    TimeUnit,
};

use crate::entry::ColumnBounds;

/// Widens `bounds` by the values of `column`.
///
/// # Panics
///
/// Panics if the column has a type that
/// [`TableDeclaration::validate`](crate::TableDeclaration::validate) does not accept for stats.
// Bounds without a range mean that every value is null, and a reader may then skip the file. So a
// type that is accepted there and forgotten here must not pass as one without values.
pub(super) fn widen(bounds: &mut ColumnBounds, column: &dyn Array) {
    let range = match column.data_type() {
        DataType::Int8 => range::<Int8Type>(column),
        DataType::Int16 => range::<Int16Type>(column),
        DataType::Int32 => range::<Int32Type>(column),
        DataType::Int64 => range::<Int64Type>(column),
        DataType::UInt8 => range::<UInt8Type>(column),
        DataType::UInt16 => range::<UInt16Type>(column),
        DataType::UInt32 => range::<UInt32Type>(column),
        DataType::UInt64 => range::<UInt64Type>(column),
        DataType::Timestamp(TimeUnit::Second, _) => range::<TimestampSecondType>(column),
        DataType::Timestamp(TimeUnit::Millisecond, _) => range::<TimestampMillisecondType>(column),
        DataType::Timestamp(TimeUnit::Microsecond, _) => range::<TimestampMicrosecondType>(column),
        DataType::Timestamp(TimeUnit::Nanosecond, _) => range::<TimestampNanosecondType>(column),
        other => unreachable!("a stats column should not have type {other}"),
    };
    bounds.range = match (bounds.range, range) {
        (Some((min, max)), Some((low, high))) => Some((min.min(low), max.max(high))),
        (known, new) => known.or(new),
    };
    bounds.nulls += column.null_count() as u64;
}

fn range<T: ArrowPrimitiveType<Native: Into<i128>>>(column: &dyn Array) -> Option<(i128, i128)> {
    let values = column.as_primitive::<T>().iter().flatten();
    values.map(Into::into).fold(None, |range, value: i128| {
        let (min, max) = range.unwrap_or((value, value));
        Some((min.min(value), max.max(value)))
    })
}
