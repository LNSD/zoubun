//! `timestamp`: when the block of a row was produced, by the clock of its chain.

use std::sync::{
    Arc,
    LazyLock,
};

use arrow_array::{
    Array as _,
    TimestampNanosecondArray,
    builder::TimestampNanosecondBuilder,
};
use arrow_schema::{
    DataType,
    Field,
    FieldRef,
};
use typed_arrow::{
    Nanosecond,
    TimeZoneSpec as _,
    TimestampTz,
    Utc,
    bridge::{
        ArrowBinding,
        ArrowBindingView,
    },
    error::ViewAccessError,
};

use super::block_num::BlockNum;

/// The name of the column.
pub const NAME: &str = "timestamp";

/// The column: not nullable. Clone it instead of building another.
pub static FIELD: LazyLock<FieldRef> =
    LazyLock::new(|| Arc::new(Field::new(NAME, data_type(), false)));

const NANOS_PER_SEC: i64 = 1_000_000_000;

/// The Arrow representation of a [`Timestamp`].
type Repr = TimestampTz<Nanosecond, Utc>;

/// The Arrow type of the column.
///
/// The time zone is the text `UTC`. Arrow takes `+00:00` for another type, though it names the same
/// instants.
pub fn data_type() -> DataType {
    Timestamp::data_type()
}

/// An instant, in nanoseconds since 1970-01-01T00:00:00 UTC, without leap seconds.
///
/// Reaches from the year 1677 to 2262.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Timestamp(i64);

impl Timestamp {
    /// Every `i64` is a valid instant. A negative one is before 1970.
    pub const fn from_unix_nanos(nanos: i64) -> Self {
        Self(nanos)
    }

    /// Converts the time in the header of `block`, which chains give in whole seconds.
    ///
    /// # Errors
    ///
    /// Fails if the instant is after the year 2262.
    pub fn from_block_secs(secs: u64, block: BlockNum) -> Result<Self, TimestampRangeError> {
        i64::try_from(secs)
            .ok()
            .and_then(|secs| secs.checked_mul(NANOS_PER_SEC))
            .map(Self)
            .ok_or(TimestampRangeError { secs, block })
    }

    /// Nanoseconds since the Unix epoch.
    pub const fn as_unix_nanos(self) -> i64 {
        self.0
    }
}

/// The time of a block does not fit a [`Timestamp`]
///
/// Occurs when the header holds a wrong value, or another unit than seconds.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the 'timestamp' of block {block} is {secs} seconds, past the range of nanoseconds")]
pub struct TimestampRangeError {
    /// The rejected seconds since the Unix epoch
    pub secs: u64,
    /// The block whose header holds them
    pub block: BlockNum,
}

impl ArrowBinding for Timestamp {
    type Builder = TimestampNanosecondBuilder;
    type Array = TimestampNanosecondArray;

    fn data_type() -> DataType {
        Repr::data_type()
    }

    fn new_builder(capacity: usize) -> Self::Builder {
        // The builder of `Repr` leaves out the time zone, and a batch of its own schema then fails.
        Repr::new_builder(capacity).with_data_type(Self::data_type())
    }

    fn append_value(builder: &mut Self::Builder, value: &Self) {
        Repr::append_value(builder, &Repr::new(value.0));
    }

    fn append_null(builder: &mut Self::Builder) {
        Repr::append_null(builder);
    }

    fn finish(builder: Self::Builder) -> Self::Array {
        Repr::finish(builder)
    }
}

impl ArrowBindingView for Timestamp {
    type Array = TimestampNanosecondArray;
    type View<'a> = Self;

    fn get_view(array: &Self::Array, index: usize) -> Result<Self, ViewAccessError> {
        // The array class shows the unit but not the time zone, and nothing else compares it.
        if array.timezone() != Utc::NAME {
            return Err(ViewAccessError::TypeMismatch {
                expected: Self::data_type(),
                actual: array.data_type().clone(),
                field_name: None,
            });
        }
        Repr::get_view(array, index).map(|instant| Self(instant.value()))
    }
}
