//! What a field is, and the conversions that more than one kind of row needs.

use std::{
    borrow::Borrow,
    sync::Arc,
};

use arrow_array::{
    Array,
    ArrayRef,
};
use arrow_schema::{
    DataType,
    Field as ArrowField,
};
use ruint::aliases::U256;
use zoubun_schema::{
    block::{
        Timestamp,
        TxHash,
        Word,
        timestamp::TimestampRangeError,
    },
    typed_arrow::{
        List,
        bridge::ArrowBinding,
    },
};

use crate::{
    decode::Extracted,
    numeric::{
        Quantity,
        QuantityRangeError,
    },
    wire::{
        Hex,
        RawHeader,
    },
};

/// The call whose answer has a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Method {
    /// `eth_getBlockByNumber`
    GetBlock,
    /// `eth_getBlockReceipts`
    GetReceipts,
    /// `trace_block`
    TraceBlock,
}

/// A field that a column can be made of.
pub struct Field {
    pub name: &'static str,
    pub nullable: bool,
    pub method: Method,
    pub(super) data_type: fn() -> DataType,
    pub(super) convert: fn(&Extracted) -> Result<ArrayRef, ContentError>,
}

impl Field {
    pub fn data_type(&self) -> DataType {
        (self.data_type)()
    }

    /// The column that has every value of the field.
    pub fn to_arrow(&self) -> ArrowField {
        ArrowField::new(self.name, self.data_type(), self.nullable)
    }

    /// The values of the field in `block`, one for each row.
    pub fn convert(&self, block: &Extracted) -> Result<ArrayRef, ContentError> {
        (self.convert)(block)
    }
}

impl std::fmt::Debug for Field {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name)
    }
}

impl PartialEq for Field {
    /// Whether both are the same entry. Two kinds of row have fields of one name.
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

/// An entry for a column that all tables share. Its name and type are those of its module in
/// `zoubun_schema::block`.
macro_rules! shared {
    ($column:ident: $type:ty, $rows:ident, $value:expr) => {
        $crate::catalog::field::Field {
            name: zoubun_schema::block::$column::NAME,
            nullable: false,
            method: $crate::catalog::field::Method::GetBlock,
            data_type: zoubun_schema::block::$column::data_type,
            convert: |block| {
                $crate::catalog::field::required_column::<$type, _>($rows(block).map($value))
            },
        }
    };
}

/// An entry whose value is there in every row: the name and type of the column, the call that
/// supplies it, the rows of a block, and the value of one of them.
macro_rules! required {
    ($name:literal: $type:ty, $method:ident, $rows:ident, $value:expr) => {
        $crate::catalog::field::Field {
            name: $name,
            nullable: false,
            method: $crate::catalog::field::Method::$method,
            data_type: <$type as zoubun_schema::typed_arrow::bridge::ArrowBinding>::data_type,
            convert: |block| {
                $crate::catalog::field::required_column::<$type, _>($rows(block).map($value))
            },
        }
    };
}

/// As [`required`], for a value that some rows do not have.
macro_rules! nullable {
    ($name:literal: $type:ty, $method:ident, $rows:ident, $value:expr) => {
        $crate::catalog::field::Field {
            name: $name,
            nullable: true,
            method: $crate::catalog::field::Method::$method,
            data_type: <$type as zoubun_schema::typed_arrow::bridge::ArrowBinding>::data_type,
            convert: |block| {
                $crate::catalog::field::nullable_column::<$type, _>($rows(block).map($value))
            },
        }
    };
}

pub(super) use nullable;
pub(super) use required;
pub(super) use shared;

pub fn required_column<T, V>(
    values: impl Iterator<Item = Result<V, ContentError>>,
) -> Result<ArrayRef, ContentError>
where
    T: ArrowBinding<Array: Array + 'static>,
    V: Borrow<T>,
{
    nullable_column::<T, V>(values.map(|value| value.map(Some)))
}

pub fn nullable_column<T, V>(
    values: impl Iterator<Item = Result<Option<V>, ContentError>>,
) -> Result<ArrayRef, ContentError>
where
    T: ArrowBinding<Array: Array + 'static>,
    V: Borrow<T>,
{
    let mut builder = T::new_builder(values.size_hint().0);
    for value in values {
        match value? {
            Some(value) => T::append_value(&mut builder, value.borrow()),
            None => T::append_null(&mut builder),
        }
    }
    Ok(Arc::new(T::finish(builder)))
}

/// A block holds a value that its row cannot hold.
#[derive(Debug, thiserror::Error)]
pub enum ContentError {
    /// The time is after the year 2262
    #[error("the time of a block is out of range")]
    Timestamp(#[source] TimestampRangeError),

    /// A price or a difficulty has more than 38 digits
    #[error("'{field}' is out of range")]
    Quantity {
        /// The JSON field
        field: &'static str,
        /// The value
        source: QuantityRangeError,
    },

    /// The type of a transaction is more than 31 bits
    #[error("{0} is not a transaction type")]
    TransactionType(u64),

    /// The signature has no parity, or does not say which chain it is for
    ///
    /// Occurs for the system transactions of some networks, which nobody signed.
    #[error("the signature of transaction {0} is not a known kind")]
    Signature(TxHash),

    /// The parity of a delegation is more than a byte
    #[error("{0} is not the parity of a delegation")]
    Parity(u64),

    /// The status of a receipt is neither 0 nor 1
    #[error("{0} is not the status of a receipt")]
    Status(u64),

    /// A log has more topics than the EVM can emit
    #[error("a log has {0} topics, more than 4")]
    Topics(usize),
}

pub fn timestamp(header: &RawHeader) -> Result<Timestamp, ContentError> {
    let time = Timestamp::from_block_secs(header.timestamp.0, header.link().number);
    time.map_err(ContentError::Timestamp)
}

pub fn quantity(field: &'static str, value: Hex<U256>) -> Result<Quantity, ContentError> {
    let value = Quantity::try_from(value.0);
    value.map_err(|source| ContentError::Quantity { field, source })
}

pub fn optional_quantity(
    field: &'static str,
    value: Option<Hex<U256>>,
) -> Result<Option<Quantity>, ContentError> {
    value.map(|value| quantity(field, value)).transpose()
}

pub fn word(number: Hex<U256>) -> Word {
    Word::new(number.0.to_be_bytes())
}

pub fn list<T: Copy>(items: &[Hex<T>]) -> List<T> {
    List::new(items.iter().map(|item| item.0).collect())
}
