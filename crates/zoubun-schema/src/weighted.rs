//! Weighted batches: rows that each carry how often they are added or removed.
//!
//! `_weight` is the last column, so every payload column keeps the offset it has without it, and it
//! is never null, so a reader needs no null check. Both operations here keep the payload columns as
//! they are: the result points to the same arrays.

use std::sync::Arc;

use arrow_array::{
    Int64Array,
    RecordBatch,
    cast::AsArray as _,
    types::Int64Type,
};
use arrow_schema::{
    DataType,
    Schema,
};

use crate::{
    reserved,
    weight::{
        self,
        Weight,
    },
};

/// Checks that a schema ends in the `_weight` column of [`weight::FIELD`].
///
/// # Errors
///
/// Returns the first violation, in the order of the variants of [`WeightContractError`].
pub fn validate(schema: &Schema) -> Result<(), WeightContractError> {
    // The first column of that name, so a second one makes the first fail as not last.
    let Some((index, field)) = schema.column_with_name(weight::NAME) else {
        return Err(WeightContractError::Missing);
    };
    if *field.data_type() != weight::data_type() {
        return Err(WeightContractError::WrongType(field.data_type().clone()));
    }
    if field.is_nullable() {
        return Err(WeightContractError::Nullable);
    }
    if !reserved::is_reserved(field) {
        return Err(WeightContractError::NotReserved);
    }
    let columns = schema.fields().len();
    if index + 1 != columns {
        return Err(WeightContractError::NotLast { index, columns });
    }
    Ok(())
}

/// How a schema breaks the contract of a weighted batch.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum WeightContractError {
    /// No column is named `_weight`
    ///
    /// The batch holds plain rows. [`append_weight`] turns them into insertions.
    #[error("the schema has no '_weight' column")]
    Missing,

    /// The column does not hold `Int64`
    #[error("the '_weight' column has type {0}, not Int64")]
    WrongType(DataType),

    /// The column may hold nulls
    ///
    /// A null has no multiplicity, and readers do not look for one.
    #[error("the '_weight' column is nullable")]
    Nullable,

    /// The column lacks the metadata entry of a reserved column
    ///
    /// Either a user named a payload column `_weight`, or a step on the way dropped the metadata.
    #[error("the '_weight' column is not marked as reserved")]
    NotReserved,

    /// Another column follows
    ///
    /// Occurs too when a schema has two columns named `_weight`.
    #[error("the '_weight' column is at index {index} of {columns} columns, not last")]
    NotLast {
        /// Where the first `_weight` column is
        index: usize,
        /// How many columns the schema has
        columns: usize,
    },
}

/// Turns plain rows into insertions: adds `_weight` as the last column, with the value 1.
///
/// The metadata of the schema and of every field is kept.
///
/// # Errors
///
/// Fails if a column is already named `_weight`, whether or not it is a valid weight.
pub fn append_weight(batch: &RecordBatch) -> Result<RecordBatch, WeightExistsError> {
    let schema = batch.schema_ref();
    if schema.column_with_name(weight::NAME).is_some() {
        return Err(WeightExistsError);
    }

    let fields = schema
        .fields()
        .iter()
        .chain([&*weight::FIELD])
        .cloned()
        .collect::<Vec<_>>();
    let weighted = Schema::new_with_metadata(fields, schema.metadata().clone());

    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(Int64Array::from_value(
        Weight::INSERT.get(),
        batch.num_rows(),
    )));

    // SAFETY: the payload columns already form a batch with these fields, and the added column has
    // the type of its field, no nulls and one value per row.
    let weighted = RecordBatch::try_new(Arc::new(weighted), columns)
        .expect("a valid batch with a weight per row should be valid");
    Ok(weighted)
}

/// The batch already has a column named `_weight`
///
/// Occurs when the rows are weighted already, or when the source has a column of that name.
#[derive(Debug, thiserror::Error)]
#[error("the batch already has a '_weight' column")]
pub struct WeightExistsError;

/// Turns changes into the changes that cancel them: every weight becomes its opposite.
///
/// The schema is the same one, not an equal one.
///
/// # Errors
///
/// Fails if the batch is not weighted, or if a weight has no opposite. No partial result exists.
pub fn negate_weight(batch: &RecordBatch) -> Result<RecordBatch, NegateWeightError> {
    validate(batch.schema_ref()).map_err(NegateWeightError::Contract)?;

    let last = batch.num_columns() - 1;
    let negated = batch
        .column(last)
        .as_primitive::<Int64Type>()
        .values()
        .iter()
        .enumerate()
        .map(|(row, multiplicity)| {
            Weight::new(*multiplicity)
                .checked_neg()
                .map(Weight::get)
                .ok_or(NegateWeightError::Overflow { row })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let mut columns = batch.columns().to_vec();
    columns[last] = Arc::new(Int64Array::from(negated));

    // SAFETY: only the weights were replaced, by as many values of the same type and no nulls.
    let negated = RecordBatch::try_new(batch.schema(), columns)
        .expect("a valid batch with other weights should be valid");
    Ok(negated)
}

/// Errors returned by [`negate_weight`].
#[derive(Debug, thiserror::Error)]
pub enum NegateWeightError {
    /// The batch breaks the contract that [`validate`] checks
    #[error("the batch is not weighted")]
    Contract(#[source] WeightContractError),

    /// A weight is the minimum `Int64`, whose opposite does not fit
    ///
    /// No source delivers a row that many times, so the weights are corrupt.
    #[error("the weight of row {row} is the minimum Int64 and cannot be negated")]
    Overflow {
        /// The first such row, counted from the start of the batch
        row: usize,
    },
}
