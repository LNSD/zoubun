//! The contract of a weighted batch, and the two operations that keep it.

use std::{
    collections::HashMap,
    sync::Arc,
};

use arrow_array::{
    ArrayRef,
    Int64Array,
    RecordBatch,
    RecordBatchOptions,
    StringArray,
    UInt64Array,
    cast::AsArray as _,
    types::Int64Type,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    SchemaRef,
};

use crate::{
    reserved,
    weighted::{
        NegateWeightError,
        WeightContractError,
        append_weight,
        negate_weight,
        validate,
    },
};

mod contract {
    use super::*;

    #[test]
    fn is_reserved_with_name_or_other_value_alone_returns_false() {
        //* Given
        let plain = Field::new("_mine", DataType::Int64, false);
        let denied = plain.clone().with_metadata(entry("reserved", "false"));

        //* When
        let reserved = [&plain, &denied].map(reserved::is_reserved);

        //* Then
        assert_eq!(reserved, [false, false], "only the entry should count");
    }

    #[test]
    fn validate_with_trailing_weight_succeeds() {
        //* Given
        let schema = Schema::new(vec![amount(), stored_weight()]);

        //* When
        let result = validate(&schema);

        //* Then
        assert_eq!(result, Ok(()), "the pinned field should be the weight");
    }

    #[test]
    fn validate_with_one_violation_each_returns_its_variant() {
        //* Given
        let unmarked = stored_weight().with_metadata(HashMap::new());
        let schemas = [
            vec![amount()],
            vec![amount(), stored_weight().with_data_type(DataType::Int32)],
            vec![amount(), stored_weight().with_nullable(true)],
            vec![amount(), unmarked],
            vec![stored_weight(), amount(), recipient()],
            vec![stored_weight(), amount(), stored_weight()],
        ]
        .map(Schema::new);

        //* When
        let results = schemas.each_ref().map(validate);

        //* Then
        let not_last = || WeightContractError::NotLast {
            index: 0,
            columns: 3,
        };
        let expected = [
            WeightContractError::Missing,
            WeightContractError::WrongType(DataType::Int32),
            WeightContractError::Nullable,
            WeightContractError::NotReserved,
            not_last(),
            not_last(),
        ]
        .map(Err);
        assert_eq!(results, expected, "each violation should have its variant");
    }
}

mod appending {
    use super::*;

    #[test]
    fn append_weight_with_plain_rows_adds_only_a_trailing_one() {
        //* Given
        let batch = transfers();

        //* When
        let result = append_weight(&batch);

        //* Then
        let weighted = result.expect("plain rows should take a weight");
        assert_eq!(weighted.schema(), weighted_schema(), "metadata should stay");
        assert_shares_payload(&weighted, &batch);
        assert_eq!(weights(&weighted), [1, 1, 1], "every row is inserted once");
    }

    #[test]
    fn append_weight_with_rows_of_no_columns_weighs_each_row() {
        //* Given
        let batch = RecordBatch::try_new_with_options(
            Arc::new(Schema::empty()),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(2)),
        )
        .expect("a batch may have rows and no columns");

        //* When
        let result = append_weight(&batch);

        //* Then
        let weighted = result.expect("rows without columns should take a weight");
        assert_eq!(weights(&weighted), [1, 1], "no row should be lost");
    }

    #[test]
    fn append_weight_with_column_of_that_name_fails() {
        //* Given
        let mine = Field::new("_weight", DataType::UInt64, false);
        let column = Arc::new(UInt64Array::from(vec![70])) as ArrayRef;
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![mine])), vec![column])
            .expect("the user's batch should be valid");

        //* When
        let result = append_weight(&batch);

        //* Then
        assert!(result.is_err(), "two columns of one name should not exist");
    }
}

mod negating {
    use super::*;

    #[test]
    fn negate_weight_with_appended_batch_changes_only_the_weight() {
        //* Given
        let batch = append_weight(&transfers()).expect("plain rows should take a weight");

        //* When
        let result = negate_weight(&batch);

        //* Then
        let negated = result.expect("insertions should be negated");
        assert_eq!(negated.schema(), weighted_schema(), "metadata should stay");
        assert_shares_payload(&negated, &batch);
        assert_eq!(weights(&negated), [-1, -1, -1], "each row is removed once");
        assert_eq!(weights(&batch), [1, 1, 1], "the input should not change");
    }

    #[test]
    fn negate_weight_with_mixed_weights_returns_each_opposite() {
        //* Given
        let batch = with_weights([-2, 0, i64::MAX]);

        //* When
        let result = negate_weight(&batch);

        //* Then
        let negated = result.expect("every weight here has an opposite");
        assert_eq!(
            weights(&negated),
            [2, 0, -i64::MAX],
            "the stored weights should be negated, not replaced"
        );
    }

    #[test]
    fn negate_weight_with_slice_negates_its_rows() {
        //* Given
        let batch = with_weights([i64::MIN, 5, 6]).slice(1, 2);

        //* When
        let result = negate_weight(&batch);

        //* Then
        let negated = result.expect("the minimum is outside the slice");
        assert_eq!(weights(&negated), [-5, -6], "the offset should count");
    }

    #[test]
    fn negate_weight_with_minimum_weight_fails() {
        //* Given
        let batch = with_weights([1, i64::MIN, 1]);

        //* When
        let result = negate_weight(&batch);

        //* Then
        let error = result.expect_err("the minimum has no opposite");
        assert!(
            matches!(error, NegateWeightError::Overflow { row: 1 }),
            "expected Overflow at row 1, got {error:?}"
        );
    }

    #[test]
    fn negate_weight_with_plain_rows_fails() {
        //* Given
        let batch = transfers();

        //* When
        let result = negate_weight(&batch);

        //* Then
        let error = result.expect_err("plain rows have nothing to negate");
        assert!(
            matches!(
                error,
                NegateWeightError::Contract(WeightContractError::Missing)
            ),
            "expected Contract, got {error:?}"
        );
    }
}

/// The weight as stored files have it, written out instead of taken from the crate.
fn stored_weight() -> Field {
    Field::new("_weight", DataType::Int64, false).with_metadata(entry("reserved", "true"))
}

fn amount() -> Field {
    Field::new("amount", DataType::UInt64, false).with_metadata(entry("unit", "wei"))
}

fn recipient() -> Field {
    Field::new("to", DataType::Utf8, true)
}

fn entry(key: &str, value: &str) -> HashMap<String, String> {
    HashMap::from([(key.to_owned(), value.to_owned())])
}

fn schema_of(fields: Vec<Field>) -> SchemaRef {
    Arc::new(Schema::new_with_metadata(fields, entry("chain", "test")))
}

fn weighted_schema() -> SchemaRef {
    schema_of(vec![recipient(), amount(), stored_weight()])
}

fn payload() -> Vec<ArrayRef> {
    vec![
        Arc::new(StringArray::from(vec![Some("alice"), None, Some("bob")])),
        Arc::new(UInt64Array::from(vec![70, 20, u64::MAX])),
    ]
}

fn transfers() -> RecordBatch {
    RecordBatch::try_new(schema_of(vec![recipient(), amount()]), payload())
        .expect("the transfers should form a batch")
}

fn with_weights(weights: [i64; 3]) -> RecordBatch {
    let mut columns = payload();
    columns.push(Arc::new(Int64Array::from(weights.to_vec())));
    RecordBatch::try_new(weighted_schema(), columns).expect("the changes should form a batch")
}

fn weights(batch: &RecordBatch) -> &[i64] {
    batch
        .column_by_name("_weight")
        .expect("the batch should be weighted")
        .as_primitive::<Int64Type>()
        .values()
}

fn assert_shares_payload(actual: &RecordBatch, original: &RecordBatch) {
    assert_eq!(actual.num_columns(), 3, "two columns and the weight");
    for index in 0..2 {
        assert!(
            Arc::ptr_eq(actual.column(index), original.column(index)),
            "payload column {index} should be shared, not copied"
        );
    }
}
