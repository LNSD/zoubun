//! The tables as changes: an insertion and the retraction that cancels it.

use std::sync::Arc;

use arrow_array::{
    Int64Array,
    RecordBatch,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
};
use zoubun_schema::weighted::{
    append_weight,
    negate_weight,
};

use super::fixtures;
use crate::records::to_batch;

#[test]
fn append_weight_with_each_table_adds_only_the_last_column() {
    //* Given
    for batch in tables() {
        let mut fields = batch.schema().fields().to_vec();
        fields.push(Arc::new(
            Field::new("_weight", DataType::Int64, false)
                .with_metadata([("reserved".to_owned(), "true".to_owned())]),
        ));
        let expected = Schema::new_with_metadata(fields, batch.schema().metadata().clone());

        //* When
        let result = append_weight(&batch);

        //* Then
        let inserted = result.expect("a table should have no weight of its own");
        assert_eq!(
            *inserted.schema(),
            expected,
            "the metadata should be kept and the weight reserved"
        );
        assert_eq!(payload(&inserted), batch, "the rows should be unchanged");
        assert_eq!(weights(&inserted), vec![1; batch.num_rows()]);
    }
}

#[test]
fn negate_weight_with_each_table_changes_only_the_weight() {
    //* Given
    for batch in tables() {
        let inserted = append_weight(&batch).expect("a table should have no weight of its own");

        //* When
        let result = negate_weight(&inserted);

        //* Then
        let retracted = result.expect("a weight of 1 should have an opposite");
        assert_eq!(
            retracted.schema(),
            inserted.schema(),
            "the schema should be the same"
        );
        assert_eq!(payload(&retracted), batch, "the rows should be unchanged");
        assert_eq!(weights(&retracted), vec![-1; batch.num_rows()]);
    }
}

/// A batch of each table, with metadata on the schema that has to survive.
fn tables() -> [RecordBatch; 3] {
    [
        to_batch(fixtures::blocks()),
        to_batch(fixtures::transactions()),
        to_batch(fixtures::logs()),
    ]
    .map(|batch| {
        let metadata = [("network".to_owned(), "test".to_owned())];
        let schema = Schema::clone(&batch.schema()).with_metadata(metadata);
        batch
            .with_schema(Arc::new(schema))
            .expect("more metadata should fit any batch")
    })
}

/// Every column but the last.
fn payload(batch: &RecordBatch) -> RecordBatch {
    let columns = (0..batch.num_columns() - 1).collect::<Vec<_>>();
    batch
        .project(&columns)
        .expect("the columns should be in the batch")
}

fn weights(batch: &RecordBatch) -> Vec<i64> {
    batch
        .columns()
        .last()
        .and_then(|column| column.as_any().downcast_ref::<Int64Array>())
        .expect("the last column should hold weights")
        .values()
        .to_vec()
}
