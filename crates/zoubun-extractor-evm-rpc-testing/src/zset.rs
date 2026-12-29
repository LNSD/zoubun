//! What a table holds, whatever the changes that led to it.

use std::collections::BTreeMap;

use arrow_array::{
    RecordBatch,
    cast::AsArray as _,
    types::Int64Type,
};
use arrow_cast::{
    cast,
    display::{
        ArrayFormatter,
        FormatOptions,
    },
};
use arrow_schema::DataType;

/// The sum of the weights per distinct row, without those that are 0. A row is the text of all its
/// columns but the weight.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ZSet(BTreeMap<String, i64>);

impl ZSet {
    /// Adds the rows of a weighted batch.
    ///
    /// # Panics
    ///
    /// When the last column is not an `Int64`.
    pub fn add(&mut self, batch: &RecordBatch) {
        for (row, weight) in weighted_rows(batch) {
            self.add_row(row, weight);
        }
    }

    /// Adds each row of a batch without weights once.
    pub fn insert(&mut self, batch: &RecordBatch) {
        for row in rows(batch) {
            self.add_row(row, 1);
        }
    }

    /// How many distinct rows there are.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether every row was taken back.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn add_row(&mut self, row: String, weight: i64) {
        let sum = self.0.entry(row).or_default();
        *sum += weight;
        // Only the row that was just changed can have become 0.
        if *sum == 0 {
            self.0.retain(|_, sum| *sum != 0);
        }
    }
}

/// The rows of a weighted batch and their weights, in the order of the batch.
///
/// # Panics
///
/// When the last column is not an `Int64`.
pub fn weighted_rows(batch: &RecordBatch) -> Vec<(String, i64)> {
    let columns = batch.num_columns() - 1;
    let weights = batch.column(columns).as_primitive::<Int64Type>().values();
    let rows = texts(batch, columns).into_iter();
    rows.zip(weights.iter().copied()).collect()
}

/// The rows of a batch without weights, as [`weighted_rows`] gives them.
pub fn rows(batch: &RecordBatch) -> Vec<String> {
    texts(batch, batch.num_columns())
}

fn texts(batch: &RecordBatch, columns: usize) -> Vec<String> {
    let options = FormatOptions::default().with_null("null");
    // Arrow prints no named time zone here, so a time is compared as its number.
    let columns = batch.columns()[..columns].iter().map(|column| {
        if matches!(column.data_type(), DataType::Timestamp(..)) {
            return cast(column, &DataType::Int64).expect("a time should be a number");
        }
        column.clone()
    });
    let columns: Vec<_> = columns.collect();
    let columns: Vec<_> = columns
        .iter()
        .map(|column| ArrayFormatter::try_new(column, &options).expect("a column should print"))
        .collect();
    let row = |row| {
        let values = columns.iter().map(|column| column.value(row).to_string());
        values.collect::<Vec<_>>().join("|")
    };
    (0..batch.num_rows()).map(row).collect()
}
