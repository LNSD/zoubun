//! Configurations of tables, and what of a record is in them.

use arrow_array::RecordBatch;
use zoubun_extractor_evm_rpc::{
    RowKind,
    TableConfig,
};

/// The tables `blocks`, `transactions` and `logs`, with their default schemas.
pub fn defaults() -> Vec<TableConfig> {
    let kinds = [
        ("blocks", RowKind::Block),
        ("transactions", RowKind::Transaction),
        ("logs", RowKind::Log),
    ];
    let table = |(name, kind): (&str, RowKind)| TableConfig {
        name: name.parse().expect("the name should be valid"),
        kind,
        schema: kind.schema(),
    };
    kinds.map(table).into()
}

/// The table `traces`, with its default schema.
pub fn traces() -> TableConfig {
    let kind = RowKind::Trace;
    TableConfig {
        name: "traces".parse().expect("the name should be valid"),
        kind,
        schema: kind.schema(),
    }
}

/// A table with some of the default columns, in the order given.
///
/// # Panics
///
/// When the name is not valid, or the default schema lacks a column.
pub fn with_columns(name: &str, kind: RowKind, columns: &[&str]) -> TableConfig {
    let all = kind.schema();
    let places = columns.iter().map(|column| all.index_of(column));
    let places: Result<Vec<_>, _> = places.collect();
    let places = places.expect("the default schema should have the column");
    let schema = all.project(&places).expect("the places should be known");
    TableConfig {
        name: name.parse().expect("the name should be valid"),
        kind,
        schema: schema.into(),
    }
}

/// The columns that `table` has, by their names, of a batch with all of them.
pub(crate) fn project(batch: &RecordBatch, table: &TableConfig) -> RecordBatch {
    let columns = table.schema.fields().iter();
    let columns = columns.map(|field| batch.schema_ref().index_of(field.name()));
    let columns: Result<Vec<_>, _> = columns.collect();
    let columns = columns.expect("a record should have the column");
    let projected = batch.project(&columns);
    projected.expect("the places should be known")
}
