//! What is asked for and converted, for a configuration.

use crate::{
    catalog::Field,
    decode::Calls,
    plan::{
        Plan,
        TablePlan,
    },
    table::{
        RowKind,
        TableConfig,
    },
};

/// A table with some of the default columns, in the order given.
pub fn with_columns(kind: RowKind, columns: &[&str]) -> TableConfig {
    let all = kind.schema();
    let places = columns.iter().map(|column| all.index_of(column));
    let places: Vec<_> = places
        .collect::<Result<_, _>>()
        .expect("the default schema should have the column");
    let schema = all.project(&places).expect("the places should be known");
    TableConfig {
        name: "some".parse().expect("the name should be valid"),
        kind,
        schema: schema.into(),
    }
}

/// The plan of a table whose columns are `columns`.
fn planned(config: &TableConfig, columns: Vec<&'static Field>) -> TablePlan {
    TablePlan {
        name: config.name.clone(),
        kind: config.kind,
        schema: config.schema.clone(),
        columns,
    }
}

fn default_table(name: &str, kind: RowKind) -> TableConfig {
    TableConfig {
        name: name.parse().expect("the name should be valid"),
        kind,
        schema: kind.schema(),
    }
}

#[test]
fn new_with_whole_tables_converts_every_field_and_asks_for_what_they_need() {
    let blocks = || default_table("blocks", RowKind::Block);
    let transactions = || default_table("transactions", RowKind::Transaction);
    let logs = || default_table("logs", RowKind::Log);
    let traces = || default_table("traces", RowKind::Trace);
    let cases = [
        (vec![blocks(), transactions(), logs()], (true, true, false)),
        (vec![blocks()], (false, false, false)),
        (vec![transactions()], (true, true, false)),
        (vec![blocks(), logs()], (false, true, false)),
        (vec![traces()], (false, false, true)),
        (vec![transactions(), traces()], (true, true, true)),
    ];
    for (tables, (whole_transactions, receipts, traces)) in cases {
        //* Given
        let every = |table: &TableConfig| planned(table, table.kind.fields().iter().collect());
        let expected = Plan {
            calls: Calls {
                whole_transactions,
                receipts,
                traces,
            },
            tables: tables.iter().map(every).collect(),
        };

        //* When
        let result = Plan::new(&tables);

        //* Then
        assert_eq!(result, Ok(expected), "for {tables:?}");
    }
}

#[test]
fn new_with_some_columns_asks_only_for_what_they_need() {
    let (transaction, log, trace) = (RowKind::Transaction, RowKind::Log, RowKind::Trace);
    let cases = [
        (
            transaction,
            vec!["block_num", "block_hash", "timestamp", "nonce"],
            (true, false, false),
        ),
        (
            transaction,
            vec!["block_num", "block_hash", "timestamp", "status"],
            (true, true, false),
        ),
        // Which logs there are is known from the receipts alone.
        (
            log,
            vec!["block_num", "block_hash", "timestamp"],
            (false, true, false),
        ),
        // And which traces from the traces alone.
        (
            trace,
            vec!["block_num", "block_hash", "timestamp"],
            (false, false, true),
        ),
    ];
    for (kind, columns, (whole_transactions, receipts, traces)) in cases {
        //* Given
        let table = with_columns(kind, &columns);
        let field = |name: &&str| {
            let mut fields = kind.fields().iter();
            let field = fields.find(|field| field.name == *name);
            field.expect("the field should be in the catalog")
        };
        let expected = Plan {
            calls: Calls {
                whole_transactions,
                receipts,
                traces,
            },
            tables: vec![planned(&table, columns.iter().map(field).collect())],
        };

        //* When
        let result = Plan::new(&[table]);

        //* Then
        assert_eq!(result, Ok(expected), "for {columns:?}");
    }
}
