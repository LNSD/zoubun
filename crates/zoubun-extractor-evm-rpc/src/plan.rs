//! What a run asks for and what it makes of the answers, decided once at its start.
//!
//! The configured schemas are compared with the [catalog](crate::catalog) here and nowhere else. No
//! later step looks at a name, or decides for a block what a table needs.

use std::collections::BTreeSet;

use arrow_array::RecordBatch;
use arrow_schema::{
    DataType,
    SchemaRef,
};
use zoubun_schema::{
    block::{
        block_hash,
        block_num,
        timestamp,
    },
    weight,
    weighted::append_weight,
};
use zoubun_table_manager::TableName;
use zoubun_table_zail::TableDeclaration;

use crate::{
    catalog::{
        ContentError,
        Field,
        Method,
    },
    decode::{
        Calls,
        Extracted,
    },
    table::{
        BlockRows,
        RowKind,
        TableConfig,
    },
};

/// The columns that every table begins with, in this order. The bounded ones are among them.
const SHARED: [&str; 3] = [block_num::NAME, block_hash::NAME, timestamp::NAME];

/// The columns whose bounds the files of every table keep.
const BOUNDED: [&str; 2] = [block_num::NAME, timestamp::NAME];

/// The pipeline of one run. It does not change while it runs.
#[derive(Debug, PartialEq)]
pub struct Plan {
    pub calls: Calls,
    /// In the order of the configuration. What there is one of for each table, is in this order.
    pub tables: Vec<TablePlan>,
}

/// How the rows of one table are made.
#[derive(Debug, PartialEq)]
pub struct TablePlan {
    pub name: TableName,
    pub kind: RowKind,
    /// Without `_weight`.
    pub schema: SchemaRef,
    /// The source of each column of the schema, in its order.
    pub columns: Vec<&'static Field>,
}

impl Plan {
    /// Looks up every column, and derives what has to be asked for.
    pub fn new(tables: &[TableConfig]) -> Result<Self, PlanError> {
        if tables.is_empty() {
            return Err(PlanError::NoTables);
        }
        let mut names = BTreeSet::new();
        if let Some(twice) = tables.iter().find(|table| !names.insert(&table.name)) {
            let table = twice.name.clone();
            return Err(PlanError::DuplicateTable { table });
        }
        let tables = tables.iter().map(TablePlan::new);
        let tables = tables.collect::<Result<Vec<_>, _>>()?;
        let has = |kind| tables.iter().any(|table| table.kind == kind);
        let mut columns = tables.iter().flat_map(|table| &table.columns);
        let calls = Calls {
            whole_transactions: has(RowKind::Transaction),
            // Without them it is not known how many rows a table of logs has.
            receipts: has(RowKind::Log)
                || columns.any(|column| column.method == Method::GetReceipts),
            // No other kind of row has a field of them.
            traces: has(RowKind::Trace),
        };
        Ok(Self { calls, tables })
    }

    /// The rows that a block has for each table.
    pub fn rows(&self, block: &Extracted) -> Result<BlockRows, ContentError> {
        let rows = self.tables.iter().map(|table| table.rows(block));
        Ok(BlockRows {
            link: block.header.link(),
            rows: rows.collect::<Result<_, _>>()?,
        })
    }
}

impl TablePlan {
    fn new(config: &TableConfig) -> Result<Self, PlanError> {
        let TableConfig { name, kind, schema } = config;
        let table = || name.clone();
        if schema.fields().is_empty() {
            return Err(PlanError::NoColumns { table: table() });
        }
        let mut columns: Vec<&Field> = Vec::new();
        for given in schema.fields() {
            let column = given.name().clone();
            if column == weight::NAME {
                return Err(PlanError::Weight { table: table() });
            }
            let mut fields = kind.fields().iter();
            let Some(field) = fields.find(|field| field.name == column) else {
                let (table, rows) = (table(), *kind);
                return Err(PlanError::UnknownColumn {
                    table,
                    column,
                    rows,
                });
            };
            if columns.contains(&field) {
                let table = table();
                return Err(PlanError::DuplicateColumn { table, column });
            }
            if *given.data_type() != field.data_type() {
                return Err(PlanError::WrongType {
                    table: table(),
                    column,
                    expected: field.data_type(),
                    given: given.data_type().clone(),
                });
            }
            if given.is_nullable() != field.nullable {
                return Err(PlanError::WrongNullability {
                    table: table(),
                    column,
                    expected: field.nullable,
                });
            }
            columns.push(field);
        }
        for (place, column) in SHARED.into_iter().enumerate() {
            if columns.get(place).is_none_or(|field| field.name != column) {
                return Err(PlanError::SharedColumn {
                    table: table(),
                    column,
                    place: place + 1,
                });
            }
        }
        Ok(Self {
            name: name.clone(),
            kind: *kind,
            schema: SchemaRef::clone(schema),
            columns,
        })
    }

    /// What the table is created with.
    pub fn declaration(&self) -> TableDeclaration {
        let empty = RecordBatch::new_empty(SchemaRef::clone(&self.schema));
        // SAFETY: no field of the catalog has that name.
        let weighted = append_weight(&empty).expect("a planned table should have no weight");
        TableDeclaration {
            name: self.name.to_string(),
            schema: weighted.schema(),
            stats_columns: BOUNDED.map(str::to_owned).into(),
        }
    }

    fn rows(&self, block: &Extracted) -> Result<Option<RecordBatch>, ContentError> {
        let columns = self.columns.iter().map(|field| field.convert(block));
        let columns = columns.collect::<Result<_, _>>()?;
        // SAFETY: each column has the type and nullability of its field, which are those of the
        // schema, and one value for each row of the block.
        let rows = RecordBatch::try_new(SchemaRef::clone(&self.schema), columns)
            .expect("the columns should fit the schema");
        Ok((rows.num_rows() > 0).then_some(rows))
    }
}

/// The configured tables cannot be made of the fields that there are.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum PlanError {
    /// The list of tables is empty
    #[error("no table is configured")]
    NoTables,

    /// Two tables have one name
    #[error("table {table} is configured twice")]
    DuplicateTable {
        /// The name
        table: TableName,
    },

    /// A schema is empty
    #[error("table {table} has no column")]
    NoColumns {
        /// The table
        table: TableName,
    },

    /// A schema has the column that every stored table gets by itself
    #[error("table {table} has a column '_weight', which is added to every table")]
    Weight {
        /// The table
        table: TableName,
    },

    /// The catalog has no such field for this kind of row
    #[error("column '{column}' of table {table} is not a field of a {rows:?}")]
    UnknownColumn {
        /// The table
        table: TableName,
        /// The column
        column: String,
        /// What the table has rows for
        rows: RowKind,
    },

    /// A schema names a field twice
    #[error("column '{column}' of table {table} is there twice")]
    DuplicateColumn {
        /// The table
        table: TableName,
        /// The column
        column: String,
    },

    /// The field has another type
    ///
    /// Nothing converts between types. The schema has to state the one of the catalog.
    #[error("column '{column}' of table {table} has type {given}, and the field has {expected}")]
    WrongType {
        /// The table
        table: TableName,
        /// The column
        column: String,
        /// The type in the catalog
        expected: DataType,
        /// The type in the schema
        given: DataType,
    },

    /// The field is nullable and the column is not, or the other way round
    #[error("column '{column}' of table {table} must have nullable = {expected}")]
    WrongNullability {
        /// The table
        table: TableName,
        /// The column
        column: String,
        /// Whether the field can be null
        expected: bool,
    },

    /// The schema does not begin with the columns that all tables share
    ///
    /// Occurs when one of them is missing, and when it is at another place.
    #[error("column {place} of table {table} must be '{column}', as in every table")]
    SharedColumn {
        /// The table
        table: TableName,
        /// The column that belongs there
        column: &'static str,
        /// Its place in the schema, from 1
        place: usize,
    },
}
