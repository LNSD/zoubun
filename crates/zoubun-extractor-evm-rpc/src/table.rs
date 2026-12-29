//! The three tables that are kept of a chain.

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use zoubun_diff::chain;
use zoubun_schema::{
    block::{
        block_num,
        timestamp,
    },
    typed_arrow::schema::SchemaMeta as _,
    weighted::append_weight,
};
use zoubun_table_manager::TableName;
use zoubun_table_zail::TableDeclaration;

use crate::{
    link::Link,
    records::{
        Block,
        Log,
        Transaction,
        to_batch,
    },
};

/// One of the tables of a chain. Each is committed on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Table {
    /// One row per block: [`Block`]
    Blocks,
    /// One row per transaction, with its outcome: [`Transaction`]
    Transactions,
    /// One row per event: [`Log`]
    Logs,
}

impl Table {
    /// Every table. What there is one of for each, is in this order.
    pub(crate) const ALL: [Self; 3] = [Self::Blocks, Self::Transactions, Self::Logs];

    /// The place of the table in [`ALL`](Self::ALL).
    pub(crate) const fn index(self) -> usize {
        match self {
            Self::Blocks => 0,
            Self::Transactions => 1,
            Self::Logs => 2,
        }
    }

    /// The columns of a row, without `_weight`.
    pub fn schema(self) -> SchemaRef {
        match self {
            Self::Blocks => Block::schema(),
            Self::Transactions => Transaction::schema(),
            Self::Logs => Log::schema(),
        }
    }

    /// What the table is created with, under `name`.
    pub fn declaration(self, name: &TableName) -> TableDeclaration {
        let empty = match self {
            Self::Blocks => to_batch::<Block>(Vec::new()),
            Self::Transactions => to_batch::<Transaction>(Vec::new()),
            Self::Logs => to_batch::<Log>(Vec::new()),
        };
        // SAFETY: none of the three records has a field of that name.
        let weighted = append_weight(&empty).expect("a record should have no weight");
        TableDeclaration {
            name: name.to_string(),
            schema: weighted.schema(),
            stats_columns: vec![block_num::NAME.to_owned(), timestamp::NAME.to_owned()],
        }
    }
}

impl std::fmt::Display for Table {
    /// Formats what the table holds.
    ///
    /// ```
    /// # use zoubun_extractor_evm_rpc::Table;
    /// assert_eq!(Table::Transactions.to_string(), "transactions");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Blocks => "blocks",
            Self::Transactions => "transactions",
            Self::Logs => "logs",
        })
    }
}

/// A block with its rows for every table, without `_weight`.
#[derive(Debug, Clone)]
pub struct BlockRows {
    pub link: Link,
    rows: [Option<RecordBatch>; 3],
}

impl BlockRows {
    /// `rows` are in the order of [`Table::ALL`].
    pub const fn new(link: Link, rows: [Option<RecordBatch>; 3]) -> Self {
        Self { link, rows }
    }

    /// The part of one table.
    pub fn of(&self, table: Table) -> chain::Block<Link> {
        chain::Block {
            link: self.link,
            rows: self.rows[table.index()].clone(),
        }
    }
}
