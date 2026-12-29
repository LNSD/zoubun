//! What a table is, as a caller configures it, and what a block has for it.

use arrow_array::RecordBatch;
use arrow_schema::{
    Schema,
    SchemaRef,
};
use zoubun_diff::chain;
use zoubun_table_manager::TableName;

use crate::{
    catalog::{
        self,
        Field,
    },
    link::Link,
};

/// A table that is kept of the chain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableConfig {
    /// The name by which it is created and found again.
    pub name: TableName,
    /// What it has a row for. A table that exists must keep it, which nothing can check: the stored
    /// table has only its columns.
    pub kind: RowKind,
    /// The columns, without `_weight`. Each is a field of the [catalog](crate#the-fields) with the
    /// type and nullability that it has there. The first three are `block_num`, `block_hash` and
    /// `timestamp`, in this order.
    pub schema: SchemaRef,
}

/// What a table has one row for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowKind {
    /// Each block
    Block,
    /// Each transaction, with its outcome
    Transaction,
    /// Each event that a contract emitted
    Log,
    /// Each call, contract creation and self-destruct in a transaction, and each reward
    ///
    /// Only for a node that serves [`trace_block`](crate#what-traces-need).
    Trace,
}

impl RowKind {
    /// The default schema: every field of the [catalog](crate#the-fields), in its order.
    pub fn schema(self) -> SchemaRef {
        let fields: Vec<_> = self.fields().iter().map(Field::to_arrow).collect();
        Schema::new(fields).into()
    }

    pub(crate) fn fields(self) -> &'static [Field] {
        match self {
            Self::Block => &catalog::BLOCK,
            Self::Transaction => &catalog::TRANSACTION,
            Self::Log => &catalog::LOG,
            Self::Trace => &catalog::TRACE,
        }
    }
}

/// A block with its rows for every table, without `_weight`.
#[derive(Debug, Clone)]
pub struct BlockRows {
    pub link: Link,
    /// In the order of the configured tables. `None` where the block has no row.
    pub rows: Vec<Option<RecordBatch>>,
}

impl BlockRows {
    /// The part of the table at `table`.
    pub fn of(&self, table: usize) -> chain::Block<Link> {
        chain::Block {
            link: self.link,
            rows: self.rows[table].clone(),
        }
    }
}
