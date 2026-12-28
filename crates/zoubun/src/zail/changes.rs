//! The stored rows as they are.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::{
        Session,
        TableProvider,
    },
    common::Result,
    logical_expr::{
        Expr,
        TableProviderFilterPushDown,
        TableType,
    },
    physical_plan::ExecutionPlan,
};
use zoubun_file_store::meta::Seq;
use zoubun_table_zail::{
    FileRef,
    ReadError,
    Table,
};

use super::{
    scan::{
        Order,
        Scan,
        pushdown,
    },
    version::Version,
};

/// The rows that turn one version of a table into a later one, as they are stored.
///
/// Its scan has one partition, which returns the rows in the order of the log: by commit, by file in
/// a commit, and by row in a file. SQL promises no order without `ORDER BY`, and a plan that spreads
/// the rows over several partitions, for example to filter them, loses it. With
/// `datafusion.execution.target_partitions` at 1 it is kept.
#[derive(Debug, Clone)]
pub struct Changes {
    table: Arc<Table>,
    files: Vec<FileRef>,
}

impl Changes {
    /// The changes of the commits after `from`, up to and including `to`. Does no I/O.
    ///
    /// All changes of a table are those after [`FIRST`](zoubun_table_zail::entry::FIRST).
    ///
    /// # Errors
    ///
    /// Fails if `to` is above the head that `table` knows, or below `from`.
    pub fn try_new(table: &Table, from: Seq, to: Version) -> Result<Self, ReadError> {
        let files = table.files(from, to.resolve(table))?;
        Ok(Self {
            table: Arc::new(table.clone()),
            files,
        })
    }
}

#[async_trait]
impl TableProvider for Changes {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.table.schema())
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let scan = Scan {
            table: &self.table,
            files: &self.files,
            order: Order::Log,
            projection,
            limit,
        };
        scan.plan(state, filters)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|filter| pushdown(filter)).collect())
    }
}
