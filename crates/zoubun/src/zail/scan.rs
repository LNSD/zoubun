//! The scan of the files of a table, which both providers read through.

use std::sync::Arc;

use datafusion::{
    catalog::Session,
    common::{
        DFSchema,
        Result,
    },
    config::TableParquetOptions,
    datasource::{
        physical_plan::{
            FileGroup,
            FileScanConfigBuilder,
            ParquetSource,
        },
        source::DataSourceExec,
    },
    logical_expr::{
        Expr,
        TableProviderFilterPushDown,
    },
    physical_expr::conjunction,
    physical_plan::{
        ExecutionPlan,
        Partitioning,
        PhysicalExpr,
        empty::EmptyExec,
    },
};
use zoubun_table_zail::{
    FileRef,
    Table,
};

use super::{
    placeholder,
    pruning,
    reader::{
        TableReaders,
        partitioned,
    },
};

/// Reads the stored rows of some files.
pub(super) struct Scan<'a> {
    pub(super) table: &'a Arc<Table>,
    /// In the order of the log
    pub(super) files: &'a [FileRef],
    pub(super) order: Order,
    /// The columns to return, or `None` for all
    pub(super) projection: Option<&'a [usize]>,
    /// How many rows are enough
    pub(super) limit: Option<usize>,
}

/// In which order a scan returns the rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Order {
    /// That of the log, in one partition
    Log,
    /// Any, in as many partitions as the session wants
    Any,
}

impl Scan<'_> {
    /// Plans the scan. `filters` only spare it work: it can return rows that do not pass them.
    pub(super) fn plan(
        self,
        state: &dyn Session,
        filters: &[Expr],
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let schema = self.table.schema();
        let options = state.default_table_options().parquet;

        let columns = DFSchema::try_from(Arc::clone(schema))?;
        let filters = filters
            .iter()
            .map(|filter| state.create_physical_expr(filter.clone(), &columns))
            .collect::<Result<Vec<_>>>()?;
        let predicate = (!filters.is_empty()).then(|| conjunction(filters));

        let files = match &predicate {
            Some(predicate) if options.global.pruning => {
                pruning::matching(self.files, predicate, schema)?
            }
            _ => self.files.to_vec(),
        };
        if files.is_empty() {
            let projected = match self.projection {
                Some(columns) => Arc::new(schema.project(columns)?),
                None => Arc::clone(schema),
            };
            return Ok(Arc::new(EmptyExec::new(projected)));
        }

        let files = FileGroup::new(files.into_iter().map(partitioned).collect());
        let in_order = self.order == Order::Log;
        let groups = match self.order {
            Order::Log => vec![files],
            Order::Any => files.split_files(state.config().target_partitions()),
        };
        let config = FileScanConfigBuilder::new(
            placeholder::URL.clone(),
            Arc::new(self.source(options, predicate)),
        )
        .with_file_groups(groups)
        .with_preserve_order(in_order)
        // The optimizer splits files over more partitions, unless the scan declares how many it has.
        .with_output_partitioning(in_order.then_some(Partitioning::UnknownPartitioning(1)))
        .with_projection_indices(self.projection.map(<[usize]>::to_vec))?
        .with_limit(self.limit)
        .build();
        placeholder::register(state.runtime_env());
        Ok(DataSourceExec::from_data_source(config))
    }

    fn source(
        &self,
        options: TableParquetOptions,
        predicate: Option<Arc<dyn PhysicalExpr>>,
    ) -> ParquetSource {
        let source = ParquetSource::new(Arc::clone(self.table.schema()))
            .with_table_parquet_options(options)
            .with_parquet_file_reader_factory(Arc::new(TableReaders(Arc::clone(self.table))));
        match predicate {
            Some(predicate) => source.with_predicate(predicate),
            None => source,
        }
    }
}

/// Whether a scan can use `filter`. DataFusion always applies it to the result again.
pub(super) fn pushdown(filter: &Expr) -> TableProviderFilterPushDown {
    // The value of a subquery is not known when the scan is planned.
    if filter.contains_scalar_subquery() || filter.contains_outer() {
        TableProviderFilterPushDown::Unsupported
    } else {
        TableProviderFilterPushDown::Inexact
    }
}
