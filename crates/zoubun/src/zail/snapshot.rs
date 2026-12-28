//! The content of a table at one version.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::{
        Schema,
        SchemaRef,
    },
    catalog::{
        Session,
        TableProvider,
    },
    common::Result,
    functions_aggregate::sum::sum_udaf,
    logical_expr::{
        Expr,
        Operator,
        TableProviderFilterPushDown,
        TableType,
    },
    physical_expr::{
        aggregate::AggregateExprBuilder,
        expressions::{
            Column,
            binary,
            lit,
        },
    },
    physical_plan::{
        ExecutionPlan,
        Partitioning,
        PhysicalExpr,
        aggregates::{
            AggregateExec,
            AggregateMode,
            PhysicalGroupBy,
        },
        filter::FilterExec,
        projection::ProjectionExec,
        repartition::RepartitionExec,
    },
};
use zoubun_schema::weight;
use zoubun_table_zail::{
    FileRef,
    ReadError,
    Table,
    entry::FIRST,
};

use super::{
    retype::{
        Retype,
        without_floats,
    },
    scan::{
        Order,
        Scan,
        pushdown,
    },
    version::Version,
};

/// Each distinct row of one version of a table, once, with the sum of its weights as `_weight`.
///
/// A row whose sum is 0 is not returned. One that is in the table twice is returned once, with the
/// weight 2. A negative sum is returned too: it says that the log retracts more than it inserted.
/// The rows have no order.
///
/// Every column is read, whichever the query asks for, because all of them tell rows apart.
/// A table that has no column but `_weight` cannot be queried in this way: planning fails.
#[derive(Debug, Clone)]
pub struct Snapshot {
    table: Arc<Table>,
    files: Vec<FileRef>,
}

impl Snapshot {
    /// The table at `version`. Does no I/O.
    ///
    /// # Errors
    ///
    /// Fails if `version` is above the head that `table` knows, or is 0.
    pub fn try_new(table: &Table, version: Version) -> Result<Self, ReadError> {
        let files = table.files(FIRST, version.resolve(table))?;
        Ok(Self {
            table: Arc::new(table.clone()),
            files,
        })
    }
}

#[async_trait]
impl TableProvider for Snapshot {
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
        // Says nothing about how many stored rows are enough.
        _limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The stored weights are not those of the snapshot, so a filter on them is not for the scan.
        let filters: Vec<Expr> = filters
            .iter()
            .filter(|filter| !reads_weight(filter))
            .cloned()
            .collect();
        let scan = Scan {
            table: &self.table,
            files: &self.files,
            order: Order::Any,
            projection: None,
            limit: None,
        };
        let stored = scan.plan(state, &filters)?;
        let summed = sum_weights(stored, state.config().target_partitions())?;
        with_fields(summed, self.table.schema(), projection)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let filters = filters.iter().map(|filter| {
            if reads_weight(filter) {
                TableProviderFilterPushDown::Unsupported
            } else {
                pushdown(filter)
            }
        });
        Ok(filters.collect())
    }
}

fn reads_weight(filter: &Expr) -> bool {
    let columns = filter.column_refs();
    columns.iter().any(|column| column.name == weight::NAME)
}

/// Sums the last column per distinct value of the others, and drops the sums that are 0.
///
/// The result has the columns of `stored`, with integers in the place of floats.
fn sum_weights(
    stored: Arc<dyn ExecutionPlan>,
    partitions: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let stored = floats_as_integers(stored)?;
    let schema = stored.schema();
    let weight = schema.fields().len() - 1;
    let payload = || (0..weight).map(|index| (column(&schema, index), name(&schema, index)));

    let group = Arc::new(PhysicalGroupBy::new_single(payload().collect()));
    let sum = AggregateExprBuilder::new(sum_udaf(), vec![column(&schema, weight)])
        .schema(Arc::clone(&schema))
        .alias(weight::NAME)
        .build()?;
    let sum = vec![Arc::new(sum)];
    let partial = AggregateExec::try_new(
        AggregateMode::Partial,
        Arc::clone(&group),
        sum.clone(),
        vec![None],
        stored,
        Arc::clone(&schema),
    )?;
    // The indices are also right after the partial sums, which have the same columns in front.
    let by_row = Partitioning::Hash(payload().map(|(column, _)| column).collect(), partitions);
    let total = AggregateExec::try_new(
        AggregateMode::FinalPartitioned,
        group.as_final(),
        sum,
        vec![None],
        Arc::new(RepartitionExec::try_new(Arc::new(partial), by_row)?),
        Arc::clone(&schema),
    )?;

    let total = Arc::new(total);
    let sums = column(&total.schema(), weight);
    let present = binary(sums, Operator::NotEq, lit(0_i64), &total.schema())?;
    Ok(Arc::new(FilterExec::try_new(present, total)?))
}

/// Replaces the columns that hold floats, if there are any.
fn floats_as_integers(stored: Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = stored.schema();
    let integers = schema.fields().iter().map(|field| {
        let data_type = without_floats(field.data_type());
        field.as_ref().clone().with_data_type(data_type)
    });
    let integers = Schema::new(integers.collect::<Vec<_>>());
    if integers.fields() == schema.fields() {
        return Ok(stored);
    }
    with_fields(stored, &integers, None)
}

/// Selects the projected columns, as the fields of `declared`, whose types have the same layouts.
fn with_fields(
    input: Arc<dyn ExecutionPlan>,
    declared: &Schema,
    projection: Option<&[usize]>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let schema = input.schema();
    let every: Vec<usize> = (0..declared.fields().len()).collect();
    let columns = projection.unwrap_or(&every).iter().map(|index| {
        let field = &declared.fields()[*index];
        let mut values = column(&schema, *index);
        // Differs for a float, and for a sum: it is nullable for DataFusion, although none is null.
        if *field != schema.fields()[*index] {
            let field = Arc::clone(field);
            values = Arc::new(Retype { values, field });
        }
        (values, field.name().clone())
    });
    let columns: Vec<_> = columns.collect();
    Ok(Arc::new(ProjectionExec::try_new(columns, input)?))
}

fn column(schema: &SchemaRef, index: usize) -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new(schema.field(index).name(), index))
}

fn name(schema: &SchemaRef, index: usize) -> String {
    schema.field(index).name().clone()
}
