//! Which files a filter can skip, by the bounds that their commits record.

use std::{
    collections::HashSet,
    sync::Arc,
};

use datafusion::{
    arrow::{
        array::{
            ArrayRef,
            BooleanArray,
            UInt64Array,
        },
        datatypes::{
            DataType,
            SchemaRef,
            TimeUnit,
        },
    },
    common::{
        Column,
        Result,
        ScalarValue,
        pruning::PruningStatistics,
    },
    physical_optimizer::pruning::PruningPredicateBuilder,
    physical_plan::PhysicalExpr,
};
use zoubun_table_zail::{
    FileRef,
    entry::ColumnBounds,
};

/// The files that can have a row which passes `predicate`, in the same order.
///
/// # Errors
///
/// Fails if the bounds cannot be compared as the predicate asks.
pub(super) fn matching(
    files: &[FileRef],
    predicate: &Arc<dyn PhysicalExpr>,
    schema: &SchemaRef,
) -> Result<Vec<FileRef>> {
    // No predicate is built from a filter that bounds say nothing about. Then every file matches.
    let Some(predicate) = PruningPredicateBuilder::new()
        .with_file_schema(Arc::clone(schema))
        .build(Arc::clone(predicate))
    else {
        return Ok(files.to_vec());
    };
    let matches = predicate.prune(&Bounds { files, schema })?;
    let files = files.iter().zip(matches);
    Ok(files
        .filter(|(_, matches)| *matches)
        .map(|(file, _)| file.clone())
        .collect())
}

/// The bounds of each file. Whatever is not recorded is unknown, which skips nothing.
struct Bounds<'a> {
    files: &'a [FileRef],
    schema: &'a SchemaRef,
}

impl Bounds<'_> {
    fn of<'a>(&'a self, column: &'a Column) -> impl Iterator<Item = Option<&'a ColumnBounds>> {
        self.files.iter().map(|file| {
            let stats = file.record.stats.as_ref()?;
            stats.get(&column.name)
        })
    }

    /// One bound of every file, or `None` if it is unknown for all of them.
    // `PruningStatistics` cannot report an error, only that a bound is unknown. So each one that is
    // dropped here makes the scan read files that it could have skipped, and never skip one.
    fn values(&self, column: &Column, bound: impl Fn((i128, i128)) -> i128) -> Option<ArrayRef> {
        let field = self.schema.field_with_name(&column.name).ok()?;
        let data_type = field.data_type();
        let null = ScalarValue::try_new_null(data_type).ok()?;
        let values = self.of(column).map(|bounds| {
            bounds
                .and_then(|bounds| scalar(bound(bounds.range?), data_type))
                .unwrap_or_else(|| null.clone())
        });
        ScalarValue::iter_to_array(values).ok()
    }
}

impl PruningStatistics for Bounds<'_> {
    fn min_values(&self, column: &Column) -> Option<ArrayRef> {
        self.values(column, |(min, _)| min)
    }

    fn max_values(&self, column: &Column) -> Option<ArrayRef> {
        self.values(column, |(_, max)| max)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &Column) -> Option<ArrayRef> {
        let nulls = self.of(column).map(|bounds| Some(bounds?.nulls));
        Some(Arc::new(nulls.collect::<UInt64Array>()))
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        let rows = self.files.iter().map(|file| file.record.rows);
        Some(Arc::new(UInt64Array::from_iter_values(rows)))
    }

    fn contained(&self, _: &Column, _: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

/// A stored integer as a value of its column, or `None` if the column cannot hold it.
fn scalar(value: i128, data_type: &DataType) -> Option<ScalarValue> {
    Some(match data_type {
        DataType::Int8 => ScalarValue::from(i8::try_from(value).ok()?),
        DataType::Int16 => ScalarValue::from(i16::try_from(value).ok()?),
        DataType::Int32 => ScalarValue::from(i32::try_from(value).ok()?),
        DataType::Int64 => ScalarValue::from(i64::try_from(value).ok()?),
        DataType::UInt8 => ScalarValue::from(u8::try_from(value).ok()?),
        DataType::UInt16 => ScalarValue::from(u16::try_from(value).ok()?),
        DataType::UInt32 => ScalarValue::from(u32::try_from(value).ok()?),
        DataType::UInt64 => ScalarValue::from(u64::try_from(value).ok()?),
        DataType::Timestamp(unit, zone) => {
            let value = Some(i64::try_from(value).ok()?);
            let zone = zone.clone();
            match unit {
                TimeUnit::Second => ScalarValue::TimestampSecond(value, zone),
                TimeUnit::Millisecond => ScalarValue::TimestampMillisecond(value, zone),
                TimeUnit::Microsecond => ScalarValue::TimestampMicrosecond(value, zone),
                TimeUnit::Nanosecond => ScalarValue::TimestampNanosecond(value, zone),
            }
        }
        _ => return None,
    })
}
