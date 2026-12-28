//! How DataFusion's Parquet scan gets at the files of a table.

use std::{
    ops::Range,
    sync::Arc,
};

use bytes::Bytes;
use datafusion::{
    common::{
        Result,
        internal_datafusion_err,
    },
    datasource::{
        listing::PartitionedFile,
        physical_plan::ParquetFileReaderFactory,
    },
    parquet::{
        arrow::{
            arrow_reader::ArrowReaderOptions,
            async_reader::AsyncFileReader,
        },
        basic::{
            LogicalType,
            Type,
        },
        errors::Result as ParquetResult,
        file::metadata::{
            ColumnChunkMetaData,
            ParquetMetaData,
        },
        schema::types::ColumnDescriptor,
    },
    physical_plan::metrics::ExecutionPlanMetricsSet,
};
use futures::{
    FutureExt as _,
    future::BoxFuture,
};
use zoubun_file_store::data::File;
use zoubun_table_zail::{
    FileRef,
    Table,
    file::FileReader,
};

/// Opens the files that [`partitioned`] describes, with the reader of the table.
#[derive(Debug)]
pub(super) struct TableReaders(pub(super) Arc<Table>);

impl ParquetFileReaderFactory for TableReaders {
    fn create_reader(
        &self,
        _partition_index: usize,
        file: PartitionedFile,
        _metadata_size_hint: Option<usize>,
        _metrics: &ExecutionPlanMetricsSet,
    ) -> Result<Box<dyn AsyncFileReader + Send>> {
        let file = file.extension::<FileRef>().ok_or_else(|| {
            internal_datafusion_err!("{} is not a file of a ZAIL table", file.path())
        })?;
        Ok(Box::new(WithoutFloatBounds(self.0.reader(file))))
    }
}

/// Describes a file to DataFusion.
///
/// The location only names the file in plans and messages. [`TableReaders`] uses the [`FileRef`]
/// that travels along.
pub(super) fn partitioned(file: FileRef) -> PartitionedFile {
    let location = format!("{}.parquet", file.record.file);
    PartitionedFile::new(location, file.record.bytes).with_extension(file)
}

/// Reads a file as if it had no statistics of its float columns.
///
/// Parquet leaves `NaN` out of the bounds of a row group and of a page. DataFusion sorts it above
/// every number, so `x > 2.0` selects it, and would skip it where the bounds end at 1. A snapshot
/// that misses the insertion of a row, and not its retraction, returns a row that is not there.
///
/// The bounds are hidden here and not from a filter, because a plan can give the scan more filters
/// while it runs, for example from a sort with a limit.
struct WithoutFloatBounds(FileReader<File>);

impl AsyncFileReader for WithoutFloatBounds {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        self.0.get_bytes(range)
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        self.0.get_byte_ranges(ranges)
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let footer = self.0.get_metadata(options).await?;
            hide_float_bounds(footer)
        }
        .boxed()
    }
}

/// Removes the bounds of row groups, and the place where those of pages are found.
fn hide_float_bounds(footer: Arc<ParquetMetaData>) -> ParquetResult<Arc<ParquetMetaData>> {
    let columns = footer.file_metadata().schema_descr().columns();
    if !columns.iter().any(|column| holds_floats(column)) {
        return Ok(footer);
    }
    let mut footer = Arc::unwrap_or_clone(footer).into_builder();
    let row_groups = footer.take_row_groups().into_iter().map(|row_group| {
        let columns = row_group.columns().iter().cloned();
        let columns = columns.map(|column| {
            if holds_floats(column.column_descr()) {
                without_bounds(column)
            } else {
                Ok(column)
            }
        });
        let columns = columns.collect::<ParquetResult<_>>()?;
        row_group
            .into_builder()
            .set_column_metadata(columns)
            .build()
    });
    let row_groups = row_groups.collect::<ParquetResult<_>>()?;
    Ok(Arc::new(footer.set_row_groups(row_groups).build()))
}

fn holds_floats(column: &ColumnDescriptor) -> bool {
    matches!(column.physical_type(), Type::FLOAT | Type::DOUBLE)
        || matches!(column.logical_type_ref(), Some(LogicalType::Float16))
}

fn without_bounds(column: ColumnChunkMetaData) -> ParquetResult<ColumnChunkMetaData> {
    column
        .into_builder()
        .clear_statistics()
        .set_column_index_offset(None)
        .set_column_index_length(None)
        .build()
}
