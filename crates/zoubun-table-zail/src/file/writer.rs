//! Encodes batches into one file, whose bytes leave as they are produced.

use std::{
    collections::BTreeMap,
    num::{
        NonZeroU64,
        NonZeroUsize,
    },
};

use arrow_array::{
    RecordBatch,
    cast::AsArray as _,
    types::Int64Type,
};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::{
    FutureExt as _,
    future::BoxFuture,
};
use parquet::{
    arrow::{
        AsyncArrowWriter,
        async_writer::AsyncFileWriter,
    },
    basic::{
        Compression,
        ZstdLevel,
    },
    errors::ParquetError,
    file::{
        metadata::ParquetMetaData,
        properties::WriterProperties,
    },
};
use zoubun_file_store::{
    FileId,
    data::{
        CreateError,
        FileWrite,
        WriteError,
        Written,
    },
};
use zoubun_schema::weight::Weight;

use super::bounds;
use crate::{
    entry::{
        ColumnBounds,
        FileRecord,
    },
    schema::{
        SchemaError,
        TableDeclaration,
    },
};

/// How many rows are encoded between two chances to send bytes or to end a file.
pub(crate) const WRITE_ROWS: usize = 1024;

/// How large files and their row groups become.
///
/// The sizes are of encoded bytes, and are estimates while a row group is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileOptions {
    /// A commit goes on in another file once one has this size. Default 128 MiB.
    pub file_size: NonZeroU64,
    /// A row group is closed at this size. A writer holds one row group in memory. Default 32 MiB.
    pub row_group_size: NonZeroUsize,
    /// A row group is closed at this many rows, if it is not full before. Default `1_048_576`.
    pub row_group_rows: NonZeroUsize,
}

impl Default for FileOptions {
    fn default() -> Self {
        Self {
            file_size: const { NonZeroU64::new(128 * 1024 * 1024).expect("128 MiB is non-zero") },
            row_group_size: const { NonZeroUsize::new(32 * 1024 * 1024).expect("32 MiB is non-zero") },
            row_group_rows: const { NonZeroUsize::new(1_048_576).expect("1 Mi is non-zero") },
        }
    }
}

/// Writes one file of weighted rows to a [`FileWrite`].
///
/// The file is compressed with zstd at level 1, and embeds the Arrow schema. After any error the
/// writer has ended and the file is given up.
pub struct FileWriter<W> {
    file: FileId,
    schema: SchemaRef,
    /// Name, index and bounds so far of each stats column.
    stats: Vec<(String, usize, ColumnBounds)>,
    rows: u64,
    /// `None` once the writer has ended.
    encoder: Option<AsyncArrowWriter<Sink<W>>>,
}

impl<W: FileWrite> FileWriter<W> {
    /// Starts the file `file`, whose bytes go to `sink`. Does no I/O.
    ///
    /// # Errors
    ///
    /// [`Table`](WriteFileError::Table) when the declaration is not valid.
    pub fn create(
        file: FileId,
        sink: W,
        table: &TableDeclaration,
        options: FileOptions,
    ) -> Result<Self, WriteFileError> {
        table.validate().map_err(WriteFileError::Table)?;
        let level = ZstdLevel::try_new(1).map_err(WriteFileError::Encode)?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::ZSTD(level))
            .set_max_row_group_bytes(Some(options.row_group_size.get()))
            .set_max_row_group_row_count(Some(options.row_group_rows.get()))
            .build();
        let sink = Sink {
            inner: sink,
            written: None,
            failure: None,
        };
        let schema = SchemaRef::clone(&table.schema);
        let encoder = AsyncArrowWriter::try_new(sink, SchemaRef::clone(&schema), Some(properties))
            .map_err(WriteFileError::Encode)?;
        let stats = table.stats_columns.iter().filter_map(|name| {
            let (index, _) = schema.column_with_name(name)?;
            Some((name.clone(), index, ColumnBounds::default()))
        });
        Ok(Self {
            file,
            stats: stats.collect(),
            schema,
            rows: 0,
            encoder: Some(encoder),
        })
    }

    /// Appends the rows of `batch`, in their order.
    ///
    /// # Errors
    ///
    /// See [`WriteFileError`]. The failure can belong to an earlier batch.
    pub async fn write(&mut self, batch: &RecordBatch) -> Result<(), WriteFileError> {
        if let Err(err) = check_rows(&self.schema, batch) {
            self.abort().await;
            return Err(WriteFileError::Rows(err));
        }
        for start in (0..batch.num_rows()).step_by(WRITE_ROWS) {
            let rows = batch.slice(start, WRITE_ROWS.min(batch.num_rows() - start));
            let Some(encoder) = &mut self.encoder else {
                return Err(WriteFileError::Ended);
            };
            if let Err(err) = encoder.write(&rows).await {
                return Err(self.fail(err).await);
            }
            for (_, index, column) in &mut self.stats {
                bounds::widen(column, rows.column(*index));
            }
            self.rows += rows.num_rows() as u64;
        }
        Ok(())
    }

    /// The size of the file if it were closed now, estimated for the open row group.
    pub fn size(&self) -> u64 {
        let size =
            |encoder: &AsyncArrowWriter<_>| encoder.bytes_written() + encoder.in_progress_size();
        self.encoder.as_ref().map_or(0, size) as u64
    }

    /// Stores the rest and makes the file visible.
    ///
    /// # Errors
    ///
    /// After any error the file may exist, whole. It must be given up all the same, and its rows
    /// written under another ID.
    pub async fn close(mut self) -> Result<Closed, WriteFileError> {
        let Some(encoder) = &mut self.encoder else {
            return Err(WriteFileError::Ended);
        };
        let footer = match encoder.finish().await {
            Ok(footer) => footer,
            Err(err) => return Err(self.fail(err).await),
        };
        let sink = self.encoder.take().map(AsyncArrowWriter::into_inner);
        let Some(written) = sink.and_then(|sink| sink.written) else {
            return Err(WriteFileError::Ended);
        };
        let stats = self
            .stats
            .into_iter()
            .map(|(name, _, column)| (name, column));
        Ok(Closed {
            record: FileRecord {
                file: self.file,
                rows: self.rows,
                bytes: written.size,
                stats: Some(stats.collect::<BTreeMap<_, _>>()),
            },
            footer,
        })
    }

    /// Gives the file up. Does nothing after the writer has ended.
    pub async fn abort(&mut self) {
        if let Some(encoder) = self.encoder.take() {
            encoder.into_inner().inner.abort().await;
        }
    }

    /// Ends the writer after `err`, which hides the failure of the store if there was one.
    async fn fail(&mut self, err: ParquetError) -> WriteFileError {
        let Some(encoder) = self.encoder.take() else {
            return WriteFileError::Encode(err);
        };
        let mut sink = encoder.into_inner();
        sink.inner.abort().await;
        sink.failure.unwrap_or(WriteFileError::Encode(err))
    }
}

/// Errors returned by [`FileWriter`]. The file was given up.
#[derive(Debug, thiserror::Error)]
pub enum WriteFileError {
    /// The declaration of the table is not valid
    #[error("The file belongs to an invalid table")]
    Table(#[source] SchemaError),

    /// The rows are not rows of the table
    #[error("The rows do not belong in the file")]
    Rows(#[source] RowsError),

    /// The rows could not be encoded, and never can
    #[error("Failed to encode the rows as Parquet")]
    Encode(#[source] ParquetError),

    /// The store refused a part of the file
    #[error("Failed to store the bytes of the file")]
    Store(#[source] WriteError),

    /// The store did not confirm the whole file
    ///
    /// It may exist.
    #[error("Failed to close the file")]
    Close(#[source] CreateError),

    /// The writer had failed, or was aborted, before
    #[error("The file writer has already ended")]
    Ended,
}

/// A file that is stored.
#[derive(Debug, Clone)]
pub struct Closed {
    /// What a commit records about it
    pub record: FileRecord,
    /// Its footer, which so need not be read back
    pub footer: ParquetMetaData,
}

/// Checks that `batch` has the schema of the table, and only weights that count and can be undone.
pub(crate) fn check_rows(schema: &SchemaRef, batch: &RecordBatch) -> Result<(), RowsError> {
    if batch.schema_ref() != schema {
        return Err(RowsError::Schema {
            batch: batch.schema(),
            table: SchemaRef::clone(schema),
        });
    }
    let Some(weights) = batch.columns().last() else {
        return Ok(());
    };
    for (row, weight) in weights
        .as_primitive::<Int64Type>()
        .values()
        .iter()
        .enumerate()
    {
        if *weight == 0 {
            return Err(RowsError::ZeroWeight { row });
        }
        if Weight::new(*weight).checked_neg().is_none() {
            return Err(RowsError::NoOpposite { row });
        }
    }
    Ok(())
}

/// Why rows cannot be stored in a table.
#[derive(Debug, thiserror::Error)]
pub enum RowsError {
    /// The columns, or their metadata, are not those of the table
    #[error("The batch has the schema {batch:?}, and the table has {table:?}")]
    Schema {
        /// The schema of the batch
        batch: SchemaRef,
        /// The schema of the table
        table: SchemaRef,
    },

    /// A row has weight 0, which changes nothing
    #[error("Row {row} has weight 0")]
    ZeroWeight {
        /// The first such row, counted from the start of the batch
        row: usize,
    },

    /// A row has the minimum `Int64` as its weight
    ///
    /// Its opposite does not fit, so the commit could never be undone.
    #[error("Row {row} has the minimum Int64 as its weight, which cannot be negated")]
    NoOpposite {
        /// The first such row, counted from the start of the batch
        row: usize,
    },
}

/// Hands the bytes of the encoder to a [`FileWrite`], and keeps what the encoder cannot return.
struct Sink<W> {
    inner: W,
    written: Option<Written>,
    failure: Option<WriteFileError>,
}

impl<W> Sink<W> {
    fn failed(&mut self, err: WriteFileError) -> ParquetError {
        self.failure = Some(err);
        ParquetError::General("the store failed".to_owned())
    }
}

impl<W: FileWrite> AsyncFileWriter for Sink<W> {
    fn write(&mut self, bytes: Bytes) -> BoxFuture<'_, parquet::errors::Result<()>> {
        async move {
            let result = self.inner.write(bytes).await;
            result.map_err(|err| self.failed(WriteFileError::Store(err)))
        }
        .boxed()
    }

    fn complete(&mut self) -> BoxFuture<'_, parquet::errors::Result<()>> {
        async move {
            match self.inner.close().await {
                Ok(written) => {
                    self.written = Some(written);
                    Ok(())
                }
                Err(err) => Err(self.failed(WriteFileError::Close(err))),
            }
        }
        .boxed()
    }
}
