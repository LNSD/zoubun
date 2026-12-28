//! Reads one file, and refuses it if it is not the one that its commit recorded.
//!
//! The checks run whenever the footer is loaded, so that whoever drives the reader gets them.

use std::{
    ops::Range,
    sync::Arc,
};

use arrow_array::RecordBatch;
use arrow_schema::{
    ArrowError,
    SchemaRef,
};
use bytes::Bytes;
use futures::{
    FutureExt as _,
    Stream,
    StreamExt as _,
    TryStreamExt as _,
    future::BoxFuture,
};
use parquet::{
    arrow::{
        ARROW_SCHEMA_META_KEY,
        ParquetRecordBatchStreamBuilder,
        arrow_reader::{
            ArrowReaderMetadata,
            ArrowReaderOptions,
        },
        async_reader::{
            AsyncFileReader,
            MetadataFetch,
        },
    },
    errors::ParquetError,
    file::metadata::{
        ParquetMetaData,
        ParquetMetaDataReader,
    },
};
use zoubun_file_store::{
    FileId,
    data::{
        self,
        FileRead,
    },
};

use crate::{
    entry::FileRecord,
    schema::{
        self,
        DecodeSchemaError,
    },
};

/// How much of the end of a file the first request asks for. Most footers fit.
const TAIL: u64 = 64 * 1024;
/// How much each request asks for that looks for the end of a file of the wrong size.
const PROBE: u64 = 1024 * 1024;

/// Reads one file that a commit names, through any [`FileRead`].
///
/// It drives Parquet's record batch stream, or anything else that takes an [`AsyncFileReader`].
/// Loading the footer checks the size, the number of rows and the schema against the commit. There,
/// a [`ReadFileError`] is the source of the [`ParquetError`].
#[derive(Debug)]
pub struct FileReader<R> {
    file: FileId,
    rows: u64,
    schema: SchemaRef,
    content: R,
}

impl<R: FileRead> FileReader<R> {
    /// A reader of the file that `record` describes, in a table with `schema`. Does no I/O.
    ///
    /// `content` must have the size that `record` gives.
    pub fn new(record: &FileRecord, schema: SchemaRef, content: R) -> Self {
        Self {
            file: record.file,
            rows: record.rows,
            schema,
            content,
        }
    }

    /// Every row, in the order stored, in batches of the schema of the table.
    pub(crate) fn into_batches(self) -> impl Stream<Item = Result<RecordBatch, ReadFileError>>
    where
        R: Unpin + 'static,
    {
        let schema = SchemaRef::clone(&self.schema);
        let decoded = async move {
            let options = ArrowReaderOptions::new();
            let footer = self.load_footer(Some(&options)).await?;
            let metadata = ArrowReaderMetadata::try_new(Arc::new(footer), options)
                .map_err(ReadFileError::Decode)?;
            let batches = ParquetRecordBatchStreamBuilder::new_with_metadata(self, metadata)
                .build()
                .map_err(ReadFileError::Decode)?;
            Ok(batches.map_err(ReadFileError::Decode))
        };
        futures::stream::once(decoded)
            .try_flatten()
            .map(move |batch| {
                // The decoder drops the metadata of the schema.
                RecordBatch::try_new(SchemaRef::clone(&schema), batch?.columns().to_vec())
                    .map_err(ReadFileError::Columns)
            })
    }

    /// Loads the footer and checks the file against its commit.
    async fn load_footer(
        &self,
        options: Option<&ArrowReaderOptions>,
    ) -> Result<ParquetMetaData, ReadFileError> {
        let size = self.content.size();
        let start = size.saturating_sub(TAIL);
        // One byte more than there should be: a store cuts the answer off at the end of the file,
        // so its length tells whether the file ends where the commit says.
        let tail = match self.content.read_range(start..size + 1).await {
            Ok(tail) => tail,
            Err(err) => {
                return Err(match self.size_below(size).await {
                    Some(actual) => self.wrong_size(actual),
                    None => ReadFileError::Store(err),
                });
            }
        };
        let end = start + tail.len() as u64;
        if end < size {
            return Err(self.wrong_size(end));
        }
        if end > size {
            let actual = self.end_after(end).await.map_err(ReadFileError::Store)?;
            return Err(self.wrong_size(actual));
        }

        let fetch = Tail {
            content: &self.content,
            start,
            tail,
        };
        let footer = ParquetMetaDataReader::new()
            .with_arrow_reader_options(options)
            .with_prefetch_hint(usize::try_from(size - start).ok())
            .load_and_finish(fetch, size)
            .await
            .map_err(ReadFileError::Decode)?;
        self.check(&footer)?;
        Ok(footer)
    }

    fn check(&self, footer: &ParquetMetaData) -> Result<(), ReadFileError> {
        let footer = footer.file_metadata();
        let rows = footer.num_rows();
        if u64::try_from(rows) != Ok(self.rows) {
            return Err(ReadFileError::Rows {
                file: self.file,
                recorded: self.rows,
                actual: rows,
            });
        }
        let embedded = footer
            .key_value_metadata()
            .into_iter()
            .flatten()
            .find(|entry| entry.key == ARROW_SCHEMA_META_KEY)
            .and_then(|entry| entry.value.as_deref())
            .ok_or(ReadFileError::NoSchema { file: self.file })?;
        let embedded = schema::decode_embedded(embedded).map_err(ReadFileError::Embedded)?;
        if embedded != *self.schema {
            return Err(ReadFileError::Schema {
                file: self.file,
                table: SchemaRef::clone(&self.schema),
                actual: Arc::new(embedded),
            });
        }
        Ok(())
    }

    /// The size of a file that ends before `size`, or `None` if it does not, or nobody knows.
    async fn size_below(&self, size: u64) -> Option<u64> {
        let last = size.checked_sub(1)?;
        // The failures say only that this byte, or the file, cannot be read. The caller reports the
        // one it met first.
        if self.content.read_range(last..size).await.is_ok() {
            return None;
        }
        let first = self.content.read_range(0..1).await.ok()?;
        self.end_after(first.len() as u64).await.ok()
    }

    /// The size of a file that has at least `known` bytes, which is not zero.
    async fn end_after(&self, mut known: u64) -> Result<u64, data::ReadError> {
        loop {
            // Starts at a byte that exists, because a range after the end is an error.
            let start = known - 1;
            let probe = self.content.read_range(start..start + PROBE).await?;
            known = start + probe.len() as u64;
            if (probe.len() as u64) < PROBE {
                return Ok(known);
            }
        }
    }

    fn wrong_size(&self, actual: u64) -> ReadFileError {
        ReadFileError::Size {
            file: self.file,
            recorded: self.content.size(),
            actual,
        }
    }
}

impl<R: FileRead> AsyncFileReader for FileReader<R> {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move { read_exact(&self.content, range).await }.boxed()
    }

    fn get_byte_ranges(
        &mut self,
        ranges: Vec<Range<u64>>,
    ) -> BoxFuture<'_, parquet::errors::Result<Vec<Bytes>>> {
        async move {
            let content = self.content.read_ranges(&ranges).await.map_err(external)?;
            for (range, bytes) in ranges.iter().zip(&content) {
                check_length(range, bytes)?;
            }
            Ok(content)
        }
        .boxed()
    }

    fn get_metadata<'a>(
        &'a mut self,
        options: Option<&'a ArrowReaderOptions>,
    ) -> BoxFuture<'a, parquet::errors::Result<Arc<ParquetMetaData>>> {
        async move {
            let footer = self.load_footer(options).await;
            footer.map(Arc::new).map_err(external)
        }
        .boxed()
    }
}

/// Why a file cannot be read.
#[derive(Debug, thiserror::Error)]
pub enum ReadFileError {
    /// The store could not return the end of the file
    ///
    /// Safe to retry, unless the source says that the file does not exist.
    #[error("Failed to read the end of the file")]
    Store(#[source] data::ReadError),

    /// The content cannot be decoded, or could not be read
    #[error("Failed to decode the file")]
    Decode(#[source] ParquetError),

    /// The file is not as large as its commit says
    #[error("The commit records {recorded} bytes for the file {file}, and it has {actual}")]
    Size {
        /// The file
        file: FileId,
        /// The size in the commit
        recorded: u64,
        /// The size of the object
        actual: u64,
    },

    /// The file has another number of rows than its commit says
    #[error("The commit records {recorded} rows for the file {file}, and it has {actual}")]
    Rows {
        /// The file
        file: FileId,
        /// The rows in the commit
        recorded: u64,
        /// The rows in the footer
        actual: i64,
    },

    /// The file embeds no Arrow schema
    #[error("The file {file} has no Arrow schema")]
    NoSchema {
        /// The file
        file: FileId,
    },

    /// The embedded Arrow schema cannot be decoded
    #[error("The file embeds an unreadable schema")]
    Embedded(#[source] DecodeSchemaError),

    /// The file has other columns than the table, or other metadata
    #[error("The table has the schema {table:?}, and the file {file} has {actual:?}")]
    Schema {
        /// The file
        file: FileId,
        /// The schema of the table
        table: SchemaRef,
        /// The schema embedded in the file
        actual: SchemaRef,
    },

    /// The columns of the file are not of the types that its embedded schema names
    #[error("The columns of the file do not match its schema")]
    Columns(#[source] ArrowError),
}

/// The content of a file, whose end was read already.
struct Tail<'a, R> {
    content: &'a R,
    start: u64,
    tail: Bytes,
}

impl<R: FileRead> MetadataFetch for Tail<'_, R> {
    fn fetch(&mut self, range: Range<u64>) -> BoxFuture<'_, parquet::errors::Result<Bytes>> {
        async move {
            let Some(start) = range.start.checked_sub(self.start) else {
                return read_exact(self.content, range).await;
            };
            let end = range.end - self.start;
            if end > self.tail.len() as u64 {
                return Err(ParquetError::EOF(format!("{range:?} is past the end")));
            }
            // Both are at most the length of `tail`, which is a `usize`.
            Ok(self.tail.slice(start as usize..end as usize))
        }
        .boxed()
    }
}

async fn read_exact(content: &impl FileRead, range: Range<u64>) -> parquet::errors::Result<Bytes> {
    let bytes = content.read_range(range.clone()).await.map_err(external)?;
    check_length(&range, &bytes)?;
    Ok(bytes)
}

/// A store answers a range that passes the end of a file with fewer bytes.
fn check_length(range: &Range<u64>, bytes: &Bytes) -> parquet::errors::Result<()> {
    if bytes.len() as u64 == range.end - range.start {
        return Ok(());
    }
    let read = bytes.len();
    Err(ParquetError::EOF(format!(
        "only {read} bytes of {range:?} exist"
    )))
}

fn external(err: impl std::error::Error + Send + Sync + 'static) -> ParquetError {
    ParquetError::External(Box::new(err))
}
