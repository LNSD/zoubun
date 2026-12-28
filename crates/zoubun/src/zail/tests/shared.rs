//! Tables in memory, and a store that records what is asked of it.

use std::{
    num::NonZeroU64,
    sync::{
        Arc,
        Mutex,
    },
};

use async_trait::async_trait;
use datafusion::{
    arrow::{
        array::{
            ArrayRef,
            Int64Array,
            RecordBatch,
            StringArray,
            UInt64Array,
            cast::AsArray as _,
        },
        datatypes::{
            DataType,
            Field,
            FieldRef,
            Int64Type,
            Schema,
            SchemaRef,
            UInt64Type,
        },
    },
    catalog::TableProvider,
    error::DataFusionError,
    object_store::{
        CopyOptions,
        GetOptions,
        GetResult,
        ListResult,
        MultipartUpload,
        ObjectMeta,
        ObjectStore,
        PutMultipartOptions,
        PutOptions,
        PutPayload,
        PutResult,
        Result,
        memory::InMemory,
        path::Path,
    },
    prelude::{
        SessionConfig,
        SessionContext,
    },
};
use futures::stream::BoxStream;
use zoubun_file_store::{
    GroupId,
    Vfs,
};
use zoubun_schema::weight;
use zoubun_table_zail::{
    Appender,
    Batch,
    IdSource,
    Settled,
    Storage,
    Table,
    TableDeclaration,
    WriterSetup,
    create,
    entry::{
        Boundary,
        Source,
        WriterId,
    },
    file::FileOptions,
};

/// A stored row: block, receiver, amount and weight.
pub(super) type Row = (u64, &'static str, i64, i64);

/// A store in memory that remembers the location of every call.
#[derive(Debug, Default)]
pub(super) struct Recording {
    inner: InMemory,
    calls: Mutex<Vec<String>>,
}

impl Recording {
    /// The locations called since the last time, in order, one for each call.
    pub(super) fn take(&self) -> Vec<String> {
        std::mem::take(&mut self.calls.lock().expect("no test should panic here"))
    }

    fn record(&self, location: Option<&Path>) {
        let location = location.map(Path::to_string).unwrap_or_default();
        let mut calls = self.calls.lock().expect("no test should panic here");
        calls.push(location);
    }
}

impl std::fmt::Display for Recording {
    /// Formats a name.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Recording")
    }
}

#[async_trait]
impl ObjectStore for Recording {
    async fn put_opts(&self, at: &Path, put: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.record(Some(at));
        self.inner.put_opts(at, put, opts).await
    }

    async fn put_multipart_opts(
        &self,
        at: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.record(Some(at));
        self.inner.put_multipart_opts(at, opts).await
    }

    async fn get_opts(&self, at: &Path, opts: GetOptions) -> Result<GetResult> {
        self.record(Some(at));
        self.inner.get_opts(at, opts).await
    }

    fn delete_stream(
        &self,
        at: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.record(None);
        self.inner.delete_stream(at)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.record(prefix);
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.record(prefix);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.record(Some(from));
        self.inner.copy_opts(from, to, opts).await
    }
}

#[derive(Debug)]
struct CountingIds {
    writer: u8,
    next: u16,
}

impl IdSource for CountingIds {
    fn unix_millis(&mut self) -> u64 {
        0x01a2_bcce_d000
    }

    fn random(&mut self) -> [u8; 10] {
        self.next += 1;
        let [high, low] = self.next.to_be_bytes();
        [0, self.writer, 0, 0, 0, 0, 0, 0, high, low]
    }
}

pub(super) fn storage(backend: &Arc<Recording>) -> Storage {
    let backend = Arc::clone(backend) as Arc<dyn ObjectStore>;
    Storage::new(&Vfs::new(backend), GroupId::new(1, [1; 10]))
}

pub(super) fn at(position: u64) -> Boundary {
    Boundary {
        position,
        token: None,
    }
}

pub(super) fn source() -> Source {
    Source {
        name: "ethereum-mainnet".to_owned(),
        fingerprint: "genesis 0xd4e5".to_owned(),
    }
}

/// A writer of its own. Each batch of rows that it is given gets a file of its own.
pub(super) fn setup(writer: u8) -> WriterSetup {
    WriterSetup {
        id: WriterId::new([writer; 16]),
        ids: Box::new(CountingIds { writer, next: 0 }),
        options: FileOptions {
            file_size: NonZeroU64::MIN,
            ..FileOptions::default()
        },
    }
}

/// Payload columns, and `_weight` after them. The metadata is there to be kept.
pub(super) fn weighted(payload: Vec<Field>) -> SchemaRef {
    let payload = payload.into_iter().map(Arc::new);
    let fields: Vec<FieldRef> = payload.chain([Arc::clone(&weight::FIELD)]).collect();
    let metadata = [("chain".to_owned(), "mainnet".to_owned())];
    Arc::new(Schema::new(fields).with_metadata(metadata))
}

pub(super) fn transfers() -> TableDeclaration {
    TableDeclaration {
        name: "transfers".to_owned(),
        schema: weighted(vec![
            Field::new("block", DataType::UInt64, false),
            Field::new("to", DataType::Utf8, false),
            Field::new("amount", DataType::Int64, false),
        ]),
        stats_columns: vec!["block".to_owned()],
    }
}

/// The columns of [`transfers`].
pub(super) fn columns(rows: &[Row]) -> Vec<ArrayRef> {
    vec![
        Arc::new(UInt64Array::from_iter_values(rows.iter().map(|row| row.0))),
        Arc::new(StringArray::from_iter_values(rows.iter().map(|row| row.1))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.2))),
        Arc::new(Int64Array::from_iter_values(rows.iter().map(|row| row.3))),
    ]
}

/// Creates a table, and gives its only writer.
pub(super) async fn appender(backend: &Arc<Recording>, table: TableDeclaration) -> Appender {
    let opened = create(storage(backend), setup(0), table, source(), at(0))
        .await
        .expect("the table should be created");
    let head = opened.head();
    let appender = opened.resume_at(head).await;
    appender.expect("the head should be a resume point")
}

/// Appends one commit with a file for each of `files`.
pub(super) async fn append(writer: &mut Appender, schema: &SchemaRef, files: Vec<Vec<ArrayRef>>) {
    let rows = files.into_iter().map(|columns| {
        RecordBatch::try_new(Arc::clone(schema), columns).expect("the columns should fit")
    });
    let start = writer.end().clone();
    let batch = Batch {
        end: at(start.position + 1),
        start,
        cut: None,
        rows: rows.collect(),
        settled: Settled::Keep,
    };
    writer.append(batch).await.expect("the commit should count");
}

/// Creates the table of [`transfers`] with a commit for each of `commits`, of one file each.
pub(super) async fn transfers_with(backend: &Arc<Recording>, commits: &[&[Row]]) -> Table {
    let declared = transfers();
    let mut writer = appender(backend, declared.clone()).await;
    for rows in commits {
        append(&mut writer, &declared.schema, vec![columns(rows)]).await;
    }
    open(backend).await
}

pub(super) async fn open(backend: &Arc<Recording>) -> Table {
    let table = Table::open(storage(backend)).await;
    table.expect("the table should open")
}

/// A session that spreads work over several partitions, and cuts it into small batches.
pub(super) fn parallel() -> SessionConfig {
    SessionConfig::new()
        .with_target_partitions(4)
        .with_batch_size(2)
}

/// Runs `sql`, in which `provider` is the table `t`.
pub(super) async fn query(
    provider: impl TableProvider + 'static,
    config: SessionConfig,
    sql: &str,
) -> std::result::Result<Vec<RecordBatch>, DataFusionError> {
    let session = SessionContext::new_with_config(config);
    session.register_table("t", Arc::new(provider))?;
    session.sql(sql).await?.collect().await
}

/// The rows of batches with the columns of [`transfers`], in their order.
pub(super) fn rows(batches: &[RecordBatch]) -> Vec<(u64, String, i64, i64)> {
    let rows = batches.iter().flat_map(|batch| {
        let blocks = batch.column(0).as_primitive::<UInt64Type>();
        let receivers = batch.column(1).as_string::<i32>();
        let amounts = batch.column(2).as_primitive::<Int64Type>();
        let weights = batch.column(3).as_primitive::<Int64Type>();
        (0..batch.num_rows()).map(|row| {
            let receiver = receivers.value(row).to_owned();
            let amount = amounts.value(row);
            (blocks.value(row), receiver, amount, weights.value(row))
        })
    });
    rows.collect()
}

pub(super) fn owned(rows: &[Row]) -> Vec<(u64, String, i64, i64)> {
    let rows = rows.iter();
    rows.map(|(block, to, amount, weight)| (*block, (*to).to_owned(), *amount, *weight))
        .collect()
}
