//! A table of transfers in memory, and the reference that its content is compared with.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
    },
    num::NonZeroU64,
    sync::Arc,
};

use arrow_array::{
    Int64Array,
    RecordBatch,
    StringArray,
    UInt64Array,
    cast::AsArray as _,
    types::{
        Int64Type,
        UInt64Type,
    },
};
use arrow_schema::{
    DataType,
    Field,
    FieldRef,
    Schema,
    SchemaRef,
};
use futures::TryStreamExt as _;
use object_store::ObjectStore;
use zoubun_file_store::{
    FileId,
    GroupId,
    Vfs,
    meta::Seq,
};
use zoubun_schema::weight;

use crate::{
    Appender,
    Batch,
    IdSource,
    Opened,
    Settled,
    Storage,
    Table,
    TableDeclaration,
    WriterSetup,
    create,
    entry::{
        Boundary,
        Entry,
        Source,
        WriterId,
    },
    file::FileOptions,
    open,
};

/// A stored row: block, receiver, amount and weight.
pub(super) type Row = (u64, &'static str, i64, i64);
/// A row as it is read, without its weight.
pub(super) type Key = (u64, String, i64);

/// IDs that differ between writers and between the files of one.
#[derive(Debug)]
pub(super) struct CountingIds {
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

pub(super) fn seq(number: u64) -> Seq {
    Seq::new(number)
}

/// The boundary at `position`, with a token that names it.
pub(super) fn at(position: u64) -> Boundary {
    Boundary {
        position,
        token: Some(format!("block {position}").into()),
    }
}

/// The table on `backend`, seen as by a process that shares nothing else.
pub(super) fn storage(backend: &Arc<dyn ObjectStore>) -> Storage {
    Storage::new(&Vfs::new(Arc::clone(backend)), GroupId::new(1, [1; 10]))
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

pub(super) fn schema() -> SchemaRef {
    let fields: Vec<FieldRef> = vec![
        Arc::new(Field::new("block", DataType::UInt64, false)),
        Arc::new(Field::new("to", DataType::Utf8, false)),
        Arc::new(Field::new("amount", DataType::Int64, false)),
        Arc::clone(&weight::FIELD),
    ];
    let metadata = [("chain".to_owned(), "mainnet".to_owned())];
    Arc::new(Schema::new(fields).with_metadata(HashMap::from(metadata)))
}

pub(super) fn declaration() -> TableDeclaration {
    TableDeclaration {
        name: "transfers".to_owned(),
        schema: schema(),
        stats_columns: vec!["block".to_owned()],
    }
}

pub(super) fn source() -> Source {
    Source {
        name: "ethereum-mainnet".to_owned(),
        fingerprint: "genesis 0xd4e5".to_owned(),
    }
}

pub(super) fn batch(rows: &[Row]) -> RecordBatch {
    let blocks = UInt64Array::from_iter_values(rows.iter().map(|row| row.0));
    let receivers = StringArray::from_iter_values(rows.iter().map(|row| row.1));
    let amounts = Int64Array::from_iter_values(rows.iter().map(|row| row.2));
    let weights = Int64Array::from_iter_values(rows.iter().map(|row| row.3));
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(blocks),
            Arc::new(receivers),
            Arc::new(amounts),
            Arc::new(weights),
        ],
    )
    .expect("the columns should have the types of the schema")
}

/// A batch from one position to the next one.
pub(super) fn step(from: u64, rows: &[Row]) -> Batch {
    let rows = if rows.is_empty() {
        Vec::new()
    } else {
        vec![batch(rows)]
    };
    Batch {
        start: at(from),
        end: at(from + 1),
        cut: None,
        rows,
        settled: Settled::Keep,
    }
}

/// Creates the table, or opens it as its creator would. It starts at position 0.
pub(super) async fn create_as(backend: &Arc<dyn ObjectStore>, writer: u8) -> Opened {
    create(
        storage(backend),
        setup(writer),
        declaration(),
        source(),
        at(0),
    )
    .await
    .expect("the table should be created")
}

pub(super) async fn open_as(backend: &Arc<dyn ObjectStore>, writer: u8) -> Opened {
    open(storage(backend), setup(writer), &declaration(), &source())
        .await
        .expect("the table should open")
}

/// An appender at the head of a table that may be new.
pub(super) async fn appender(backend: &Arc<dyn ObjectStore>, writer: u8) -> Appender {
    let opened = create_as(backend, writer).await;
    let head = opened.head();
    opened
        .resume_at(head)
        .await
        .expect("the head should be a resume point")
}

pub(super) async fn table(backend: &Arc<dyn ObjectStore>) -> Table {
    Table::open(storage(backend))
        .await
        .expect("the table should open")
}

/// The stored rows of the commits in `(from, to]`, in the order stored.
pub(super) async fn raw(table: &Table, from: u64, to: u64) -> Vec<(Key, i64)> {
    let mut rows = Vec::new();
    let files = table
        .files(seq(from), seq(to))
        .expect("the versions should exist");
    for file in files {
        let batches = table
            .read(&file)
            .await
            .expect("the file should be readable");
        for batch in &batches {
            assert_eq!(batch.schema_ref(), table.schema(), "schemas should match");
            let blocks = batch.column(0).as_primitive::<UInt64Type>();
            let receivers = batch.column(1).as_string::<i32>();
            let amounts = batch.column(2).as_primitive::<Int64Type>();
            let weights = batch.column(3).as_primitive::<Int64Type>();
            rows.extend((0..batch.num_rows()).map(|row| {
                let receiver = receivers.value(row).to_owned();
                let key = (blocks.value(row), receiver, amounts.value(row));
                (key, weights.value(row))
            }));
        }
    }
    rows
}

/// Rows as [`raw`] returns them.
pub(super) fn keyed(rows: &[Row]) -> Vec<(Key, i64)> {
    let keyed = rows.iter();
    keyed
        .map(|(block, to, amount, weight)| ((*block, (*to).to_owned(), *amount), *weight))
        .collect()
}

/// The rows of all batches, each on its own, because a reader cuts them where it likes.
pub(super) fn joined(batches: &[RecordBatch]) -> Vec<RecordBatch> {
    let rows = batches.iter();
    rows.flat_map(|batch| (0..batch.num_rows()).map(|row| batch.slice(row, 1)))
        .collect()
}

/// The reference Z-set: the sum of the weights per distinct row, without those that are 0.
pub(super) fn reference(rows: &[(Key, i64)]) -> BTreeMap<Key, i64> {
    let mut sums = BTreeMap::new();
    for (key, weight) in rows {
        *sums.entry(key.clone()).or_insert(0) += weight;
    }
    sums.into_iter().filter(|(_, sum)| *sum != 0).collect()
}

/// Every entry of the log, decoded, in its order.
pub(super) async fn entries(backend: &Arc<dyn ObjectStore>) -> BTreeMap<Seq, Entry> {
    let catalog = storage(backend).catalog;
    let seqs: BTreeSet<Seq> = catalog
        .seqs()
        .try_collect()
        .await
        .expect("the entries should be listed");
    let mut entries = BTreeMap::new();
    for seq in seqs {
        let content = catalog.entry(seq).await.expect("the entry should exist");
        let entry = Entry::decode(&content).expect("the entry should decode");
        entries.insert(seq, entry);
    }
    entries
}

/// The files that exist, named by a commit or not.
pub(super) async fn stored_files(backend: &Arc<dyn ObjectStore>) -> BTreeSet<FileId> {
    storage(backend)
        .catalog
        .list()
        .map_ok(|entry| entry.file)
        .try_collect()
        .await
        .expect("the files should be listed")
}

/// The files that a commit names.
pub(super) async fn named_files(backend: &Arc<dyn ObjectStore>) -> Vec<FileId> {
    let table = table(backend).await;
    let files = table
        .files(seq(1), table.head())
        .expect("the head should exist");
    files.iter().map(|file| file.record.file).collect()
}

/// The message of an error and of everything that caused it.
pub(super) fn chain(err: impl Into<anyhow::Error>) -> String {
    format!("{:#}", err.into())
}
