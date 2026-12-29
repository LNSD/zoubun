//! Managers on one backend, and a small ZAIL table to manage.

use std::{
    collections::BTreeMap,
    sync::Arc,
};

use arrow_array::{
    Int64Array,
    RecordBatch,
    UInt64Array,
    cast::AsArray as _,
    types::UInt64Type,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    SchemaRef,
};
use bytes::Bytes;
use object_store::ObjectStore;
use zoubun_file_store::{
    GroupId,
    Vfs,
    meta::Seq,
};
use zoubun_file_store_testing::{
    calls::Object,
    faults::FaultStore,
    snapshot::{
        Named,
        read_key,
    },
};
use zoubun_schema::weight;
use zoubun_table_zail::{
    Batch,
    IdSource,
    Opened,
    Settled,
    Table,
    TableDeclaration,
    WriterSetup,
    entry::{
        Boundary,
        FIRST,
        Source,
        WriterId,
    },
    file::FileOptions,
};

use crate::{
    REGISTRY,
    TableManager,
    TableName,
    ZailCreation,
    ZailWriter,
    claim,
    entry::{
        Registration,
        TableFormat,
    },
};

/// IDs that differ between owners, and between the calls of one.
#[derive(Debug)]
pub(super) struct CountingIds {
    owner: u8,
    next: u8,
}

impl IdSource for CountingIds {
    fn unix_millis(&mut self) -> u64 {
        0x01a2_bcce_d000
    }

    fn random(&mut self) -> [u8; 10] {
        self.next += 1;
        [0, self.owner, 0, 0, 0, 0, 0, 0, 0, self.next]
    }
}

pub(super) fn ids(owner: u8) -> Box<dyn IdSource> {
    Box::new(CountingIds { owner, next: 0 })
}

/// The first group that a manager with the IDs of `owner` makes.
pub(super) fn first_group(owner: u8) -> GroupId {
    GroupId::new(0x01a2_bcce_d000, [0, owner, 0, 0, 0, 0, 0, 0, 0, 1])
}

/// A manager as another process would have it: it shares the backend and nothing else.
pub(super) fn manager(store: &FaultStore, owner: u8) -> TableManager {
    TableManager::new(backend(store), ids(owner))
}

pub(super) fn backend(store: &FaultStore) -> Arc<dyn ObjectStore> {
    Arc::new(store.clone())
}

pub(super) fn name(text: &str) -> TableName {
    text.parse().expect("the name should be valid")
}

pub(super) fn registration(text: &str, format: TableFormat, group: GroupId) -> Registration {
    Registration {
        name: name(text),
        format,
        group,
    }
}

/// Stores an entry of the registry that did not come from a claim.
pub(super) async fn register(store: &FaultStore, seq: u64, content: impl Into<Bytes>) {
    let catalog = claim::catalog(&Vfs::new(backend(&store.without_faults())));
    let published = catalog.publish(Seq::new(seq), content.into()).await;
    published.expect("the number should be free");
}

/// The entries of the registry as they are stored.
pub(super) fn registered(store: &FaultStore) -> BTreeMap<Seq, Registration> {
    let objects = store.objects().into_iter();
    let entries = objects.filter_map(|stored| match read_key(&stored.key) {
        Named::Object(Object::Entry(REGISTRY, seq)) => {
            let entry = Registration::decode(&stored.content);
            Some((seq, entry.expect("a stored entry should decode")))
        }
        _ => None,
    });
    entries.collect()
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Arc::new(Field::new("block", DataType::UInt64, false)),
        Arc::clone(&weight::FIELD),
    ]))
}

fn declaration(table: &str) -> TableDeclaration {
    TableDeclaration {
        name: table.to_owned(),
        schema: schema(),
        stats_columns: Vec::new(),
    }
}

fn source() -> Source {
    Source {
        name: "chain".to_owned(),
        fingerprint: "genesis".to_owned(),
    }
}

fn setup(writer: u8) -> WriterSetup {
    WriterSetup {
        id: WriterId::new([writer; 16]),
        ids: ids(writer),
        options: FileOptions::default(),
    }
}

fn at(position: u64) -> Boundary {
    Boundary {
        position,
        token: None,
    }
}

/// What the table `table` is created from. It starts at position 0.
pub(super) fn creation(table: &str, writer: u8) -> ZailCreation {
    ZailCreation {
        setup: setup(writer),
        table: declaration(table),
        source: source(),
        start: at(0),
    }
}

/// The same table, opened by a writer.
pub(super) fn writing(table: &str, writer: u8) -> ZailWriter {
    ZailWriter {
        setup: setup(writer),
        table: declaration(table),
        source: source(),
    }
}

/// Goes on from the head, and commits one row: `block`, which is also the position it is at.
pub(super) async fn append(opened: Opened, block: u64) {
    let head = opened.head();
    let resumed = opened.resume_at(head).await;
    let mut appender = resumed.expect("the head should be a resume point");
    let blocks = UInt64Array::from_iter_values([block]);
    let weights = Int64Array::from_iter_values([1]);
    let rows = RecordBatch::try_new(schema(), vec![Arc::new(blocks), Arc::new(weights)]);
    let batch = Batch {
        start: at(block),
        end: at(block + 1),
        cut: None,
        rows: vec![rows.expect("the columns should have the types of the schema")],
        settled: Settled::Keep,
    };
    appender
        .append(batch)
        .await
        .expect("the batch should commit");
}

/// The blocks that the table holds, in the order stored.
pub(super) async fn blocks(table: &Table) -> Vec<u64> {
    let files = table.files(FIRST, table.head());
    let mut blocks = Vec::new();
    for file in files.expect("the head should exist") {
        let batches = table.read(&file).await;
        for batch in batches.expect("the file should be readable") {
            blocks.extend(batch.column(0).as_primitive::<UInt64Type>().values());
        }
    }
    blocks
}

/// The message of an error and of everything that caused it.
pub(super) fn chain(err: impl Into<anyhow::Error>) -> String {
    format!("{:#}", err.into())
}
