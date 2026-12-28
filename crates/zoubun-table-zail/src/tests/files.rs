//! One file, written and read back without a table around it, and what a reader refuses.

use std::{
    num::{
        NonZeroU64,
        NonZeroUsize,
    },
    sync::Arc,
};

use arrow_array::{
    Array as _,
    ArrayRef,
    BinaryArray,
    Int64Array,
    RecordBatch,
    TimestampNanosecondArray,
    UInt64Array,
    make_array,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    SchemaRef,
    TimeUnit,
};
use futures::TryStreamExt as _;
use object_store::{
    ObjectStore,
    memory::InMemory,
};
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use zoubun_file_store::{
    FileId,
    data::{
        File,
        WriterOptions,
    },
};
use zoubun_file_store_testing::faults::FaultStore;
use zoubun_schema::{
    block::timestamp,
    weight,
    weighted::{
        append_weight,
        negate_weight,
    },
};

use super::shared::{
    appender,
    chain,
    joined,
    seq,
    step,
    storage,
    table,
};
use crate::{
    FileRef,
    TableDeclaration,
    entry::ColumnBounds,
    file::{
        Closed,
        FileOptions,
        FileReader,
        FileWriter,
        ReadFileError,
        WriteFileError,
    },
};

fn declare(schema: SchemaRef, stats_columns: &[&str]) -> TableDeclaration {
    TableDeclaration {
        name: "wide".to_owned(),
        schema,
        stats_columns: stats_columns
            .iter()
            .map(|name| (*name).to_owned())
            .collect(),
    }
}

/// Rows of 100 bytes that do not compress.
fn noise(rows: usize) -> RecordBatch {
    let mut state = 1_u64;
    let mut value = || {
        let words = (0..13).flat_map(|_| {
            // An xorshift generator: any seed but 0 gives a sequence without a short cycle.
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        });
        words.take(100).collect::<Vec<u8>>()
    };
    let values = BinaryArray::from_iter_values((0..rows).map(|_| value()));
    let schema = Schema::new(vec![Field::new("payload", DataType::Binary, false)]);
    let payload = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(values)]);
    append_weight(&payload.expect("the column should fit")).expect("no weight is there yet")
}

/// One row with the value 0.
fn new_zeroed_array(data_type: &DataType) -> ArrayRef {
    // The bytes of a zero are zeros in every one of these types, and none is wider than 64 bits.
    let zero = Int64Array::from(vec![0]).into_data().into_builder();
    make_array(
        zero.data_type(data_type.clone())
            .build()
            .expect("zeros should be valid"),
    )
}

/// Stores `batch` as one file, in parts of 64 KiB and row groups of about 32 KiB.
async fn store(backend: &Arc<dyn ObjectStore>, batch: &RecordBatch, stats: &[&str]) -> Closed {
    let non_zero = |n| NonZeroUsize::new(n).expect("the size should not be zero");
    let file = FileId::new(1, [1; 10]);
    let parts = WriterOptions {
        part_size: non_zero(64 * 1024),
        max_in_flight: non_zero(2),
    };
    let sink = storage(backend).files.writer_with(file, parts);
    let options = FileOptions {
        file_size: NonZeroU64::MAX,
        row_group_size: non_zero(32 * 1024),
        row_group_rows: non_zero(1_000_000),
    };
    let table = declare(batch.schema(), stats);
    let mut writer =
        FileWriter::create(file, sink, &table, options).expect("the schema should be valid");
    writer
        .write(batch)
        .await
        .expect("the rows should be written");
    writer.close().await.expect("the file should be stored")
}

fn reader(backend: &Arc<dyn ObjectStore>, closed: &Closed, schema: SchemaRef) -> FileReader<File> {
    let content = storage(backend)
        .files
        .file(closed.record.file, closed.record.bytes);
    FileReader::new(&closed.record, schema, content)
}

async fn read(reader: FileReader<File>) -> Result<Vec<RecordBatch>, ReadFileError> {
    reader.into_batches().try_collect().await
}

#[tokio::test]
async fn write_with_a_wide_batch_makes_parts_and_row_groups_that_read_back() {
    //* Given
    let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = noise(4000);

    //* When
    let closed = store(&backend, &batch, &[]).await;

    //* Then
    assert!(
        closed.record.bytes > 4 * 64 * 1024,
        "it needs several parts"
    );
    let groups = closed.footer.row_groups();
    assert!(groups.len() > 4, "bytes should close row groups");
    for group in groups {
        let size = group.compressed_size();
        assert!(size < 64 * 1024, "a row group of {size} bytes is too large");
    }
    let batches = read(reader(&backend, &closed, batch.schema())).await;
    let batches = batches.expect("the file should be readable");
    assert_eq!(joined(&batches), joined(&[batch]), "every row, in order");
}

#[tokio::test]
async fn close_with_integers_timestamps_and_nulls_records_their_bounds() {
    //* Given
    let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let above_doubles = (1_u64 << 53) + 1;
    let columns: Vec<(&str, ArrayRef)> = vec![
        (
            "n",
            Arc::new(UInt64Array::from(vec![
                Some(above_doubles),
                None,
                Some(u64::MAX),
            ])),
        ),
        (
            "time",
            Arc::new(TimestampNanosecondArray::from(vec![5, -7, 6]).with_timezone("UTC")),
        ),
        ("none", Arc::new(Int64Array::from(vec![None, None, None]))),
    ];
    let schema = Schema::new(vec![
        Field::new("n", DataType::UInt64, true),
        timestamp::FIELD.as_ref().clone(),
        Field::new("none", DataType::Int64, true),
    ]);
    let arrays = columns.into_iter().map(|(_, array)| array).collect();
    let payload = RecordBatch::try_new(Arc::new(schema), arrays).expect("the columns should fit");
    let inserted = append_weight(&payload).expect("no weight is there yet");
    let retracted = negate_weight(&inserted).expect("the weights should have opposites");
    let stats = ["n", "timestamp", "none"];

    //* When
    let closed = [
        store(&backend, &inserted, &stats).await,
        store(&(Arc::new(InMemory::new()) as _), &retracted, &stats).await,
    ];

    //* Then
    let expected = [
        (
            "n",
            Some((i128::from(above_doubles), i128::from(u64::MAX))),
            1,
        ),
        ("none", None, 3),
        ("timestamp", Some((-7, 6)), 0),
    ];
    let expected =
        expected.map(|(name, range, nulls)| (name.to_owned(), ColumnBounds { range, nulls }));
    for closed in &closed {
        assert_eq!(closed.record.stats, Some(expected.clone().into()));
    }
    let json = serde_json::to_string(&closed[0].record).expect("the record should serialize");
    assert!(json.contains("\"min\":\"9007199254740993\""), "{json}");
    let decoded: crate::entry::FileRecord =
        serde_json::from_str(&json).expect("the record should decode");
    assert_eq!(decoded, closed[0].record, "no digit should be lost");
}

#[tokio::test]
async fn close_with_several_parts_records_bounds_over_all() {
    //* Given
    let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // The writer takes 1024 rows at a time. Each column has its lowest value at one end of the file
    // and its highest at the other, and `down` has one null in each part.
    let down: Int64Array = (0..2500)
        .map(|row| (row % 1024 != 1).then_some(-row))
        .collect();
    let up = UInt64Array::from_iter_values(0..2500);
    let schema = Schema::new(vec![
        Field::new("down", DataType::Int64, true),
        Field::new("up", DataType::UInt64, false),
    ]);
    let payload = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(down), Arc::new(up)]);
    let batch = append_weight(&payload.expect("the columns should fit"));
    let batch = batch.expect("no weight is there yet");

    //* When
    let closed = store(&backend, &batch, &["down", "up"]).await;

    //* Then
    assert_eq!(closed.record.rows, 2500, "one file should hold every part");
    let bounds = |range, nulls| ColumnBounds {
        range: Some(range),
        nulls,
    };
    let expected = [
        ("down".to_owned(), bounds((-2499, 0), 3)),
        ("up".to_owned(), bounds((0, 2499), 0)),
    ];
    assert_eq!(closed.record.stats, Some(expected.into()));
}

#[tokio::test]
async fn close_with_every_type_that_has_bounds_records_a_range() {
    //* Given
    let zoned = |unit| DataType::Timestamp(unit, Some("UTC".into()));
    let types = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Timestamp(TimeUnit::Second, None),
        zoned(TimeUnit::Millisecond),
        zoned(TimeUnit::Microsecond),
        zoned(TimeUnit::Nanosecond),
    ];

    for data_type in types {
        let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let schema = Schema::new(vec![Field::new("n", data_type.clone(), false)]);
        let zero = new_zeroed_array(&data_type);
        let payload = RecordBatch::try_new(Arc::new(schema), vec![zero]);
        let batch = append_weight(&payload.expect("the column should fit"));
        let batch = batch.expect("no weight is there yet");

        //* When
        let closed = store(&backend, &batch, &["n"]).await;

        //* Then
        let stats = closed.record.stats.expect("stats should be recorded");
        assert_eq!(stats["n"].range, Some((0, 0)), "{data_type}");
    }
}

#[test]
fn create_with_a_missing_stats_column_is_refused() {
    //* Given
    let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let file = FileId::new(1, [1; 10]);
    let sink = storage(&backend).files.writer(file);
    let table = declare(noise(1).schema(), &["other"]);

    //* When
    let result = FileWriter::create(file, sink, &table, FileOptions::default());

    //* Then
    assert!(matches!(result, Err(WriteFileError::Table(_))));
}

#[tokio::test]
async fn read_with_a_file_unlike_its_record_names_both_values() {
    //* Given
    let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let batch = noise(4000);
    let closed = store(&backend, &batch, &[]).await;
    let size = closed.record.bytes;
    let with = |rows, bytes| {
        let mut closed = closed.clone();
        closed.record.rows = rows;
        closed.record.bytes = bytes;
        reader(&backend, &closed, batch.schema())
    };
    let fields = vec![
        Arc::new(Field::new("other", DataType::Binary, false)),
        Arc::clone(&weight::FIELD),
    ];
    let other = reader(&backend, &closed, Arc::new(Schema::new(fields)));

    //* When
    let results = [
        read(with(3999, size)).await,
        read(with(4000, size - 1)).await,
        read(with(4000, 9)).await,
        read(with(4000, size + 1)).await,
        // The recorded end is so far off that no byte of the first request exists.
        read(with(4000, size + 1_000_000)).await,
        read(other).await,
    ];

    //* Then
    let named = [
        ["3999".to_owned(), "4000".to_owned()],
        [(size - 1).to_string(), size.to_string()],
        ["9 bytes".to_owned(), size.to_string()],
        [(size + 1).to_string(), size.to_string()],
        [(size + 1_000_000).to_string(), size.to_string()],
        ["\"other\"".to_owned(), "\"payload\"".to_owned()],
    ];
    for (result, named) in results.into_iter().zip(named) {
        let message = chain(result.expect_err("the file should be refused"));
        for value in named {
            assert!(message.contains(&value), "'{message}' should name {value}");
        }
    }
}

#[tokio::test]
async fn reader_makes_no_request_until_it_is_driven() {
    //* Given
    let store = FaultStore::scripted();
    let backend: Arc<dyn ObjectStore> = Arc::new(store.clone());
    let mut appender = appender(&backend, 1).await;
    let committed = appender.append(step(0, &[(1, "alice", 1, 1)])).await;
    committed.expect("the batch should be committed");
    let table = table(&backend).await;
    let files: Vec<FileRef> = table.files(seq(1), seq(2)).expect("commit 2 should exist");
    let before = store.requests().len();

    //* When
    let reader: FileReader<File> = table.reader(&files[0]);

    //* Then
    assert_eq!(store.requests().len(), before, "building it needs no I/O");
    // Parquet's own stream gets the rows that `Table::read` returns, from the same reader.
    let stream = ParquetRecordBatchStreamBuilder::new(reader).await;
    let stream = stream.expect("the footer should load").build();
    let batches = stream
        .expect("the stream should build")
        .try_collect::<Vec<_>>();
    let batches = batches.await.expect("the rows should decode");
    let read = table
        .read(&files[0])
        .await
        .expect("the file should be readable");
    assert_eq!(batches.len(), read.len());
    assert_eq!(batches[0].columns(), read[0].columns());
}
