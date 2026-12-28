//! Writing files in chunks: what reaches the store, and what the caller is told.

use std::{
    num::NonZeroUsize,
    sync::Arc,
};

use bytes::Bytes;
use futures::FutureExt as _;

use super::{
    backends::{
        backends,
        extension,
        file,
        group,
    },
    observed::{
        Faults,
        ObservedStore,
        timed_out,
    },
};
use crate::{
    Vfs,
    data::{
        CreateError,
        FileWrite,
        Files,
        OpenError,
        WriteError,
        WriterOptions,
        invariants::{
            StoreEvent,
            nothing_asked_after_the_end,
            nothing_completed_after_a_failed_part,
        },
    },
};

const PART: usize = 8;

fn options(max_in_flight: usize) -> WriterOptions {
    WriterOptions {
        part_size: NonZeroUsize::new(PART).expect("the part size should be non-zero"),
        max_in_flight: NonZeroUsize::new(max_in_flight).expect("the limit should be non-zero"),
    }
}

/// `len` bytes of which no two parts are equal.
fn content(len: usize) -> Bytes {
    (0..len).map(|n| (n * 7 % 251) as u8).collect()
}

fn files(backend: &Arc<ObservedStore>) -> Files {
    Vfs::new(Arc::clone(backend) as _).files(group(1), extension("parquet"))
}

/// Writes `content` in chunks that do not line up with the parts.
async fn write_all(writer: &mut impl FileWrite, content: &Bytes) -> Result<(), WriteError> {
    for start in (0..content.len()).step_by(5) {
        let end = content.len().min(start + 5);
        writer.write(content.slice(start..end)).await?;
    }
    Ok(())
}

#[tokio::test]
async fn close_with_any_size_makes_the_file_readable_byte_for_byte() {
    for size in [0, 1, PART - 1, PART, PART + 1, 3 * PART, 9 * PART + 3] {
        for backend in backends().await {
            //* Given
            let files = Vfs::new(backend).files(group(1), extension("parquet"));
            let content = content(size);
            let mut writer = files.writer_with(file(1), options(2));
            write_all(&mut writer, &content)
                .await
                .expect("the chunks should be accepted");

            //* When
            let result = writer.close().await;

            //* Then
            let written = result.expect("the file should be stored");
            assert_eq!(written.size, size as u64, "the size should be reported");
            assert!(written.e_tag.is_some(), "the ETag should be passed on");
            let opened = files.open(file(1)).await.expect("the file should exist");
            assert_eq!(opened.size(), written.size, "the sizes should agree");
            let halves = [0..size as u64 / 2, size as u64 / 2..size as u64];
            for range in halves.clone().into_iter().filter(|range| !range.is_empty()) {
                let part = opened.read_range(range.clone()).await;
                let expected = content.slice(range.start as usize..range.end as usize);
                assert_eq!(part.expect("the range should be readable"), expected);
            }
            if size > 1 {
                let parts = opened.read_ranges(&halves).await;
                let parts = parts.expect("the ranges should be readable");
                assert_eq!(parts.concat(), content, "the ranges should be the file");
            }
            let whole = opened.read().await.expect("the file should be readable");
            assert_eq!(whole, content, "{size} bytes should read back");
        }
    }
}

#[tokio::test]
async fn close_with_file_under_one_part_sends_one_conditional_put() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let mut writer = files(&backend).writer_with(file(1), options(2));
    write_all(&mut writer, &content(PART - 1))
        .await
        .expect("the chunks should be accepted");

    //* When
    let result = writer.close().await;

    //* Then
    assert!(result.is_ok(), "the file should be stored: {result:?}");
    let seen = backend.seen();
    assert_eq!(seen.events, [StoreEvent::PutAsked], "one request");
    assert_eq!(seen.puts, ["Create"], "the put should be conditional");
}

#[tokio::test]
async fn close_with_small_file_on_existing_id_returns_already_exists() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let files = files(&backend);
    let first = Bytes::from_static(b"first");
    files
        .create(file(1), first.clone())
        .await
        .expect("the file should be new");
    let mut writer = files.writer_with(file(1), options(2));
    write_all(&mut writer, &content(PART - 1))
        .await
        .expect("the chunks should be accepted");

    //* When
    let result = writer.close().await;

    //* Then
    assert!(
        matches!(result, Err(CreateError::AlreadyExists(_))),
        "{result:?}"
    );
    let stored = files.open(file(1)).await.expect("the file should exist");
    let stored = stored.read().await.expect("the file should be readable");
    assert_eq!(stored, first, "the first file should be unchanged");
}

#[tokio::test]
async fn close_with_many_parts_never_exceeds_the_limit_in_flight() {
    for limit in [1, 2, 3] {
        //* Given
        let backend = ObservedStore::new(Faults::default());
        let mut writer = files(&backend).writer_with(file(1), options(limit));
        // One chunk that holds every part, so that only the limit holds them back.
        writer
            .write(content(9 * PART + 3))
            .await
            .expect("the chunk should be accepted");

        //* When
        let result = writer.close().await;

        //* Then
        assert!(result.is_ok(), "the file should be stored: {result:?}");
        let seen = backend.seen();
        assert_eq!(seen.most_in_flight, limit, "the limit should be reached");
        let mut expected = vec![StoreEvent::OpenAsked];
        expected.extend([StoreEvent::PartAsked; 10]);
        expected.extend([StoreEvent::CompleteAsked, StoreEvent::CompleteConfirmed]);
        assert_eq!(seen.events, expected, "no other request should be sent");
    }
}

/// Real stores refuse a short part that is not the last. `InMemory` takes any size.
#[tokio::test]
async fn close_after_chunks_that_span_parts_sends_only_the_last_part_short() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let mut writer = files(&backend).writer_with(file(1), options(2));
    write_all(&mut writer, &content(3 * PART + 1))
        .await
        .expect("the chunks should be accepted");

    //* When
    let result = writer.close().await;

    //* Then
    assert!(result.is_ok(), "the file should be stored: {result:?}");
    assert_eq!(
        backend.seen().part_sizes,
        [PART, PART, PART, 1],
        "every part but the last should have the full size"
    );
}

#[test]
fn default_writer_options_have_parts_that_real_stores_accept() {
    //* Given
    let smallest = 5 * 1024 * 1024;

    //* When
    let options = WriterOptions::default();

    //* Then
    assert!(
        options.part_size.get() >= smallest,
        "a store refuses a file with smaller parts: {options:?}"
    );
}

#[tokio::test]
async fn write_with_limit_reached_waits() {
    //* Given
    let backend = ObservedStore::new(Faults {
        stalled: true,
        ..Faults::default()
    });
    let mut writer = files(&backend).writer_with(file(1), options(2));
    writer
        .write(content(2 * PART))
        .await
        .expect("two parts should fit the limit");

    //* When
    let result = writer.write(content(PART)).now_or_never();

    //* Then
    assert!(result.is_none(), "a third part should wait: {result:?}");
    assert_eq!(backend.seen().most_in_flight, 2, "it should not be sent");
}

#[tokio::test]
async fn write_with_large_chunk_sends_its_shared_buffer() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let mut writer = files(&backend).writer_with(file(1), options(2));
    let chunk = content(2 * PART);

    //* When
    let result = writer.write(chunk.clone()).await;

    //* Then
    assert!(result.is_ok(), "the chunk should be accepted: {result:?}");
    let expected = [&chunk[..], &chunk[PART..]].map(|part| part.as_ptr().addr());
    assert_eq!(backend.seen().chunks, expected, "no byte should be copied");
}

#[tokio::test]
async fn close_with_failed_part_aborts_and_leaves_no_file() {
    for part in 0..4 {
        //* Given
        let backend = ObservedStore::new(Faults {
            part: Some(part),
            ..Faults::default()
        });
        let files = files(&backend);
        let mut writer = files.writer_with(file(1), options(4));
        // All parts are in flight and none was answered, so `close` meets the failure.
        writer
            .write(content(3 * PART + 1))
            .await
            .expect("the failure should not be known yet");

        //* When
        let result = writer.close().await;

        //* Then
        assert!(
            matches!(result, Err(CreateError::Indeterminate(_))),
            "{result:?}"
        );
        let write = writer.write(content(1)).await;
        assert!(matches!(write, Err(WriteError::Ended)), "{write:?}");
        let close = writer.close().await;
        assert!(
            matches!(close, Err(CreateError::Indeterminate(_))),
            "{close:?}"
        );
        writer.abort().await;
        let opened = files.open(file(1)).await;
        assert!(matches!(opened, Err(OpenError::NotFound(_))), "{opened:?}");
        let events = &backend.seen().events;
        assert!(nothing_completed_after_a_failed_part(events), "{events:?}");
        assert!(nothing_asked_after_the_end(events), "{events:?}");
        assert_eq!(events.last(), Some(&StoreEvent::AbortAsked), "{events:?}");
    }
}

#[tokio::test]
async fn write_with_failed_part_returns_the_failure_and_aborts() {
    //* Given
    let backend = ObservedStore::new(Faults {
        part: Some(0),
        ..Faults::default()
    });
    let mut writer = files(&backend).writer_with(file(1), options(1));

    //* When
    let result = writer.write(content(2 * PART)).await;

    //* Then
    assert!(matches!(result, Err(WriteError::Failed(_))), "{result:?}");
    let events = &backend.seen().events;
    assert_eq!(events.last(), Some(&StoreEvent::AbortAsked), "{events:?}");
}

#[tokio::test]
async fn write_with_upload_that_cannot_open_ends_the_writer() {
    //* Given
    let backend = ObservedStore::new(Faults {
        open: true,
        ..Faults::default()
    });
    let mut writer = files(&backend).writer_with(file(1), options(1));

    //* When
    let result = writer.write(content(PART)).await;

    //* Then
    assert!(matches!(result, Err(WriteError::Failed(_))), "{result:?}");
    let close = writer.close().await;
    assert!(
        matches!(close, Err(CreateError::Indeterminate(_))),
        "{close:?}"
    );
    assert_eq!(
        backend.seen().events,
        [StoreEvent::OpenAsked],
        "one request"
    );
}

/// The second reply is what S3 clients make of a conflict. It must not read as "wrote nothing".
#[tokio::test]
async fn close_with_lost_completion_returns_indeterminate_and_file_is_whole() {
    let conflict = || object_store::Error::AlreadyExists {
        path: String::new(),
        source: "409 Conflict".into(),
    };
    for reply in [timed_out, conflict] {
        //* Given
        let backend = ObservedStore::new(Faults {
            completion_reply: Some(reply),
            ..Faults::default()
        });
        let files = files(&backend);
        let content = content(2 * PART + 1);
        let mut writer = files.writer_with(file(1), options(2));
        write_all(&mut writer, &content)
            .await
            .expect("the chunks should be accepted");

        //* When
        let result = writer.close().await;

        //* Then
        assert!(
            matches!(result, Err(CreateError::Indeterminate(_))),
            "{result:?}"
        );
        let stored = files.open(file(1)).await.expect("the file should exist");
        let stored = stored.read().await.expect("the file should be readable");
        assert_eq!(stored, content, "the file should be whole");
    }
}

#[tokio::test]
async fn drop_before_close_leaves_no_file() {
    for size in [PART - 1, 3 * PART] {
        //* Given
        let files = files(&ObservedStore::new(Faults::default()));
        let mut writer = files.writer_with(file(1), options(2));
        write_all(&mut writer, &content(size))
            .await
            .expect("the chunks should be accepted");

        //* When
        drop(writer);

        //* Then
        let opened = files.open(file(1)).await;
        assert!(matches!(opened, Err(OpenError::NotFound(_))), "{opened:?}");
    }
}

#[tokio::test]
async fn abort_with_open_upload_aborts_once_and_ends_the_writer() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let files = files(&backend);
    let mut writer = files.writer_with(file(1), options(2));
    writer
        .write(content(PART))
        .await
        .expect("the chunk should be accepted");

    //* When
    writer.abort().await;

    //* Then
    writer.abort().await;
    let close = writer.close().await;
    assert!(
        matches!(close, Err(CreateError::Indeterminate(_))),
        "{close:?}"
    );
    let expected = [
        StoreEvent::OpenAsked,
        StoreEvent::PartAsked,
        StoreEvent::AbortAsked,
    ];
    assert_eq!(backend.seen().events, expected, "one abort, and no more");
    let opened = files.open(file(1)).await;
    assert!(matches!(opened, Err(OpenError::NotFound(_))), "{opened:?}");
}

/// A `select!` that drops a write must not lead to a file without its bytes.
#[tokio::test]
async fn close_after_cancelled_write_fails_and_leaves_no_file() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let files = files(&backend);
    let mut writer = files.writer_with(file(1), options(1));
    let cancelled = writer.write(content(3 * PART)).now_or_never();
    assert!(cancelled.is_none(), "the write should still be waiting");

    //* When
    let result = writer.close().await;

    //* Then
    assert!(
        matches!(result, Err(CreateError::Indeterminate(_))),
        "{result:?}"
    );
    let opened = files.open(file(1)).await;
    assert!(matches!(opened, Err(OpenError::NotFound(_))), "{opened:?}");
    let events = &backend.seen().events;
    assert_eq!(events.last(), Some(&StoreEvent::AbortAsked), "{events:?}");
}

/// The documented limit: the writer does not arbitrate, so an ID must be used by one upload only.
#[tokio::test]
async fn close_with_two_writers_of_one_id_stores_one_of_the_files_whole() {
    for backend in backends().await {
        //* Given
        let files = Vfs::new(backend).files(group(1), extension("parquet"));
        let contents = [1_u8, 2].map(|writer| Bytes::from(vec![writer; 3 * PART + 1]));
        let [mut first, mut second] = [(); 2].map(|()| files.writer_with(file(1), options(2)));
        for (writer, content) in [(&mut first, &contents[0]), (&mut second, &contents[1])] {
            write_all(writer, content)
                .await
                .expect("the chunks should be accepted");
        }

        //* When
        let outcomes = futures::join!(first.close(), second.close());

        //* Then
        assert!(matches!(outcomes, (Ok(_), Ok(_))), "{outcomes:?}");
        let stored = files.open(file(1)).await.expect("the file should exist");
        let stored = stored.read().await.expect("the file should be readable");
        assert!(contents.contains(&stored), "no mix of both: {stored:?}");
    }
}

/// Callers spawn these operations on a multi-threaded runtime.
#[test]
fn writer_operations_are_send() {
    //* Given
    fn assert_send<T: Send>(value: T) -> T {
        value
    }
    let files = files(&ObservedStore::new(Faults::default()));

    //* When
    let operation = assert_send(async move {
        let mut writer = files.writer(file(1));
        let written = writer.write(Bytes::new()).await;
        (written, writer.close().await, writer.abort().await)
    });

    //* Then
    drop(operation);
}
