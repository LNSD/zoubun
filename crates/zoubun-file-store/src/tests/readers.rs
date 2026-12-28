//! Readers that are built without I/O, and reads of several ranges.

use std::{
    ops::Range,
    sync::Arc,
};

use bytes::Bytes;

use super::{
    backends::{
        extension,
        file,
        group,
    },
    observed::{
        Faults,
        ObservedStore,
    },
};
use crate::{
    Vfs,
    data::{
        FileRead,
        Files,
        ReadError,
    },
};

/// Above the distance up to which ranges are merged.
const FAR: u64 = 3 * 1024 * 1024;

fn files(backend: &Arc<ObservedStore>) -> Files {
    Vfs::new(Arc::clone(backend) as _).files(group(1), extension("parquet"))
}

/// A file that reaches past [`FAR`], and its content.
async fn stored(files: &Files) -> Bytes {
    let content: Bytes = (0..FAR + 100).map(|n| (n % 251) as u8).collect();
    files
        .create(file(1), content.clone())
        .await
        .expect("the file should be new");
    content
}

async fn replace(files: &Files, content: Bytes) {
    files
        .delete(file(1))
        .await
        .expect("the file should be deleted");
    files
        .create(file(1), content)
        .await
        .expect("a deleted ID should be free");
}

#[tokio::test]
async fn file_with_recorded_size_sends_nothing_before_the_first_read() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let files = files(&backend);
    let content = stored(&files).await;

    //* When
    let reader = files.file(file(1), content.len() as u64);

    //* Then
    assert_eq!(reader.size(), content.len() as u64, "the size as given");
    assert_eq!(backend.seen().gets, [], "no request should be sent");
    let read = reader.read_range(3..9).await;
    let read = read.expect("the range should be readable");
    assert_eq!(read, content.slice(3..9));
    assert_eq!(backend.seen().gets, [Some(3..9)], "one request");
}

#[tokio::test]
async fn read_range_with_missing_file_returns_not_found() {
    //* Given
    let reader = files(&ObservedStore::new(Faults::default())).file(file(1), 10);

    //* When
    let result = reader.read_range(0..1).await;

    //* Then
    assert!(matches!(result, Err(ReadError::NotFound(_))), "{result:?}");
}

#[tokio::test]
async fn read_range_with_file_replaced_after_first_read_returns_not_found() {
    //* Given
    let files = files(&ObservedStore::new(Faults::default()));
    let content = stored(&files).await;
    let reader = files.file(file(1), content.len() as u64);
    let clone = reader.clone();
    reader
        .read_range(0..1)
        .await
        .expect("the range should be readable");
    replace(&files, content).await;

    //* When
    let result = reader.read_range(1..2).await;

    //* Then
    assert!(matches!(result, Err(ReadError::NotFound(_))), "{result:?}");
    let result = clone.read_range(1..2).await;
    assert!(
        matches!(result, Err(ReadError::NotFound(_))),
        "a clone should be bound to the same file: {result:?}"
    );
}

/// Both requests are sent before an ETag is known, so no condition protects the second.
#[tokio::test]
async fn read_range_with_file_replaced_between_two_first_reads_returns_not_found() {
    //* Given
    let files = files(&ObservedStore::new(Faults::default()));
    let content = stored(&files).await;
    let reader = files.file(file(1), content.len() as u64);
    let mut late = std::pin::pin!(reader.read_range(1..2));
    assert!(
        futures::poll!(&mut late).is_pending(),
        "the late read should be sent and not answered"
    );
    reader
        .read_range(0..1)
        .await
        .expect("the range should be readable");
    replace(&files, content).await;

    //* When
    let result = late.await;

    //* Then
    assert!(matches!(result, Err(ReadError::NotFound(_))), "{result:?}");
}

#[tokio::test]
async fn read_ranges_returns_what_single_reads_return_with_fewer_requests() {
    //* Given
    let backend = ObservedStore::new(Faults::default());
    let files = files(&backend);
    let content = stored(&files).await;
    let reader = files.file(file(1), content.len() as u64);
    // Out of order, adjacent, overlapping, repeated, and one cut off at the end of the file.
    let ranges = [FAR..FAR + 500, 10..20, 0..10, 15..30, 10..20, 40..41];
    let mut single = Vec::new();
    for range in ranges.clone() {
        let read = reader.read_range(range).await;
        single.push(read.expect("the range should be readable"));
    }
    backend.seen().gets.clear();

    //* When
    let result = FileRead::read_ranges(&reader, &ranges).await;

    //* Then
    let together = result.expect("the ranges should be readable");
    assert_eq!(together, single, "the answers should be the same");
    let expected = [Some(0..41), Some(FAR..FAR + 500)];
    assert_eq!(
        backend.seen().gets,
        expected,
        "near ranges should be merged"
    );
}

/// `read_range` refuses each of these ranges, and merging must not hide it or panic.
#[tokio::test]
async fn read_ranges_with_range_that_holds_no_byte_returns_failed() {
    //* Given
    let files = files(&ObservedStore::new(Faults::default()));
    let content = stored(&files).await;
    let size = content.len() as u64;
    let reader = files.file(file(1), size);
    #[expect(clippy::reversed_empty_ranges, reason = "a caller can pass one")]
    let refused: [Range<u64>; 5] = [
        5..5,
        9..5,
        size..size + 1,
        size + 9..size + 10,
        2 * size..3 * size,
    ];

    for range in refused {
        //* When
        let result = reader.read_ranges(&[size - 10..size, range.clone()]).await;

        //* Then
        assert!(
            matches!(result, Err(ReadError::Failed(_))),
            "{range:?}: {result:?}"
        );
        let single = reader.read_range(range).await;
        assert!(matches!(single, Err(ReadError::Failed(_))), "{single:?}");
    }
}

#[tokio::test]
async fn read_ranges_with_file_replaced_returns_not_found() {
    //* Given
    let files = files(&ObservedStore::new(Faults::default()));
    let content = stored(&files).await;
    let reader = files.open(file(1)).await.expect("the file should exist");
    replace(&files, content).await;

    //* When
    let result = reader.read_ranges(&[0..1, 5..6]).await;

    //* Then
    assert!(matches!(result, Err(ReadError::NotFound(_))), "{result:?}");
}
