//! Creating, claiming, reading and removing objects.

use std::sync::Arc;

use bytes::Bytes;

use super::backends::{
    backends,
    extension,
    file,
    group,
};
use crate::{
    Vfs,
    data::{
        OpenError,
        ReadError,
    },
    meta::{
        PublishError,
        Seq,
    },
};

#[tokio::test]
async fn publish_from_two_vfs_with_one_number_has_one_winner() {
    for backend in backends().await {
        //* Given
        let seq = Seq::new(42);
        let writers = [1_u8, 2].map(|writer| {
            let catalog = Vfs::new(Arc::clone(&backend)).catalog(group(1), extension("json"));
            (catalog, Bytes::from(vec![writer; 8]))
        });
        let [(first, first_bytes), (second, second_bytes)] = &writers;

        //* When
        let outcomes = futures::join!(
            first.publish(seq, first_bytes.clone()),
            second.publish(seq, second_bytes.clone()),
        );

        //* Then
        let winner = match outcomes {
            (Ok(()), Err(PublishError::Taken(_))) => first_bytes,
            (Err(PublishError::Taken(_)), Ok(())) => second_bytes,
            outcomes => panic!("exactly one writer should win: {outcomes:?}"),
        };
        for (catalog, _) in &writers {
            let stored = catalog.entry(seq).await.expect("the entry should exist");
            assert_eq!(&stored, winner, "the entry should hold the winner's bytes");
        }
    }
}

#[tokio::test]
async fn read_with_file_deleted_after_open_returns_not_found() {
    for backend in backends().await {
        //* Given
        let files = Vfs::new(backend).files(group(1), extension("parquet"));
        let content = Bytes::from_static(b"content");
        files
            .create(file(1), content)
            .await
            .expect("the file should be new");
        let opened = files.open(file(1)).await.expect("the file should exist");
        files
            .delete(file(1))
            .await
            .expect("the file should be deleted");

        //* When
        let result = opened.read().await;

        //* Then
        assert!(
            matches!(result, Err(ReadError::NotFound(_))),
            "an open file should not keep the content alive: {result:?}"
        );
    }
}

#[tokio::test]
async fn read_range_with_file_created_again_after_open_returns_not_found() {
    for backend in backends().await {
        //* Given
        let files = Vfs::new(backend).files(group(1), extension("parquet"));
        files
            .create(file(1), Bytes::from_static(b"first"))
            .await
            .expect("the file should be new");
        let opened = files.open(file(1)).await.expect("the file should exist");
        files
            .delete(file(1))
            .await
            .expect("the file should be deleted");
        files
            .create(file(1), Bytes::from_static(b"other"))
            .await
            .expect("a deleted ID should be free");

        //* When
        let result = opened.read_range(0..3).await;

        //* Then
        assert!(
            matches!(result, Err(ReadError::NotFound(_))),
            "a read should never return another file's bytes: {result:?}"
        );
    }
}

#[tokio::test]
async fn open_with_other_extension_returns_not_found() {
    for backend in backends().await {
        //* Given
        let vfs = Vfs::new(backend);
        vfs.files(group(1), extension("parquet"))
            .create(file(1), Bytes::new())
            .await
            .expect("the file should be new");
        let indexes = vfs.files(group(1), extension("idx"));

        //* When
        let result = indexes.open(file(1)).await;

        //* Then
        assert!(
            matches!(result, Err(OpenError::NotFound(_))),
            "a handle should see one extension: {result:?}"
        );
    }
}

/// Callers spawn these operations on a multi-threaded runtime, which `async fn` does not promise.
#[test]
fn operations_with_shared_handles_are_send() {
    //* Given
    fn assert_send<T: Send>(value: T) -> T {
        value
    }
    let vfs = Vfs::new(Arc::new(object_store::memory::InMemory::new()));
    let catalog = vfs.catalog(group(1), extension("json"));
    let files = vfs.files(group(1), extension("parquet"));

    //* When
    let operations = (
        assert_send(catalog.publish(Seq::new(1), Bytes::new())),
        assert_send(catalog.entry(Seq::new(1))),
        assert_send(catalog.retire(Seq::new(1))),
        assert_send(files.create(file(1), Bytes::new())),
        assert_send(async {
            let opened = files.open(file(1)).await.expect("the file should exist");
            (opened.read_range(0..1).await, opened.read().await)
        }),
        assert_send(files.delete(file(1))),
        assert_send((
            catalog.seqs(),
            catalog.seqs_after(Seq::new(1)),
            catalog.list(),
        )),
        assert_send(vfs.groups()),
    );

    //* Then
    drop(operations);
}
