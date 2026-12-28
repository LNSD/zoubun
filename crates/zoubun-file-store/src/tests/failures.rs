//! What a caller is told when the backend refuses or fails.

use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt as _;
use object_store::path::Path;

use super::backends::{
    Answer,
    FailingStore,
    extension,
    file,
    group,
};
use crate::{
    Vfs,
    data::{
        CreateError,
        DeleteError,
        OpenError,
    },
    meta::{
        EntryError,
        ListError,
        PublishError,
        RetireError,
        Seq,
    },
};

const NOT_IMPLEMENTED: Answer = || object_store::Error::NotImplemented {
    operation: "conditional put".into(),
    implementer: "FailingStore".into(),
};
const TIMED_OUT: Answer = || object_store::Error::Generic {
    store: "FailingStore",
    source: "timed out".into(),
};
const NOT_FOUND: Answer = || object_store::Error::NotFound {
    path: String::new(),
    source: "404".into(),
};
const UNREADABLE_KEY: Answer = || object_store::Error::InvalidPath {
    source: Path::parse("meta//42.json").expect_err("an empty segment should not parse"),
};

#[tokio::test]
async fn publish_without_conditional_create_returns_unsupported_after_one_put() {
    //* Given
    let backend = FailingStore::new(NOT_IMPLEMENTED);
    let catalog = Vfs::new(Arc::clone(&backend) as _).catalog(group(1), extension("json"));

    //* When
    let result = catalog.publish(Seq::new(1), Bytes::new()).await;

    //* Then
    assert!(
        matches!(result, Err(PublishError::Unsupported(_))),
        "{result:?}"
    );
    let requests = backend.requests.lock().expect("the lock should be free");
    assert_eq!(*requests, ["put Create"], "no other put should follow");
}

#[tokio::test]
async fn create_without_conditional_create_returns_unsupported_after_one_put() {
    //* Given
    let backend = FailingStore::new(NOT_IMPLEMENTED);
    let files = Vfs::new(Arc::clone(&backend) as _).files(group(1), extension("parquet"));

    //* When
    let result = files.create(file(1), Bytes::new()).await;

    //* Then
    assert!(
        matches!(result, Err(CreateError::Unsupported(_))),
        "{result:?}"
    );
    let requests = backend.requests.lock().expect("the lock should be free");
    assert_eq!(*requests, ["put Create"], "no other put should follow");
}

#[tokio::test]
async fn publish_with_unclear_failure_returns_indeterminate_after_one_put() {
    //* Given
    let backend = FailingStore::new(TIMED_OUT);
    let catalog = Vfs::new(Arc::clone(&backend) as _).catalog(group(1), extension("json"));

    //* When
    let result = catalog.publish(Seq::new(1), Bytes::new()).await;

    //* Then
    assert!(
        matches!(result, Err(PublishError::Indeterminate(_))),
        "{result:?}"
    );
    let requests = backend.requests.lock().expect("the lock should be free");
    assert_eq!(
        *requests,
        ["put Create"],
        "nothing should be retried or read back"
    );
}

#[tokio::test]
async fn create_with_unclear_failure_returns_indeterminate_after_one_put() {
    //* Given
    let backend = FailingStore::new(TIMED_OUT);
    let files = Vfs::new(Arc::clone(&backend) as _).files(group(1), extension("parquet"));

    //* When
    let result = files.create(file(1), Bytes::new()).await;

    //* Then
    assert!(
        matches!(result, Err(CreateError::Indeterminate(_))),
        "{result:?}"
    );
    let requests = backend.requests.lock().expect("the lock should be free");
    assert_eq!(
        *requests,
        ["put Create"],
        "nothing should be retried or read back"
    );
}

#[tokio::test]
async fn entry_with_unclear_failure_returns_failed() {
    //* Given
    let catalog = Vfs::new(FailingStore::new(TIMED_OUT)).catalog(group(1), extension("json"));

    //* When
    let result = catalog.entry(Seq::new(1)).await;

    //* Then
    assert!(
        matches!(result, Err(EntryError::Failed(_))),
        "an unclear failure should not read as a missing object: {result:?}"
    );
}

#[tokio::test]
async fn open_with_unclear_failure_returns_failed() {
    //* Given
    let files = Vfs::new(FailingStore::new(TIMED_OUT)).files(group(1), extension("parquet"));

    //* When
    let result = files.open(file(1)).await;

    //* Then
    assert!(
        matches!(result, Err(OpenError::Failed(_))),
        "an unclear failure should not read as a missing object: {result:?}"
    );
}

#[tokio::test]
async fn retire_with_unclear_failure_returns_indeterminate() {
    //* Given
    let catalog = Vfs::new(FailingStore::new(TIMED_OUT)).catalog(group(1), extension("json"));

    //* When
    let result = catalog.retire(Seq::new(1)).await;

    //* Then
    assert!(
        matches!(result, Err(RetireError::Indeterminate(_))),
        "the object may or may not be gone: {result:?}"
    );
}

#[tokio::test]
async fn delete_with_unclear_failure_returns_indeterminate() {
    //* Given
    let files = Vfs::new(FailingStore::new(TIMED_OUT)).files(group(1), extension("parquet"));

    //* When
    let result = files.delete(file(1)).await;

    //* Then
    assert!(
        matches!(result, Err(DeleteError::Indeterminate(_))),
        "the object may or may not be gone: {result:?}"
    );
}

/// `InMemory` answers `Ok` to the delete of a missing object. Other stores answer `NotFound`.
#[tokio::test]
async fn retire_with_not_found_answer_succeeds() {
    //* Given
    let catalog = Vfs::new(FailingStore::new(NOT_FOUND)).catalog(group(1), extension("json"));

    //* When
    let result = catalog.retire(Seq::new(1)).await;

    //* Then
    assert!(
        matches!(result, Ok(())),
        "a missing object should count as removed: {result:?}"
    );
}

/// `InMemory` answers `Ok` to the delete of a missing object. Other stores answer `NotFound`.
#[tokio::test]
async fn delete_with_not_found_answer_succeeds() {
    //* Given
    let files = Vfs::new(FailingStore::new(NOT_FOUND)).files(group(1), extension("parquet"));

    //* When
    let result = files.delete(file(1)).await;

    //* Then
    assert!(
        matches!(result, Ok(())),
        "a missing object should count as removed: {result:?}"
    );
}

#[tokio::test]
async fn seqs_with_failure_in_the_middle_ends_with_it() {
    //* Given
    let vfs = Vfs::new(FailingStore::new(TIMED_OUT));
    let catalog = vfs.catalog(group(1), extension("json"));

    //* When
    let items = catalog.seqs().collect::<Vec<_>>().await;

    //* Then
    assert!(
        matches!(&items[..], [Ok(_), Err(ListError::Failed(_))]),
        "the backend's items after the failure should not be yielded: {items:?}"
    );
}

#[tokio::test]
async fn seqs_with_key_that_is_no_path_ends_in_foreign() {
    //* Given
    let vfs = Vfs::new(FailingStore::new(UNREADABLE_KEY));
    let catalog = vfs.catalog(group(1), extension("json"));

    //* When
    let items = catalog.seqs().collect::<Vec<_>>().await;

    //* Then
    assert!(
        matches!(&items[..], [Ok(_), Err(ListError::Foreign { name })] if name == "meta//42.json"),
        "a key upstream cannot represent should be foreign: {items:?}"
    );
}
