//! The backends the tests run on, and the names they share.

use std::sync::{
    Arc,
    Mutex,
};

use bytes::Bytes;
use futures::{
    StreamExt as _,
    TryStreamExt as _,
    stream::BoxStream,
};
use object_store::{
    CopyOptions,
    GetOptions,
    GetResult,
    ListResult,
    MultipartUpload,
    ObjectMeta,
    ObjectStore,
    PutMode,
    PutMultipartOptions,
    PutOptions,
    PutPayload,
    PutResult,
    memory::InMemory,
    path::Path,
    prefix::PrefixStore,
};

use crate::{
    Extension,
    FileId,
    GroupId,
};

/// The ID numbered `n`. Different numbers give different IDs.
pub fn group(n: u8) -> GroupId {
    GroupId::new(0x01a2_bcce_d000, [n; 10])
}

/// The ID numbered `n`. Different numbers give different IDs.
pub fn file(n: u8) -> FileId {
    FileId::new(0x01a2_bcce_d001, [n; 10])
}

pub fn extension(text: &str) -> Extension {
    text.parse().expect("the extension should be canonical")
}

/// One empty backend of each kind the suite must pass on.
///
/// The prefixed one shares its store with two other roots that hold a group of their own. One of
/// them has a name that starts with the prefix. A listing that left its root would return `group(9)`.
pub async fn backends() -> [Arc<dyn ObjectStore>; 2] {
    let shared = Arc::new(InMemory::new());
    for root in ["other", "zoubun/prod2"] {
        let neighbour = PrefixStore::new(Arc::clone(&shared), root);
        place(
            &neighbour,
            &format!("{}/data/{}.parquet", group(9), file(9)),
        )
        .await;
    }
    [
        Arc::new(InMemory::new()),
        Arc::new(PrefixStore::new(shared, "zoubun/prod")),
    ]
}

/// Puts an object under a key of the test's choosing, past the crate.
pub async fn place(backend: &dyn ObjectStore, key: &str) {
    let key = Path::parse(key).expect("the key should be a valid path");
    backend
        .put_opts(
            &key,
            Bytes::from_static(b"foreign").into(),
            PutMode::Create.into(),
        )
        .await
        .expect("the key should be free");
}

/// The answer of a [`FailingStore`].
pub type Answer = fn() -> object_store::Error;

/// A backend that gives one answer to every request, and counts them.
#[derive(Debug)]
pub struct FailingStore {
    answer: Answer,
    /// One line per request, the method and its put mode.
    pub requests: Mutex<Vec<String>>,
}

impl FailingStore {
    pub fn new(answer: Answer) -> Arc<Self> {
        Arc::new(Self {
            answer,
            requests: Mutex::default(),
        })
    }

    fn refuse(&self, request: impl Into<String>) -> object_store::Error {
        self.requests
            .lock()
            .expect("no holder of the lock should panic")
            .push(request.into());
        (self.answer)()
    }
}

impl std::fmt::Display for FailingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FailingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FailingStore {
    async fn put_opts(
        &self,
        _: &Path,
        _: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        Err(self.refuse(format!("put {:?}", options.mode)))
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Err(self.refuse("put_multipart"))
    }

    async fn get_opts(&self, _: &Path, _: GetOptions) -> object_store::Result<GetResult> {
        Err(self.refuse("get"))
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let error = self.refuse("delete");
        let mut error = Some(error);
        locations
            .and_then(move |path| futures::future::ready(error.take().map_or(Ok(path), Err)))
            .boxed()
    }

    /// A page with one good entry, the failure, and one more good entry.
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.cloned().unwrap_or_default();
        let entry = |seq: u64| ObjectMeta {
            location: prefix.clone().join(format!("{seq:020}.json")),
            last_modified: Default::default(),
            size: 0,
            e_tag: None,
            version: None,
        };
        futures::stream::iter([Ok(entry(1)), Err(self.refuse("list")), Ok(entry(2))]).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        Err(self.refuse("list_with_delimiter"))
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(self.refuse("copy"))
    }
}
