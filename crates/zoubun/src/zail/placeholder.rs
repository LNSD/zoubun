//! An object store that a scan names and never calls.

use std::sync::{
    Arc,
    LazyLock,
};

use async_trait::async_trait;
use datafusion::{
    execution::{
        object_store::ObjectStoreUrl,
        runtime_env::RuntimeEnv,
    },
    object_store::{
        CopyOptions,
        Error,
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
        path::Path,
    },
};
use futures::{
    StreamExt as _,
    stream::{
        self,
        BoxStream,
    },
};

/// The URL that scans of ZAIL tables name.
///
/// One is enough for all tables, because what is registered there is the same for each.
pub(super) static URL: LazyLock<ObjectStoreUrl> = LazyLock::new(|| {
    // SAFETY: the literal has a scheme and a host, and no path.
    ObjectStoreUrl::parse("zail://table").expect("the URL should be valid")
});

/// Lets `runtime` run scans that name [`URL`].
///
/// DataFusion looks a store up before it opens a file, also when the files are read in another way.
pub(super) fn register(runtime: &RuntimeEnv) {
    runtime.register_object_store((*URL).as_ref(), Arc::new(Placeholder));
}

/// Fails every call, so that no read can go around the filesystem that a table is stored in.
#[derive(Debug)]
struct Placeholder;

impl std::fmt::Display for Placeholder {
    /// Formats the name of the store, for the messages of DataFusion.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ZAIL placeholder")
    }
}

#[async_trait]
impl ObjectStore for Placeholder {
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(refusal())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Err(refusal())
    }

    async fn get_opts(&self, _: &Path, _: GetOptions) -> Result<GetResult> {
        Err(refusal())
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        stream::once(async { Err(refusal()) }).boxed()
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        stream::once(async { Err(refusal()) }).boxed()
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> Result<ListResult> {
        Err(refusal())
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(refusal())
    }
}

fn refusal() -> Error {
    Error::Generic {
        store: "ZAIL placeholder",
        source: "files of a ZAIL table are read through its reader".into(),
    }
}
