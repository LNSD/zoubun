//! A backend in memory that records its requests and fails the ones a test names.

use std::{
    ops::Range,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
    },
};

use futures::{
    FutureExt as _,
    stream::BoxStream,
};
use object_store::{
    CopyOptions,
    GetOptions,
    GetRange,
    GetResult,
    ListResult,
    MultipartUpload,
    ObjectMeta,
    ObjectStore,
    PutMultipartOptions,
    PutOptions,
    PutPayload,
    PutResult,
    UploadPart,
    memory::InMemory,
    path::Path,
};

use crate::data::invariants::StoreEvent;

/// Which requests of an upload fail. Parts are numbered from 0.
#[derive(Debug, Clone, Copy, Default)]
pub struct Faults {
    pub open: bool,
    pub part: Option<usize>,
    /// The completion takes effect and its answer is this error.
    pub completion_reply: Option<fn() -> object_store::Error>,
    /// Parts are never answered.
    pub stalled: bool,
}

/// What the backend was asked.
#[derive(Debug, Default)]
pub struct Seen {
    pub events: Vec<StoreEvent>,
    /// The put modes, one per put.
    pub puts: Vec<String>,
    pub gets: Vec<Option<Range<u64>>>,
    /// Where each chunk of each part starts in memory.
    pub chunks: Vec<usize>,
    /// The length of each part, in the order they were sent.
    pub part_sizes: Vec<usize>,
    pub in_flight: usize,
    pub most_in_flight: usize,
}

#[derive(Debug, Default)]
pub struct ObservedStore {
    inner: InMemory,
    faults: Faults,
    seen: Arc<Mutex<Seen>>,
}

impl ObservedStore {
    pub fn new(faults: Faults) -> Arc<Self> {
        Arc::new(Self {
            faults,
            ..Self::default()
        })
    }

    pub fn seen(&self) -> MutexGuard<'_, Seen> {
        lock(&self.seen)
    }
}

pub fn timed_out() -> object_store::Error {
    object_store::Error::Generic {
        store: "ObservedStore",
        source: "timed out".into(),
    }
}

fn lock(seen: &Mutex<Seen>) -> MutexGuard<'_, Seen> {
    seen.lock().expect("no holder of the lock should panic")
}

impl std::fmt::Display for ObservedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ObservedStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for ObservedStore {
    async fn put_opts(
        &self,
        path: &Path,
        content: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        {
            let mut seen = self.seen();
            seen.events.push(StoreEvent::PutAsked);
            seen.puts.push(format!("{:?}", options.mode));
        }
        self.inner.put_opts(path, content, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.seen().events.push(StoreEvent::OpenAsked);
        if self.faults.open {
            return Err(timed_out());
        }
        Ok(Box::new(ObservedUpload {
            inner: self.inner.put_multipart_opts(path, options).await?,
            faults: self.faults,
            seen: Arc::clone(&self.seen),
            parts: 0,
        }))
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if !options.head {
            let range = options.range.as_ref().map(|range| match range {
                GetRange::Bounded(range) => range.clone(),
                other => panic!("the crate should ask for bounded ranges only: {other:?}"),
            });
            self.seen().gets.push(range);
        }
        // Lets requests that are sent together all be sent before the first answer.
        tokio::task::yield_now().await;
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        panic!("the crate should never copy")
    }
}

#[derive(Debug)]
struct ObservedUpload {
    inner: Box<dyn MultipartUpload>,
    faults: Faults,
    seen: Arc<Mutex<Seen>>,
    parts: usize,
}

#[async_trait::async_trait]
impl MultipartUpload for ObservedUpload {
    fn put_part(&mut self, content: PutPayload) -> UploadPart {
        let part = self.parts;
        self.parts += 1;
        {
            let mut seen = lock(&self.seen);
            seen.events.push(StoreEvent::PartAsked);
            seen.chunks
                .extend(content.iter().map(|chunk| chunk.as_ptr().addr()));
            seen.part_sizes.push(content.content_length());
            seen.in_flight += 1;
            seen.most_in_flight = seen.most_in_flight.max(seen.in_flight);
        }
        let seen = Arc::clone(&self.seen);
        let faults = self.faults;
        let stored = self.inner.put_part(content);
        async move {
            if faults.stalled {
                futures::future::pending::<()>().await;
            }
            // An even part takes longer than the odd one after it, so answers come out of order.
            for _ in 0..(3 - 2 * (part % 2)) {
                tokio::task::yield_now().await;
            }
            {
                let mut seen = lock(&seen);
                seen.in_flight -= 1;
                if faults.part == Some(part) {
                    seen.events.push(StoreEvent::PartFailed);
                    return Err(timed_out());
                }
            }
            stored.await
        }
        .boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        lock(&self.seen).events.push(StoreEvent::CompleteAsked);
        let result = self.inner.complete().await?;
        if let Some(reply) = self.faults.completion_reply {
            return Err(reply());
        }
        lock(&self.seen).events.push(StoreEvent::CompleteConfirmed);
        Ok(result)
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        lock(&self.seen).events.push(StoreEvent::AbortAsked);
        self.inner.abort().await
    }
}
