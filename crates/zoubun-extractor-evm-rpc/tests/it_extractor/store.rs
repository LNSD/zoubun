//! A store in memory that can stop taking the files of one table.

use std::{
    collections::BTreeMap,
    sync::{
        Mutex,
        PoisonError,
    },
    time::Duration,
};

use futures::stream::BoxStream;
use object_store::{
    CopyOptions,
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
    memory::InMemory,
    path::Path,
};

/// Keeps everything in memory. A file of a stalled table waits until the table goes on.
#[derive(Debug, Default)]
pub struct StallingStore {
    inner: InMemory,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The first entry of each group, which names its table.
    groups: BTreeMap<String, String>,
    stalled: Vec<String>,
}

impl StallingStore {
    /// Stops taking the files of the tables with these names, and takes those of all others.
    pub fn stall(&self, names: &[&str]) {
        self.change(|state| {
            state.stalled = names.iter().map(|name| format!("\"{name}\"")).collect();
        });
    }

    fn change<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        // A panic elsewhere is the failure to report, not this one.
        change(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    fn is_stalled(&self, group: &str) -> bool {
        self.change(|state| {
            let entry = state.groups.get(group);
            entry.is_some_and(|entry| state.stalled.iter().any(|name| entry.contains(name)))
        })
    }
}

impl std::fmt::Display for StallingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StallingStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for StallingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let mut parts = location.as_ref().splitn(3, '/');
        let group = parts.next().unwrap_or_default().to_owned();
        if parts.next() == Some("data") {
            while self.is_stalled(&group) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        } else {
            let entry: Vec<u8> = payload.iter().flatten().copied().collect();
            let entry = String::from_utf8_lossy(&entry).into_owned();
            self.change(|state| {
                state.groups.entry(group).or_insert(entry);
            });
        }
        self.inner.put_opts(location, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}
