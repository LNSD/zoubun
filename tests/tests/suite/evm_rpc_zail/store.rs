//! The store of one extractor: files on disk, and commits that can be stopped at a chosen number.

use std::{
    collections::BTreeSet,
    path::Path,
    sync::{
        Mutex,
        MutexGuard,
        PoisonError,
    },
};

use futures::stream::BoxStream;
use object_store::{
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
    local::LocalFileSystem,
    path::Path as Key,
};
use zoubun_file_store::{
    GroupId,
    meta::Seq,
};
use zoubun_file_store_testing::{
    calls::Object,
    snapshot::{
        Named,
        read_key,
    },
};
use zoubun_table_manager::REGISTRY;
use zoubun_table_zail::entry::FIRST;

/// Where a commit stops for good. Its extractor can then only be killed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopAt {
    /// The entry was not written.
    BeforeWrite,
    /// The entry is on disk, and the extractor does not know it.
    BeforeReply,
}

/// The commits to stop: those of the tables in `groups`, or of all if that is `None`, from number
/// `from` on.
#[derive(Debug, Clone)]
pub struct Stops {
    pub groups: Option<BTreeSet<GroupId>>,
    pub from: Seq,
    pub at: StopAt,
}

/// One for each extractor, all on the same directory.
#[derive(Debug)]
pub struct Store {
    files: LocalFileSystem,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    stops: Option<Stops>,
    /// The tables with a commit that is stopped, and its number.
    stopped: BTreeSet<(GroupId, Seq)>,
    /// How many commits another extractor was faster with. The creation of a table is none.
    lost: usize,
}

impl Store {
    pub fn new(root: &Path) -> Self {
        Self {
            files: files(root),
            state: Mutex::default(),
        }
    }

    pub fn stop(&self, stops: Stops) {
        self.state().stops = Some(stops);
    }

    pub fn stopped(&self) -> BTreeSet<(GroupId, Seq)> {
        self.state().stopped.clone()
    }

    pub fn lost(&self) -> usize {
        self.state().lost
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // A panic elsewhere is the failure to report, not this one.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn stop_for(&self, group: GroupId, seq: Seq) -> Option<StopAt> {
        let state = self.state();
        let stops = state.stops.as_ref()?;
        let is_meant = stops
            .groups
            .as_ref()
            .is_none_or(|groups| groups.contains(&group));
        (is_meant && seq >= stops.from).then_some(stops.at)
    }

    async fn stay(&self, group: GroupId, seq: Seq) -> ! {
        self.state().stopped.insert((group, seq));
        std::future::pending().await
    }
}

/// The directory as a store on which nothing is stopped.
pub fn files(root: &Path) -> LocalFileSystem {
    LocalFileSystem::new_with_prefix(root).expect("the directory should exist")
}

impl std::fmt::Display for Store {
    /// Formats the name of the type.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        location: &Key,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let commit = match read_key(location.as_ref()) {
            Named::Object(Object::Entry(group, seq)) if group != REGISTRY => Some((group, seq)),
            _ => None,
        };
        let Some((group, seq)) = commit else {
            return self.files.put_opts(location, payload, options).await;
        };
        let stop = self.stop_for(group, seq);
        if stop == Some(StopAt::BeforeWrite) {
            self.stay(group, seq).await;
        }
        let written = self.files.put_opts(location, payload, options).await;
        if seq > FIRST && matches!(written, Err(Error::AlreadyExists { .. })) {
            self.state().lost += 1;
        }
        if stop == Some(StopAt::BeforeReply) && written.is_ok() {
            self.stay(group, seq).await;
        }
        written
    }

    async fn put_multipart_opts(
        &self,
        location: &Key,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.files.put_multipart_opts(location, options).await
    }

    async fn get_opts(&self, location: &Key, options: GetOptions) -> Result<GetResult> {
        self.files.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Key>>,
    ) -> BoxStream<'static, Result<Key>> {
        self.files.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Key>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.files.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Key>) -> Result<ListResult> {
        self.files.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Key, to: &Key, options: CopyOptions) -> Result<()> {
        self.files.copy_opts(from, to, options).await
    }
}
