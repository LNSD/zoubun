//! An object store that fails the way a remote one does.
//!
//! Each request gets a [`Fate`] from the store's driver, a seed or a script. A write leaves its
//! caller as soon as it is sent: it is *in flight* until it is applied, and it stays in flight when
//! its caller got an error or was dropped. [`FaultStore::land`] applies such a write, at any later
//! point.
//!
//! A multipart upload shows nothing until it is completed. The completion is a write like a put,
//! with the same fates, except that it replaces an object that is there. One that was sent can still
//! be applied after the upload was aborted, because a store may work on both at once.

use std::{
    collections::{
        BTreeMap,
        VecDeque,
    },
    sync::{
        Arc,
        Mutex,
        MutexGuard,
        PoisonError,
    },
};

use bytes::Bytes;
use futures::{
    FutureExt as _,
    StreamExt as _,
    TryStreamExt as _,
    stream::BoxStream,
};
use object_store::{
    CopyOptions,
    GetOptions,
    GetResult,
    GetResultPayload,
    ListResult,
    MultipartUpload,
    ObjectMeta,
    ObjectStore,
    ObjectStoreExt as _,
    PutMode,
    PutMultipartOptions,
    PutOptions,
    PutPayload,
    PutResult,
    UploadPart,
    memory::InMemory,
    path::Path,
};
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};

/// What happens to one request.
///
/// A read changes nothing, so [`LostReply`](Self::LostReply) and [`Late`](Self::Late) are plain
/// failures of one; the difference is that a lost reply of a get breaks off inside the content. On a
/// listing, every fate but [`Answer`](Self::Answer) breaks it off.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    /// It is applied and answered.
    Answer,
    /// It is not applied, and the caller gets an error.
    FailBefore,
    /// It is applied, and the caller gets an error.
    LostReply,
    /// The caller gets an error now. The write stays in flight.
    Late,
    /// A listing fails after this many objects.
    BreakAfter(usize),
}

/// Identifies a request. Requests are numbered from 0 in the order they were sent.
pub type RequestId = usize;

/// What a request asks of the store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// A put, conditional or not
    Put,
    /// The start of a multipart upload
    StartUpload,
    /// One part of an upload. Stored late, it is as good as lost: no upload is completed after a
    /// part has failed.
    PutPart,
    /// The end of an upload, which makes the object visible
    CompleteUpload,
    /// The removal of the parts of an upload
    AbortUpload,
    /// A delete
    Delete,
    /// A get, or a head
    Get,
    /// A listing
    List,
}

/// One request as it was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// What it asks
    pub operation: Operation,
    /// The physical key, or the prefix of a listing
    pub key: String,
    /// What happens to it
    pub fate: Fate,
}

/// What a write did when it was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Effect {
    /// The object was stored.
    Stored,
    /// There was an object, so nothing was stored.
    Refused,
    /// The object was removed.
    Removed,
    /// There was no object to remove.
    Missing,
}

/// A write that no caller waits for and that was not applied yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlight {
    /// The request that sent it
    pub request: RequestId,
    /// The physical key it is for
    pub key: String,
    /// The content to store, or `None` for a delete
    pub content: Option<Bytes>,
}

/// An object as the store holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredObject {
    /// The physical key
    pub key: String,
    /// The content
    pub content: Bytes,
    /// Differs between two objects that had the same key
    pub e_tag: String,
}

/// The store. Clones share their objects, their driver and their writes in flight.
///
/// Requests are answered from memory and never wait for anything. With a seed they give up their
/// turn between being sent, being applied and being answered, so that a caller that polls several of
/// them in an order of its choosing gets every interleaving.
#[derive(Debug, Clone)]
pub struct FaultStore {
    objects: Arc<InMemory>,
    state: Arc<Mutex<State>>,
}

impl FaultStore {
    /// A store whose faults all come from `seed`.
    pub fn seeded(seed: u64) -> Self {
        Self::new(Driver::Seed(Box::new(ChaCha8Rng::seed_from_u64(seed))))
    }

    /// A store that answers every request, except where [`script`](Self::script) says otherwise.
    pub fn scripted() -> Self {
        Self::new(Driver::Script(VecDeque::new()))
    }

    fn new(driver: Driver) -> Self {
        Self {
            objects: Arc::new(InMemory::new()),
            state: Arc::new(Mutex::new(State {
                driver,
                requests: Vec::new(),
                effects: Vec::new(),
                in_flight: BTreeMap::new(),
            })),
        }
    }

    /// The same objects, reached by a way on which nothing fails and nothing is recorded.
    pub fn without_faults(&self) -> Self {
        Self {
            objects: Arc::clone(&self.objects),
            ..Self::scripted()
        }
    }

    /// Sets the fate of the next request that has none yet.
    ///
    /// # Panics
    ///
    /// When a seed decides the fates.
    pub fn script(&self, fate: Fate) {
        self.push(fate, (0, 0));
    }

    /// Answers the next request that has no fate yet, and gives up its turn once between applying
    /// and answering it.
    ///
    /// # Panics
    ///
    /// When a seed decides the fates.
    pub fn script_pause(&self) {
        self.push(Fate::Answer, (0, 1));
    }

    fn push(&self, fate: Fate, pauses: Pauses) {
        let mut state = self.state();
        match &mut state.driver {
            Driver::Script(fates) => fates.push_back((fate, pauses)),
            Driver::Seed(_) => panic!("the seed should decide the fate, not the script"),
        }
    }

    /// Answers every request from now on. What is in flight stays in flight.
    pub fn calm(&self) {
        self.state().driver = Driver::Script(VecDeque::new());
    }

    /// The fate of every request so far, by [`RequestId`].
    pub fn requests(&self) -> Vec<Fate> {
        let state = self.state();
        state.requests.iter().map(|request| request.fate).collect()
    }

    /// The requests from number `first` on.
    pub fn requests_from(&self, first: RequestId) -> Vec<Request> {
        self.state().requests[first..].to_vec()
    }

    /// Every write that was applied, in that order.
    pub fn effects(&self) -> Vec<(RequestId, Effect)> {
        self.state().effects.clone()
    }

    /// The writes in flight that no caller waits for.
    pub fn in_flight(&self) -> Vec<InFlight> {
        let state = self.state();
        let abandoned = state.in_flight.iter().filter(|(_, write)| write.abandoned);
        abandoned
            .map(|(request, write)| InFlight {
                request: *request,
                key: write.key.to_string(),
                content: write.put.as_ref().map(|(content, _)| content.clone()),
            })
            .collect()
    }

    /// Applies a write that is in flight.
    ///
    /// # Panics
    ///
    /// When `request` is not in flight.
    pub fn land(&self, request: RequestId) -> Effect {
        // The caller of the request has its error already, so nobody is left to take the reply.
        let _ = self.apply(request);
        let state = self.state();
        let (_, effect) = state.effects.last().expect("a landed write has an effect");
        *effect
    }

    /// Stores an object that did not come through the filesystem.
    ///
    /// # Panics
    ///
    /// When `key` is not a path or holds an object.
    pub fn place(&self, key: &str, content: Bytes) {
        let key = Path::parse(key).expect("the key should be a path");
        self.objects
            .put_opts(&key, content.into(), PutMode::Create.into())
            .now_or_never()
            .expect("memory should answer at once")
            .expect("the key should be free");
    }

    /// Removes an object that [`place`](Self::place) stored.
    ///
    /// # Panics
    ///
    /// When `key` is not a path.
    pub fn remove(&self, key: &str) {
        let key = Path::parse(key).expect("the key should be a path");
        self.objects
            .delete(&key)
            .now_or_never()
            .expect("memory should answer at once")
            .expect("memory should not fail");
    }

    /// Every object, in the order of the keys, past the driver.
    pub fn objects(&self) -> Vec<StoredObject> {
        let listing = self.objects.list(None).try_collect::<Vec<_>>();
        let listing = listing
            .now_or_never()
            .expect("memory should answer at once")
            .expect("memory should not fail");
        let read = |meta: ObjectMeta| StoredObject {
            content: self
                .objects
                .get(&meta.location)
                .then(|object| object.expect("a listed object should exist").bytes())
                .now_or_never()
                .expect("memory should answer at once")
                .expect("memory should not fail"),
            e_tag: meta.e_tag.expect("memory should give ETags"),
            key: meta.location.to_string(),
        };
        listing.into_iter().map(read).collect()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // The state is plain data that no code leaves half changed, so a panic elsewhere is the
        // failure to report and not this one.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registers a request, and decides its fate and how often it gives up its turn.
    fn send(&self, operation: Operation, key: &Path) -> Sent {
        let mut state = self.state();
        let (fate, pauses) = state.driver.decide(operation);
        state.requests.push(Request {
            operation,
            key: key.to_string(),
            fate,
        });
        Sent {
            request: state.requests.len() - 1,
            fate,
            pauses,
        }
    }

    async fn write(
        &self,
        operation: Operation,
        key: Path,
        put: Option<(Bytes, PutOptions)>,
    ) -> object_store::Result<PutResult> {
        let sent = self.send(operation, &key);
        if sent.fate == Fate::FailBefore {
            pause(sent.pauses.0).await;
            return Err(timed_out());
        }
        let late = sent.fate == Fate::Late;
        let write = Write {
            key,
            put,
            abandoned: late,
        };
        self.state().in_flight.insert(sent.request, write);
        if late {
            pause(sent.pauses.0).await;
            return Err(timed_out());
        }
        // Dropped before the write is applied, the caller leaves it behind in flight.
        let _guard = AbandonOnDrop {
            store: self,
            request: sent.request,
        };
        pause(sent.pauses.0).await;
        let reply = self.apply(sent.request);
        pause(sent.pauses.1).await;
        if sent.fate == Fate::Answer {
            reply
        } else {
            Err(timed_out())
        }
    }

    /// Sends a request of an upload that changes nothing anyone can see, and says whether it is
    /// applied and how it is answered.
    async fn prepare(&self, operation: Operation, key: &Path) -> (bool, object_store::Result<()>) {
        let sent = self.send(operation, key);
        pause(sent.pauses.0 + sent.pauses.1).await;
        match sent.fate {
            Fate::Answer => (true, Ok(())),
            Fate::LostReply => (true, Err(timed_out())),
            _ => (false, Err(timed_out())),
        }
    }

    /// Applies a write in flight and records what it did.
    fn apply(&self, request: RequestId) -> object_store::Result<PutResult> {
        let write = self.state().in_flight.remove(&request);
        let write = write.expect("the write should be in flight");
        let (reply, effect) = match write.put {
            Some((content, options)) => {
                let put = self.objects.put_opts(&write.key, content.into(), options);
                let reply = put.now_or_never().expect("memory should answer at once");
                let stored = reply.is_ok();
                (
                    reply,
                    if stored {
                        Effect::Stored
                    } else {
                        Effect::Refused
                    },
                )
            }
            None => self.erase(&write.key),
        };
        self.state().effects.push((request, effect));
        reply
    }

    /// `InMemory` answers `Ok` to the delete of a missing object, and other stores `NotFound`. This
    /// one gives the second answer, because it is the one a caller can get wrong.
    fn erase(&self, key: &Path) -> (object_store::Result<PutResult>, Effect) {
        let found = self.objects.head(key).now_or_never();
        match found.expect("memory should answer at once") {
            Ok(_) => {
                self.remove(key.as_ref());
                let reply = PutResult {
                    e_tag: None,
                    version: None,
                    extensions: Default::default(),
                };
                (Ok(reply), Effect::Removed)
            }
            Err(err) => (Err(err), Effect::Missing),
        }
    }

    /// Lists one object at a time from the store as it is then, so a listing is not a snapshot.
    fn list_from(
        &self,
        prefix: Option<&Path>,
        offset: Option<&Path>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let nowhere = Path::default();
        let sent = self.send(Operation::List, prefix.unwrap_or(&nowhere));
        let remaining = match sent.fate {
            Fate::Answer => None,
            Fate::FailBefore => Some(0),
            Fate::LostReply | Fate::Late => Some(usize::MAX),
            Fate::BreakAfter(objects) => Some(objects),
        };
        let page = Page {
            store: self.clone(),
            prefix: prefix.cloned(),
            last: offset.cloned(),
            remaining,
            pauses: sent.pauses.0,
        };
        futures::stream::unfold(Some(page), |page| async {
            let mut page = page?;
            pause(page.pauses).await;
            let next = page.next();
            match next {
                Some(Ok(object)) => Some((Ok(object), Some(page))),
                Some(Err(err)) => Some((Err(err), None)),
                None => None,
            }
        })
        .boxed()
    }
}

impl std::fmt::Display for FaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("FaultStore")
    }
}

#[async_trait::async_trait]
impl ObjectStore for FaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        let put = Some((payload.into(), options));
        self.write(Operation::Put, location.clone(), put).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let (_, reply) = self.prepare(Operation::StartUpload, location).await;
        reply?;
        Ok(Box::new(Upload {
            store: self.clone(),
            key: location.clone(),
            parts: Arc::default(),
        }))
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let sent = self.send(Operation::Get, location);
        let head = options.head;
        pause(sent.pauses.0).await;
        let reply = self.objects.get_opts(location, options).await;
        pause(sent.pauses.1).await;
        match sent.fate {
            Fate::Answer => reply.map(without_clock),
            Fate::LostReply if !head => broken_off(without_clock(reply?)).await,
            _ => Err(timed_out()),
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let store = self.clone();
        locations
            .and_then(move |location| {
                let store = store.clone();
                async move {
                    store
                        .write(Operation::Delete, location.clone(), None)
                        .await?;
                    Ok(location)
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_from(prefix, None)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.list_from(prefix, Some(offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let nowhere = Path::default();
        let sent = self.send(Operation::List, prefix.unwrap_or(&nowhere));
        pause(sent.pauses.0).await;
        let reply = self.objects.list_with_delimiter(prefix).await;
        pause(sent.pauses.1).await;
        if sent.fate == Fate::Answer {
            reply
        } else {
            Err(timed_out())
        }
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(not_implemented("copy"))
    }
}

#[derive(Debug)]
struct State {
    driver: Driver,
    requests: Vec<Request>,
    effects: Vec<(RequestId, Effect)>,
    in_flight: BTreeMap<RequestId, Write>,
}

#[derive(Debug)]
struct Write {
    key: Path,
    /// `None` for a delete.
    put: Option<(Bytes, PutOptions)>,
    /// No caller waits for it.
    abandoned: bool,
}

#[derive(Debug)]
enum Driver {
    Seed(Box<ChaCha8Rng>),
    Script(VecDeque<(Fate, Pauses)>),
}

/// An upload that was started.
#[derive(Debug)]
struct Upload {
    store: FaultStore,
    key: Path,
    /// The content of each part in its order, or `None` while it is not stored.
    parts: Arc<Mutex<Vec<Option<Bytes>>>>,
}

impl Upload {
    fn parts(&self) -> MutexGuard<'_, Vec<Option<Bytes>>> {
        // As in `FaultStore::state`.
        self.parts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, content: PutPayload) -> UploadPart {
        let number = {
            let mut parts = self.parts();
            parts.push(None);
            parts.len() - 1
        };
        let upload = Self {
            store: self.store.clone(),
            key: self.key.clone(),
            parts: Arc::clone(&self.parts),
        };
        async move {
            let sent = upload.store.prepare(Operation::PutPart, &upload.key);
            let (stored, reply) = sent.await;
            if stored && let Some(part) = upload.parts().get_mut(number) {
                *part = Some(content.into());
            }
            reply
        }
        .boxed()
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let parts = self.parts().iter().cloned().collect::<Option<Vec<_>>>();
        let Some(parts) = parts.filter(|parts| !parts.is_empty()) else {
            return Err(object_store::Error::Generic {
                store: "FaultStore",
                source: "the upload has no parts, or not all of them".into(),
            });
        };
        let put = (parts.concat().into(), PutMode::Overwrite.into());
        let key = self.key.clone();
        self.store
            .write(Operation::CompleteUpload, key, Some(put))
            .await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        let sent = self.store.prepare(Operation::AbortUpload, &self.key);
        let (removed, reply) = sent.await;
        if removed {
            self.parts().clear();
        }
        reply
    }
}

/// Turns a request gives up before it is applied, and before it is answered.
type Pauses = (u32, u32);

impl Driver {
    fn decide(&mut self, operation: Operation) -> (Fate, Pauses) {
        match self {
            Self::Script(fates) => fates.pop_front().unwrap_or((Fate::Answer, (0, 0))),
            Self::Seed(rng) => {
                let roll = rng.random_range(0..100);
                let fate = match operation {
                    Operation::Get => match roll {
                        0..5 => Fate::FailBefore,
                        5..10 => Fate::LostReply,
                        _ => Fate::Answer,
                    },
                    Operation::List => match roll {
                        0..20 => Fate::BreakAfter(rng.random_range(0..3)),
                        _ => Fate::Answer,
                    },
                    Operation::Put
                    | Operation::StartUpload
                    | Operation::PutPart
                    | Operation::CompleteUpload
                    | Operation::AbortUpload
                    | Operation::Delete => match roll {
                        0..8 => Fate::FailBefore,
                        8..18 => Fate::LostReply,
                        18..32 => Fate::Late,
                        _ => Fate::Answer,
                    },
                };
                (fate, (rng.random_range(0..3), rng.random_range(0..3)))
            }
        }
    }
}

struct Sent {
    request: RequestId,
    fate: Fate,
    pauses: Pauses,
}

struct AbandonOnDrop<'a> {
    store: &'a FaultStore,
    request: RequestId,
}

impl Drop for AbandonOnDrop<'_> {
    fn drop(&mut self) {
        if let Some(write) = self.store.state().in_flight.get_mut(&self.request) {
            write.abandoned = true;
        }
    }
}

/// A listing between two of its objects.
struct Page {
    store: FaultStore,
    prefix: Option<Path>,
    last: Option<Path>,
    /// Objects until the listing fails, if it does.
    remaining: Option<usize>,
    pauses: u32,
}

impl Page {
    fn next(&mut self) -> Option<object_store::Result<ObjectMeta>> {
        if self.remaining == Some(0) {
            return Some(Err(timed_out()));
        }
        let objects = &self.store.objects;
        let mut rest = match &self.last {
            Some(last) => objects.list_with_offset(self.prefix.as_ref(), last),
            None => objects.list(self.prefix.as_ref()),
        };
        let next = rest.next().now_or_never();
        match next.expect("memory should answer at once") {
            Some(Ok(object)) => {
                self.last = Some(object.location.clone());
                self.remaining = self.remaining.map(|objects| objects - 1);
                Some(Ok(ObjectMeta {
                    last_modified: Default::default(),
                    ..object
                }))
            }
            Some(Err(err)) => Some(Err(err)),
            None => self.remaining.map(|_| Err(timed_out())),
        }
    }
}

/// Gives up the turn `turns` times.
async fn pause(turns: u32) {
    for _ in 0..turns {
        let mut paused = false;
        std::future::poll_fn(|context| {
            if paused {
                return std::task::Poll::Ready(());
            }
            paused = true;
            context.waker().wake_by_ref();
            std::task::Poll::Pending
        })
        .await;
    }
}

/// `InMemory` stamps objects with the wall clock, which no seed decides.
fn without_clock(reply: GetResult) -> GetResult {
    GetResult {
        meta: ObjectMeta {
            last_modified: Default::default(),
            ..reply.meta
        },
        ..reply
    }
}

/// The reply, whose content ends in an error after its first half.
async fn broken_off(reply: GetResult) -> object_store::Result<GetResult> {
    let mut broken = GetResult {
        payload: GetResultPayload::Stream(futures::stream::empty().boxed()),
        meta: reply.meta.clone(),
        range: reply.range.clone(),
        attributes: reply.attributes.clone(),
        extensions: Default::default(),
    };
    let content = reply.bytes().await?;
    let half = content.slice(..content.len() / 2);
    let content = futures::stream::iter([Ok(half), Err(timed_out())]);
    broken.payload = GetResultPayload::Stream(content.boxed());
    Ok(broken)
}

fn timed_out() -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultStore",
        source: "timed out".into(),
    }
}

fn not_implemented(operation: &str) -> object_store::Error {
    object_store::Error::NotImplemented {
        operation: operation.into(),
        implementer: "FaultStore".into(),
    }
}
