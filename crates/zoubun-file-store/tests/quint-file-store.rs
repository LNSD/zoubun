//! Replays traces of `specs/file_store.qnt` on the real `Vfs`.
//!
//! An action of the specification is one call on the `Vfs`, or one thing that happens to its
//! backend. Its name says what the backend is told to do with the request, and what the call must
//! return. The driver compares the two, and then everything the specification says about the state
//! with what the backend holds and the callers were told.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    sync::Arc,
};

use anyhow::{
    Context as _,
    ensure,
};
use bytes::Bytes;
use quint_connect::{
    Config,
    Driver,
    Result,
    State,
    Step,
    quint_run,
    quint_test,
    switch,
};
use serde::Deserialize;
use zoubun_file_store::{
    FileId,
    GroupId,
    Vfs,
    data::File,
    meta::Seq,
};
use zoubun_file_store_testing::{
    calls::{
        Object,
        Op,
        Outcome,
        perform,
    },
    faults::{
        Effect,
        Fate,
        FaultStore,
    },
    history::History,
    invariants,
    snapshot::{
        self,
        Named,
        Snapshot,
    },
};

/// The length of every content: see `encode`.
const CONTENT_LEN: u64 = 6;
const CLIENTS: [i64; 3] = [1, 2, 3];
/// The groups, numbers and files of the instance are 1 and 2.
const NUMBERS: [i64; 2] = [1, 2];

macro_rules! replay_sampled_traces {
    ($($name:ident: $seed:literal,)+) => {$(
        #[quint_run(
            spec = "specs/file_store_test.qnt",
            main = "file_store_test",
            step = "weightedStep",
            seed = $seed,
            max_samples = 125,
            max_steps = 40
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

// Four seeds and not one with four times the traces, so that they run at the same time.
replay_sampled_traces! {
    vfs_with_traces_of_seed_28_matches_the_specification: "28",
    vfs_with_traces_of_seed_29_matches_the_specification: "29",
    vfs_with_traces_of_seed_30_matches_the_specification: "30",
    vfs_with_traces_of_seed_31_matches_the_specification: "31",
}

macro_rules! replay_fixed_runs {
    ($($name:ident: $run:literal,)+) => {$(
        #[quint_test(
            spec = "specs/file_store_test.qnt",
            main = "file_store_test",
            test = $run,
            seed = "28",
            max_samples = 1
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

replay_fixed_runs! {
    vfs_with_publish_race_matches_the_specification: "publishRaceTest",
    vfs_with_own_publish_taken_matches_the_specification: "ownPublishTakenTest",
    vfs_with_publish_landing_after_absent_matches_the_specification: "publishLandsAfterAbsentTest",
    vfs_with_late_publish_meeting_winner_matches_the_specification: "lateMeetsWinnerTest",
    vfs_with_publish_after_retire_matches_the_specification: "publishAfterRetireTest",
    vfs_with_late_create_after_delete_matches_the_specification: "lateCreateAfterDeleteTest",
    vfs_with_stale_handle_matches_the_specification: "staleHandleTest",
    vfs_with_late_delete_matches_the_specification: "lateDeleteTest",
}

/// The real filesystem on a scripted backend, and what its callers were told.
struct Replay {
    backend: FaultStore,
    clients: BTreeMap<i64, Client>,
    latest: Option<i64>,
    history: History,
    /// The ETags each key has had, in order. The specification numbers them from 1.
    e_tags: BTreeMap<Key, Vec<String>>,
    lives: BTreeMap<Key, Life>,
    /// How many objects each key has held, counted as they appear and without their ETags.
    held: BTreeMap<Key, i64>,
}

struct Client {
    vfs: Vfs,
    opened: Option<Opened>,
    /// The call it made last.
    last: Option<usize>,
}

struct Opened {
    file: File,
    key: Key,
    version: i64,
    /// Which of the objects that its key has held it is.
    nth: i64,
    /// The call that opened it.
    call: usize,
}

impl Driver for Replay {
    type State = Specified;

    fn config() -> Config {
        Config {
            nondet: &["file_store_test::file_store::taken"],
            ..Config::default()
        }
    }

    fn step(&mut self, step: &Step) -> Result {
        self.history.tick();
        self.take(step)?;
        self.follow_the_backend();
        let namespace = Snapshot::of(&self.backend).namespace;
        invariants::check(&namespace, &self.history)?;
        Ok(())
    }
}

impl Replay {
    /// Every action of the specification, with what the backend does and what the call returns.
    fn take(&mut self, step: &Step) -> Result {
        switch!(step {
            init => { *self = Self::new(); },

            createOk(client, group, name) =>
                self.call(client, create(client, group, name), Fate::Answer, Returns::Done)?,
            createExists(client, group, name) =>
                self.call(client, create(client, group, name), Fate::Answer, Returns::Exists)?,
            createLostReply(client, group, name) =>
                self.call(client, create(client, group, name), Fate::LostReply, Returns::Indeterminate)?,
            createFailed(client, group, name) =>
                self.call(client, create(client, group, name), Fate::FailBefore, Returns::Indeterminate)?,
            createLate(client, group, name) =>
                self.call(client, create(client, group, name), Fate::Late, Returns::Indeterminate)?,

            publishOk(client, group, name) =>
                self.call(client, publish(client, group, name), Fate::Answer, Returns::Done)?,
            publishTaken(client, group, name) =>
                self.call(client, publish(client, group, name), Fate::Answer, Returns::Exists)?,
            publishLostReply(client, group, name) =>
                self.call(client, publish(client, group, name), Fate::LostReply, Returns::Indeterminate)?,
            publishFailed(client, group, name) =>
                self.call(client, publish(client, group, name), Fate::FailBefore, Returns::Indeterminate)?,
            publishLate(client, group, name) =>
                self.call(client, publish(client, group, name), Fate::Late, Returns::Indeterminate)?,

            deleteOk(client, group, name) =>
                self.call(client, Op::Remove(file(group, name)), Fate::Answer, Returns::Done)?,
            deleteLostReply(client, group, name) =>
                self.call(client, Op::Remove(file(group, name)), Fate::LostReply, Returns::Indeterminate)?,
            deleteFailed(client, group, name) =>
                self.call(client, Op::Remove(file(group, name)), Fate::FailBefore, Returns::Indeterminate)?,
            deleteLate(client, group, name) =>
                self.call(client, Op::Remove(file(group, name)), Fate::Late, Returns::Indeterminate)?,

            retireOk(client, group, name) =>
                self.call(client, Op::Remove(entry(group, name)), Fate::Answer, Returns::Done)?,
            retireLostReply(client, group, name) =>
                self.call(client, Op::Remove(entry(group, name)), Fate::LostReply, Returns::Indeterminate)?,
            retireFailed(client, group, name) =>
                self.call(client, Op::Remove(entry(group, name)), Fate::FailBefore, Returns::Indeterminate)?,
            retireLate(client, group, name) =>
                self.call(client, Op::Remove(entry(group, name)), Fate::Late, Returns::Indeterminate)?,

            entryOk(client, group, name) =>
                self.call(client, Op::Entry(group_id(group), seq(name)), Fate::Answer, Returns::Content)?,
            entryNotFound(client, group, name) =>
                self.call(client, Op::Entry(group_id(group), seq(name)), Fate::Answer, Returns::NotFound)?,
            openOk(client, group, name) =>
                self.call(client, Op::Open(group_id(group), file_id(name)), Fate::Answer, Returns::Size)?,
            openNotFound(client, group, name) =>
                self.call(client, Op::Open(group_id(group), file_id(name)), Fate::Answer, Returns::NotFound)?,
            readOk(client) =>
                self.call(client, self.read(client)?, Fate::Answer, Returns::Content)?,
            readNotFound(client) =>
                self.call(client, self.read(client)?, Fate::Answer, Returns::NotFound)?,
            seqsOk(client, group) =>
                self.call(client, Op::Seqs(group_id(group)), Fate::Answer, Returns::Listing)?,
            landLate(group, segment: Segment, name, writer) =>
                self.land(written(group, segment, name), writer, Effect::Stored)?,
            landLateRefused(group, segment: Segment, name, writer) =>
                self.land(written(group, segment, name), writer, Effect::Refused)?,
            landLateRemoval(group, segment: Segment, name) =>
                self.land_any(written(group, segment, name), None)?,

            restart => self.restart(),
        })
    }

    fn new() -> Self {
        let backend = FaultStore::scripted();
        Self {
            clients: clients(&backend),
            backend,
            latest: None,
            history: History::default(),
            e_tags: BTreeMap::new(),
            lives: BTreeMap::new(),
            held: BTreeMap::new(),
        }
    }

    /// Makes one call, whose one request has the given fate, and requires the given outcome.
    fn call(&mut self, client: i64, op: Op, fate: Fate, returns: Returns) -> Result {
        let caller = self.clients.get_mut(&client).context("unknown client")?;
        let requests = self.backend.requests().len();
        self.backend.script(fate);
        let opened = caller.opened.as_ref().map(|opened| opened.file.clone());
        let call = self.history.begin(usize::try_from(client)?, op.clone());
        let performed = perform(caller.vfs.clone(), op.clone(), opened);
        let (outcome, file) = futures::executor::block_on(performed);

        let fates = self.backend.requests().split_off(requests);
        ensure!(fates == [fate], "{op:?} made the requests {fates:?}");
        ensure!(
            returns == Returns::of(&outcome),
            "{op:?} should return {returns:?}, and returned {outcome:?}"
        );
        self.history.requested(call, &fates);
        self.history.end(call, outcome.clone());
        caller.last = Some(call);
        self.latest = Some(client);
        self.follow_the_backend();
        if let (Op::Write(object, _), Outcome::Done) = (&op, &outcome) {
            let life = self.lives.get_mut(&key_of(*object));
            life.context("a confirmed object should exist")?.confirmed += 1;
        }
        if let (Op::Open(group, id), Some(file)) = (op, file) {
            let key = key_of(Object::File(group, id));
            let version = self.versions()[&key];
            let nth = self.held[&key];
            let caller = self.clients.get_mut(&client).context("unknown client")?;
            caller.opened = Some(Opened {
                file,
                key,
                version,
                nth,
                call,
            });
        }
        Ok(())
    }

    fn read(&self, client: i64) -> Result<Op> {
        let opened = self.clients[&client].opened.as_ref();
        let opened = opened.context("the client should have a file open")?;
        Ok(Op::Read(
            group_id(opened.key.group),
            file_id(opened.key.name.digit()),
            opened.call,
        ))
    }

    /// Applies a create or a publish that is in flight, and requires the given effect.
    fn land(&mut self, object: Object, writer: i64, expected: Effect) -> Result {
        let effect = self.land_any(object, Some(content(writer, object)))?;
        ensure!(
            effect == expected,
            "{object:?} should be {expected:?}: {effect:?}"
        );
        Ok(())
    }

    /// Applies a write that is in flight. A removal has no content, and the specification does not
    /// say whether it found an object.
    fn land_any(&mut self, object: Object, content: Option<Bytes>) -> Result<Effect> {
        let mut in_flight = self.backend.in_flight().into_iter();
        let write = in_flight
            .find(|write| {
                snapshot::read_key(&write.key) == Named::Object(object) && write.content == content
            })
            .context("the write should be in flight")?;
        self.latest = None;
        Ok(self.backend.land(write.request))
    }

    fn restart(&mut self) {
        self.clients = clients(&self.backend);
        self.latest = None;
    }

    /// Notes which objects appeared and which are gone.
    fn follow_the_backend(&mut self) {
        let stored = self.backend.objects();
        let stored = stored
            .into_iter()
            .map(|object| (read_key(&object.key), object));
        let stored = stored.collect::<BTreeMap<_, _>>();
        self.lives.retain(|key, _| stored.contains_key(key));
        for (key, object) in stored {
            let e_tags = self.e_tags.entry(key.clone()).or_default();
            if e_tags.last() != Some(&object.e_tag) {
                e_tags.push(object.e_tag);
            }
            let held = self.held.entry(key.clone()).or_default();
            self.lives.entry(key).or_insert_with(|| {
                *held += 1;
                Life {
                    original: decode(&object.content),
                    confirmed: 0,
                }
            });
        }
        self.history.observe(&Snapshot::of(&self.backend));
    }

    fn versions(&self) -> BTreeMap<Key, i64> {
        let count = |e_tags: &Vec<String>| i64::try_from(e_tags.len()).expect("they are few");
        let keys = self.e_tags.iter();
        keys.map(|(key, e_tags)| (key.clone(), count(e_tags)))
            .collect()
    }
}

/// Every client, started anew.
fn clients(backend: &FaultStore) -> BTreeMap<i64, Client> {
    let client = |id| {
        let client = Client {
            vfs: Vfs::new(Arc::new(backend.clone())),
            opened: None,
            last: None,
        };
        (id, client)
    };
    CLIENTS.into_iter().map(client).collect()
}

/// Which outcome a call has, without its value. The state holds the value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Returns {
    Done,
    Exists,
    Indeterminate,
    NotFound,
    Size,
    Content,
    Listing,
    /// An outcome that no action of the specification has.
    Other,
}

impl Returns {
    fn of(outcome: &Outcome) -> Self {
        match outcome {
            Outcome::Done => Self::Done,
            Outcome::Exists => Self::Exists,
            Outcome::Indeterminate => Self::Indeterminate,
            Outcome::NotFound => Self::NotFound,
            Outcome::Size(_) => Self::Size,
            Outcome::Content(_) => Self::Content,
            Outcome::Seqs(_) => Self::Listing,
            _ => Self::Other,
        }
    }
}

/// The variables of the specification. `taken` is not among them: it is the step itself.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Specified {
    #[serde(rename = "file_store_test::file_store::objects")]
    objects: BTreeMap<Key, Stored>,
    #[serde(rename = "file_store_test::file_store::versions")]
    versions: BTreeMap<Key, i64>,
    #[serde(rename = "file_store_test::file_store::inFlight")]
    in_flight: BTreeMap<InFlight, i64>,
    #[serde(rename = "file_store_test::file_store::last")]
    last: BTreeMap<i64, Observation>,
    #[serde(rename = "file_store_test::file_store::handles")]
    handles: BTreeMap<i64, Handle>,
    #[serde(rename = "file_store_test::file_store::lives")]
    lives: BTreeMap<Key, Life>,
    #[serde(rename = "file_store_test::file_store::latest")]
    latest: Latest,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Key {
    group: i64,
    segment: Segment,
    name: Name,
    extension: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Segment {
    Meta,
    Data,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Name {
    Numbered(i64),
    Identified(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Stored {
    content: i64,
    version: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum InFlight {
    LateCreate { key: Key, content: i64 },
    LateDelete(Key),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Life {
    original: i64,
    confirmed: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Handle {
    Closed,
    Opened { key: Key, version: i64, nth: i64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Latest {
    Nobody,
    Client(i64),
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Observation {
    Nothing,
    Observed { call: Call, outcome: Told },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Call {
    Create(Key),
    Open(Key),
    Read(Key),
    Delete(Key),
    Publish(Key),
    Entry(Key),
    Retire(Key),
    Seqs(i64),
}

/// An outcome in the words of the specification.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Told {
    Done,
    Exists,
    Indeterminate,
    NotFound,
    Whole(i64),
    Keys(BTreeSet<Key>),
}

impl State<Replay> for Specified {
    fn from_driver(driver: &Replay) -> Result<Self> {
        let versions = driver.versions();
        let stored = driver.backend.objects().into_iter().map(|object| {
            let key = read_key(&object.key);
            let stored = Stored {
                content: decode(&object.content),
                version: versions[&key],
            };
            (key, stored)
        });
        let mut in_flight = BTreeMap::new();
        for write in driver.backend.in_flight() {
            let key = read_key(&write.key);
            let write = match write.content {
                Some(content) => InFlight::LateCreate {
                    key,
                    content: decode(&content),
                },
                None => InFlight::LateDelete(key),
            };
            *in_flight.entry(write).or_default() += 1;
        }
        let clients = || driver.clients.iter();
        let last = clients().map(|(id, client)| {
            let observation = client.last.map_or(Observation::Nothing, |call| {
                observation(&driver.history.calls()[call])
            });
            (*id, observation)
        });
        let handles = clients().map(|(id, client)| {
            let handle = client
                .opened
                .as_ref()
                .map_or(Handle::Closed, |opened| Handle::Opened {
                    key: opened.key.clone(),
                    version: opened.version,
                    nth: opened.nth,
                });
            (*id, handle)
        });
        Ok(Self {
            objects: stored.collect(),
            in_flight,
            last: last.collect(),
            handles: handles.collect(),
            lives: driver.lives.clone(),
            latest: driver.latest.map_or(Latest::Nobody, Latest::Client),
            versions,
        })
    }
}

/// What a caller asked and was told, in the words of the specification.
fn observation(call: &zoubun_file_store_testing::history::Call) -> Observation {
    let of_file = |group: &GroupId, file: &FileId| key_of(Object::File(*group, *file));
    let asked = match &call.op {
        Op::Write(object @ Object::File(..), _) => Call::Create(key_of(*object)),
        Op::Write(object @ Object::Entry(..), _) => Call::Publish(key_of(*object)),
        Op::Remove(object @ Object::File(..)) => Call::Delete(key_of(*object)),
        Op::Remove(object @ Object::Entry(..)) => Call::Retire(key_of(*object)),
        Op::Entry(group, seq) => Call::Entry(key_of(Object::Entry(*group, *seq))),
        Op::Open(group, file) => Call::Open(of_file(group, file)),
        Op::Read(group, file, _) => Call::Read(of_file(group, file)),
        Op::Seqs(group) => Call::Seqs(group_number(*group)),
        op => panic!("{op:?} is not in the specification"),
    };
    let outcome = call.outcome().expect("a replayed call returns");
    let told = match (outcome, &call.op) {
        (Outcome::Done, _) => Told::Done,
        (Outcome::Size(size), _) => {
            assert_eq!(*size, CONTENT_LEN, "every content has one length");
            Told::Done
        }
        (Outcome::Exists, _) => Told::Exists,
        (Outcome::Indeterminate, _) => Told::Indeterminate,
        (Outcome::NotFound, _) => Told::NotFound,
        (Outcome::Content(content), _) => Told::Whole(decode(content)),
        (Outcome::Seqs(seqs), Op::Seqs(group)) => {
            let keys = seqs.iter().map(|seq| key_of(Object::Entry(*group, *seq)));
            Told::Keys(keys.collect())
        }
        (outcome, op) => panic!("{op:?} should not return {outcome:?}"),
    };
    Observation::Observed {
        call: asked,
        outcome: told,
    }
}

impl Segment {
    fn digit(self) -> i64 {
        match self {
            Self::Meta => 1,
            Self::Data => 2,
        }
    }
}

impl Name {
    fn digit(self) -> i64 {
        match self {
            Self::Numbered(n) | Self::Identified(n) => n,
        }
    }
}

fn group_id(group: i64) -> GroupId {
    GroupId::new(1, [u8::try_from(group).expect("groups are few"); 10])
}

fn file_id(file: i64) -> FileId {
    FileId::new(2, [u8::try_from(file).expect("files are few"); 10])
}

fn seq(number: i64) -> Seq {
    Seq::new(u64::try_from(number).expect("numbers are not negative"))
}

fn group_number(group: GroupId) -> i64 {
    let mut numbers = NUMBERS.into_iter();
    let number = numbers.find(|number| group_id(*number) == group);
    number.expect("the group should be one of the instance")
}

fn seq_number(seq: Seq) -> i64 {
    i64::try_from(seq.get()).expect("the numbers are small")
}

fn entry(group: i64, number: i64) -> Object {
    Object::Entry(group_id(group), seq(number))
}

fn file(group: i64, number: i64) -> Object {
    Object::File(group_id(group), file_id(number))
}

fn written(group: i64, segment: Segment, name: i64) -> Object {
    match segment {
        Segment::Meta => entry(group, name),
        Segment::Data => file(group, name),
    }
}

fn publish(client: i64, group: i64, number: i64) -> Op {
    let entry = entry(group, number);
    Op::Write(entry, content(client, entry))
}

fn create(client: i64, group: i64, number: i64) -> Op {
    let file = file(group, number);
    Op::Write(file, content(client, file))
}

fn key_of(object: Object) -> Key {
    match object {
        Object::Entry(group, seq) => Key {
            group: group_number(group),
            segment: Segment::Meta,
            name: Name::Numbered(seq_number(seq)),
            extension: "entry".to_owned(),
        },
        Object::File(group, file) => {
            let mut numbers = NUMBERS.into_iter();
            let number = numbers.find(|number| file_id(*number) == file);
            Key {
                group: group_number(group),
                segment: Segment::Data,
                name: Name::Identified(number.expect("the file should be one of the instance")),
                extension: "file".to_owned(),
            }
        }
    }
}

/// Reads a physical key in the words of the specification.
fn read_key(key: &str) -> Key {
    match snapshot::read_key(key) {
        Named::Object(object) => key_of(object),
        Named::Foreign(name) => panic!("{name:?} should not be there"),
    }
}

/// The bytes that stand for a content of the specification.
fn encode(content: i64) -> Bytes {
    Bytes::from(format!("{content:06}"))
}

/// `contentOf` of the specification.
fn content(client: i64, object: Object) -> Bytes {
    let key = key_of(object);
    encode(1000 * key.group + 100 * key.segment.digit() + 10 * key.name.digit() + client)
}

fn decode(bytes: &Bytes) -> i64 {
    let text = std::str::from_utf8(bytes).expect("a content is text");
    text.parse().expect("a content is a number")
}
