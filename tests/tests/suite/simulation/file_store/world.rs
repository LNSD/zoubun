//! The clients, their backend and the model, advanced one step at a time.

use std::{
    collections::{
        BTreeMap,
        VecDeque,
    },
    pin::Pin,
    sync::Arc,
    task::{
        Context,
        Poll,
        Waker,
    },
};

use bytes::Bytes;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_file_store::{
    FileId,
    GroupId,
    Vfs,
    data::File,
    meta::Seq,
    model::Namespace,
};
use zoubun_file_store_testing::{
    calls::{
        Object,
        Op,
        Outcome,
        entries,
        files,
        perform,
    },
    faults::{
        Effect,
        FaultStore,
    },
    history::{
        History,
        Time,
    },
    invariants,
    snapshot::{
        ForeignName,
        Segment,
        Snapshot,
    },
};

/// How many clients there are.
pub const CLIENTS: usize = 3;

const GROUPS: usize = 2;
const FILES: usize = 3;
/// 9 and 10 have a different number of digits, and 0 is the least.
const SEQS: [u64; 3] = [0, 9, 10];

/// One name for each segment that sorts after every other name in it.
const FOREIGN: [(Segment, &str); 2] = [(Segment::Meta, "42.json"), (Segment::Data, "part-0.tmp")];

/// A write that the backend applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Applied {
    /// When it was applied
    pub at: Time,
    /// The call that sent it
    pub call: usize,
    /// What it did
    pub effect: Effect,
}

/// All clients were stopped and started again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Restart {
    /// When it happened
    pub at: Time,
    /// How many writes were in flight
    pub in_flight: usize,
    /// How many clients had created a file and not yet published the entry that names it
    pub unnamed: usize,
}

/// One run.
pub struct World {
    rng: ChaCha8Rng,
    backend: FaultStore,
    clients: [Client; CLIENTS],
    groups: [GroupId; GROUPS],
    files: [FileId; FILES],
    history: History,
    model: Namespace,
    /// The call that sent each request, by the request's number.
    senders: Vec<usize>,
    /// What the model answered to each call whose write was applied.
    verdicts: BTreeMap<usize, Outcome>,
    effects: Vec<Applied>,
    restarts: Vec<Restart>,
    events: Vec<String>,
    /// A call returned or the backend changed since the last check.
    unchecked: bool,
}

impl World {
    /// Clients on an empty backend. `seed` decides everything that follows.
    pub fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let backend = FaultStore::seeded(rng.random());
        let mut time = rng.random_range(0..1 << 48);
        let mut id = || {
            time += rng.random_range(0..3);
            (time, rng.random())
        };
        let groups = [(); GROUPS].map(|()| id()).map(|(t, r)| GroupId::new(t, r));
        let files = [(); FILES].map(|()| id()).map(|(t, r)| FileId::new(t, r));
        let mut world = Self {
            clients: [(); CLIENTS].map(|()| Client::new(&backend)),
            rng,
            backend,
            groups,
            files,
            history: History::default(),
            model: Namespace::default(),
            senders: Vec::new(),
            verdicts: BTreeMap::new(),
            effects: Vec::new(),
            restarts: Vec::new(),
            events: Vec::new(),
            unchecked: true,
        };
        world.check();
        world
    }

    /// Lets one thing happen: mostly, one client starts a call or goes on with it.
    pub fn step(&mut self) {
        self.history.tick();
        match self.rng.random_range(0..1000) {
            0..45 => self.land(),
            45..49 => self.restart(),
            49..54 => self.place_or_remove_foreign(),
            54..65 => self.plan_a_race(),
            _ => {
                let client = self.rng.random_range(0..CLIENTS);
                self.advance(client);
            }
        }
        self.check();
    }

    /// Finishes every call, applies everything in flight, and compares what a new `Vfs` reads with
    /// the model.
    pub fn settle(&mut self) {
        while let Some(client) = self.pick(|client| client.running.is_some()) {
            self.history.tick();
            self.advance(client);
            self.check();
        }
        while !self.backend.in_flight().is_empty() {
            self.history.tick();
            self.land();
            self.check();
        }
        for name in Snapshot::of(&self.backend).foreign {
            self.backend.remove(&name.key());
        }
        self.backend.calm();
        let recovered = self.recover();
        assert_eq!(recovered, self.model, "a new Vfs should read the model");
    }

    /// What clients asked and were told.
    pub fn history(&self) -> &History {
        &self.history
    }

    /// Every write that was applied, in that order.
    pub fn effects(&self) -> &[Applied] {
        &self.effects
    }

    /// Every restart.
    pub fn restarts(&self) -> &[Restart] {
        &self.restarts
    }

    /// Everything that happened, one line each.
    pub fn events(&self) -> &[String] {
        &self.events
    }

    fn pick(&mut self, wanted: impl Fn(&Client) -> bool) -> Option<usize> {
        let found = (0..CLIENTS).filter(|client| wanted(&self.clients[*client]));
        let found = found.collect::<Vec<_>>();
        (!found.is_empty()).then(|| found[self.rng.random_range(0..found.len())])
    }

    fn log(&mut self, event: impl std::fmt::Display) {
        self.events.push(format!("{} {event}", self.history.now()));
    }

    fn land(&mut self) {
        let in_flight = self.backend.in_flight();
        if in_flight.is_empty() {
            return;
        }
        let write = &in_flight[self.rng.random_range(0..in_flight.len())];
        self.backend.land(write.request);
        self.log(format_args!("lands {}", write.request));
        self.follow_the_backend();
    }

    /// Drops every client with its calls, and starts new ones on the same backend.
    fn restart(&mut self) {
        let unnamed = self
            .clients
            .iter()
            .filter(|client| client.unnamed.is_some());
        let unnamed = unnamed.count();
        self.clients = [(); CLIENTS].map(|()| Client::new(&self.backend));
        let restart = Restart {
            at: self.history.now(),
            in_flight: self.backend.in_flight().len(),
            unnamed,
        };
        self.log(format_args!("{restart:?}"));
        self.restarts.push(restart);
    }

    fn place_or_remove_foreign(&mut self) {
        let (segment, name) = FOREIGN[self.rng.random_range(0..FOREIGN.len())];
        let name = ForeignName {
            group: self.groups[self.rng.random_range(0..GROUPS)],
            segment,
            name: name.to_owned(),
        };
        // Removed when it is there, or most listings would soon end at one.
        if Snapshot::of(&self.backend).foreign.contains(&name) {
            self.backend.remove(&name.key());
        } else {
            self.backend
                .place(&name.key(), Bytes::from_static(b"foreign"));
        }
        self.unchecked = true;
        self.log(format_args!("foreign {}", name.key()));
    }

    /// Every client will publish the same number next.
    fn plan_a_race(&mut self) {
        let entry = Object::Entry(self.any_group(), self.any_seq());
        for client in &mut self.clients {
            client.planned.push_back(Plan::Publish(entry));
        }
    }

    /// Starts a call of `client`, or polls the one it has running.
    fn advance(&mut self, client: usize) {
        if self.clients[client].running.is_none() {
            self.start(client);
        }
        let (call, future) = self.clients[client]
            .running
            .as_mut()
            .expect("the client should have a call");
        let call = *call;
        let polled = future
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()));

        let fates = self.backend.requests().split_off(self.senders.len());
        self.senders.extend(fates.iter().map(|_| call));
        self.history.requested(call, &fates);
        self.follow_the_backend();
        if let Poll::Ready((outcome, opened)) = polled {
            self.finish(client, call, outcome, opened);
        }
    }

    fn start(&mut self, client: usize) {
        let call = self.history.calls().len();
        let op = self.choose(client, call);
        self.log(format_args!("client {client} calls {op:?}"));
        self.history.begin(client, op.clone());
        let owner = &mut self.clients[client];
        let opened = owner.opened.as_ref().map(|opened| opened.file.clone());
        owner.running = Some((call, Box::pin(perform(owner.vfs.clone(), op, opened))));
    }

    fn finish(&mut self, client: usize, call: usize, outcome: Outcome, opened: Option<File>) {
        self.log(format_args!("client {client} got {outcome:?}"));
        self.history.end(call, outcome.clone());
        self.unchecked = true;
        let answered = self.history.calls()[call].answered();
        let op = self.history.calls()[call].op.clone();
        let owner = &mut self.clients[client];
        owner.running = None;
        match op {
            Op::Open(group, id) => {
                if let Some(file) = opened {
                    owner.opened = Some(Opened {
                        file,
                        group,
                        id,
                        call,
                    });
                }
            }
            Op::Write(Object::File(group, file), _) if outcome == Outcome::Done => {
                owner.unnamed = Some((group, file));
            }
            Op::Write(Object::Entry(..), _) => owner.unnamed = None,
            _ => {}
        }
        // The guarantees come first, so that a broken one is reported by its name.
        self.check();
        if matches!(
            self.history.calls()[call].op,
            Op::Write(..) | Op::Remove(..)
        ) {
            let expected = match self.verdicts.get(&call) {
                Some(verdict) if answered => verdict,
                _ => &Outcome::Indeterminate,
            };
            assert_eq!(outcome, *expected, "{:?}", self.history.calls()[call]);
        }
    }

    /// Performs on the model what the backend has applied since the last time.
    fn follow_the_backend(&mut self) {
        let effects = self.backend.effects().split_off(self.effects.len());
        for (request, effect) in effects {
            self.unchecked = true;
            let call = self.senders[request];
            let op = self.history.calls()[call].op.clone();
            let verdict = self.on_the_model(&op);
            self.log(format_args!("{effect:?} by call {call}"));
            self.verdicts.insert(call, verdict);
            self.effects.push(Applied {
                at: self.history.now(),
                call,
                effect,
            });
        }
    }

    fn on_the_model(&mut self, op: &Op) -> Outcome {
        let (entry, file) = (entries(), files());
        // The model has one error for each.
        match op.clone() {
            Op::Write(Object::Entry(group, seq), content) => self
                .model
                .publish(group, &entry, seq, content)
                .map_or(Outcome::Exists, |()| Outcome::Done),
            Op::Write(Object::File(group, id), content) => self
                .model
                .create(group, &file, id, content)
                .map_or(Outcome::Exists, |()| Outcome::Done),
            Op::Remove(Object::Entry(group, seq)) => self
                .model
                .retire(group, &entry, seq)
                .map_or(Outcome::Indeterminate, |()| Outcome::Done),
            Op::Remove(Object::File(group, id)) => self
                .model
                .delete(group, &file, id)
                .map_or(Outcome::Indeterminate, |()| Outcome::Done),
            _ => panic!("{op:?} should not write"),
        }
    }

    /// Checks the guarantees and the model, unless nothing changed that they are about.
    fn check(&mut self) {
        if !std::mem::take(&mut self.unchecked) {
            return;
        }
        let snapshot = Snapshot::of(&self.backend);
        self.history.observe(&snapshot);
        if let Err(violations) = invariants::check(&snapshot.namespace, &self.history) {
            panic!("{violations}");
        }
        assert_eq!(
            snapshot.namespace, self.model,
            "the backend should hold what the model holds"
        );
    }

    /// Reads everything through a `Vfs` that saw none of the run.
    fn recover(&self) -> Namespace {
        let read = |op, opened| {
            let vfs = Vfs::new(Arc::new(self.backend.clone()));
            futures::executor::block_on(perform(vfs, op, opened))
        };
        let mut recovered = Namespace::default();
        let (Outcome::Groups(groups), _) = read(Op::Groups, None) else {
            panic!("the groups should be listed");
        };
        for group in &groups {
            let (Outcome::Seqs(seqs), _) = read(Op::Seqs(*group), None) else {
                panic!("the entries should be listed");
            };
            for seq in seqs {
                let (Outcome::Content(content), _) = read(Op::Entry(*group, seq), None) else {
                    panic!("a listed entry should be read");
                };
                let added = recovered.publish(*group, &entries(), seq, content);
                added.expect("an entry should be listed once");
            }
            let (Outcome::Files(found), _) = read(Op::List(*group), None) else {
                panic!("the files should be listed");
            };
            for entry in found {
                let (outcome, opened) = read(Op::Open(*group, entry.file), None);
                assert_eq!(outcome, Outcome::Size(entry.size));
                let (Outcome::Content(content), _) = read(Op::Read(*group, entry.file, 0), opened)
                else {
                    panic!("a listed file should be read");
                };
                let added = recovered.create(*group, &entry.extension, entry.file, content);
                added.expect("a file should be listed once");
            }
        }
        assert_eq!(
            groups,
            self.model.groups().expect("the model should list groups"),
            "a group should be listed when it holds an object"
        );
        recovered
    }

    fn any_group(&mut self) -> GroupId {
        self.groups[self.rng.random_range(0..GROUPS)]
    }

    fn any_seq(&mut self) -> Seq {
        Seq::new(SEQS[self.rng.random_range(0..SEQS.len())])
    }

    fn any_file(&mut self) -> FileId {
        self.files[self.rng.random_range(0..FILES)]
    }

    /// The next call of `client`. It is number `call`, which makes its content unlike any other.
    fn choose(&mut self, client: usize, call: usize) -> Op {
        let content = |names: Option<FileId>| {
            let names = names.map_or_else(|| "nothing".to_owned(), |file| file.to_string());
            Bytes::from(format!("{call:04} names {names} {call:04}"))
        };
        if let Some(Plan::Publish(entry)) = self.clients[client].planned.pop_front() {
            return Op::Write(entry, content(None));
        }
        let (group, seq, file) = (self.any_group(), self.any_seq(), self.any_file());
        if let Some((group, file)) = self.clients[client].unnamed
            && self.rng.random_bool(0.7)
        {
            return Op::Write(Object::Entry(group, seq), content(Some(file)));
        }
        let opened = self.clients[client].opened.as_ref();
        let opened = opened.map(|opened| (opened.group, opened.id, opened.call));
        match (self.rng.random_range(0..100), opened) {
            (0..16, _) => Op::Write(Object::File(group, file), content(None)),
            (16..30, _) => Op::Write(Object::Entry(group, seq), content(None)),
            (30..38, _) => Op::Remove(Object::File(group, file)),
            (38..46, _) => Op::Remove(Object::Entry(group, seq)),
            (46..60, _) => Op::Entry(group, seq),
            (60..67, _) | (_, None) => Op::Open(group, file),
            (67..75, Some((group, file, call))) => Op::Read(group, file, call),
            (75..83, Some((group, file, call))) => {
                // Every content is longer than 8 bytes, and no range is empty.
                let start = self.rng.random_range(0..8);
                let end = start + self.rng.random_range(1..64);
                Op::ReadRange(group, file, call, start..end)
            }
            (83..88, _) => Op::Seqs(group),
            (88..93, _) => Op::SeqsAfter(group, seq),
            (93..98, _) => Op::List(group),
            _ => Op::Groups,
        }
    }
}

type Running = Pin<Box<dyn Future<Output = (Outcome, Option<File>)>>>;

struct Client {
    vfs: Vfs,
    /// The call it is in.
    running: Option<(usize, Running)>,
    planned: VecDeque<Plan>,
    /// The file it opened last.
    opened: Option<Opened>,
    /// The file it created last, until it publishes an entry.
    unnamed: Option<(GroupId, FileId)>,
}

impl Client {
    fn new(backend: &FaultStore) -> Self {
        Self {
            vfs: Vfs::new(Arc::new(backend.clone())),
            running: None,
            planned: VecDeque::new(),
            opened: None,
            unnamed: None,
        }
    }
}

struct Opened {
    file: File,
    group: GroupId,
    id: FileId,
    /// The call that opened it.
    call: usize,
}

enum Plan {
    Publish(Object),
}
