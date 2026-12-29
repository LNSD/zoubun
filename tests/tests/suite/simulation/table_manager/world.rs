//! The processes, their store and what the oracle knows, advanced one step at a time.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    pin::Pin,
    sync::Arc,
    task::{
        Context,
        Poll,
        Waker,
    },
};

use futures::executor::block_on;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_file_store::{
    GroupId,
    meta::Seq,
};
use zoubun_file_store_testing::{
    calls::Object,
    faults::{
        Effect,
        Fate,
        FaultStore,
        Operation,
    },
    snapshot::{
        Named,
        read_key,
    },
};
use zoubun_table_manager::{
    REGISTRY,
    TableManager,
    entry::Registration,
    invariants,
};
use zoubun_table_zail::entry::{
    Entry,
    FIRST,
};

use super::process::{
    self,
    Journal,
    NAMES,
    Outcome,
};

const PROCESSES: usize = 3;

const LOST_REPLY: &str = "a claim is applied and its reply is lost";
const OWN_ENTRY: &str = "a claim meets its own earlier publish";
const ONE_NAME: &str = "two managers claim one name at one number";
const TWO_NAMES: &str = "two managers claim two names at one number";
const AFTER_CRASH: &str = "a claim lands after its process crashed";
const TAKEN_OVER: &str = "a table is created in the group that a crashed process registered";
const NO_TABLE: &str = "a registered name has no table yet";

/// Every situation that the default seeds must reach.
pub const SCENARIOS: [&str; 7] = [
    LOST_REPLY,
    OWN_ENTRY,
    ONE_NAME,
    TWO_NAMES,
    AFTER_CRASH,
    TAKEN_OVER,
    NO_TABLE,
];

/// One request: the call that sent it, and what it is for.
#[derive(Debug, Clone)]
struct Sent {
    call: usize,
    /// `None` for a listing.
    object: Option<Object>,
    operation: Operation,
    fate: Fate,
}

/// What a call could know when it began.
struct Begun {
    /// The name was registered.
    registered: bool,
    /// The table was there.
    created: bool,
    /// The rows that were committed under the name.
    rows: BTreeSet<u64>,
}

struct Process {
    number: usize,
    future: Pin<Box<dyn Future<Output = ()>>>,
}

/// One run.
pub struct World {
    rng: ChaCha8Rng,
    backend: FaultStore,
    journal: Journal,
    processes: [Option<Process>; PROCESSES],
    started: usize,
    sent: Vec<Sent>,
    effects: usize,
    /// One for each call in the journal.
    begun: Vec<Begun>,
    /// The calls that ended.
    judged: BTreeSet<usize>,
    /// The registry, and the request that wrote each entry.
    registry: BTreeMap<Seq, (Registration, usize)>,
    /// The groups that hold a table.
    created: BTreeSet<GroupId>,
    /// The rows that a writer was told are committed, by name.
    rows: BTreeMap<&'static str, BTreeSet<u64>>,
    /// How often the run was in each scenario.
    pub reached: BTreeMap<&'static str, usize>,
    /// Everything that happened, one line each.
    pub events: Vec<String>,
}

impl World {
    /// No process on an empty store. `seed` decides everything that follows.
    pub fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        Self {
            backend: FaultStore::seeded(rng.random()),
            rng,
            journal: Journal::default(),
            processes: [const { None }; PROCESSES],
            started: 0,
            sent: Vec::new(),
            effects: 0,
            begun: Vec::new(),
            judged: BTreeSet::new(),
            registry: BTreeMap::new(),
            created: BTreeSet::new(),
            rows: BTreeMap::new(),
            reached: BTreeMap::new(),
            events: Vec::new(),
        }
    }

    /// Lets one thing happen: mostly, a process goes on by one turn.
    pub fn step(&mut self) {
        let slot = self.rng.random_range(0..PROCESSES);
        match self.rng.random_range(0..100) {
            0..5 => self.land(),
            5..8 => self.crash(slot),
            _ if self.processes[slot].is_none() => self.start(slot),
            _ => self.advance(slot),
        }
    }

    /// Stops everything and applies what is in flight. Then a new manager, on a store that does not
    /// fail, has to find every table with every row that was committed.
    pub fn settle(&mut self) {
        (0..PROCESSES).for_each(|slot| self.crash(slot));
        while !self.backend.in_flight().is_empty() {
            self.land();
        }
        self.backend.calm();
        let calm = Arc::new(self.backend.without_faults());
        let tables = TableManager::new(calm, process::ids(&mut self.rng));
        let listed = block_on(tables.list()).expect("the tables should be listed");
        let registered = self.registry.values().map(|(table, _)| table.clone());
        assert_eq!(listed, registered.collect::<Vec<_>>());
        for (row, name) in (u64::MAX - 10..).zip(NAMES) {
            let created = block_on(process::create(&tables, name, row, &mut self.rng));
            assert_eq!(created, Ok(Outcome::Wrote(row)), "'{name}' can be created");
            let Ok(Outcome::Read(rows)) = block_on(process::read(&tables, name)) else {
                panic!("'{name}' should be read");
            };
            let committed = self.rows.entry(name).or_default();
            committed.insert(row);
            judge_rows(name, &rows, committed);
        }
        let listed = block_on(tables.list()).expect("the tables should be listed");
        assert_eq!(listed.len(), NAMES.len(), "each name has one table");
        let before = self.registry.values().map(|(table, _)| table);
        assert!(
            listed
                .iter()
                .zip(before)
                .all(|(after, before)| after == before)
        );
    }

    fn log(&mut self, event: impl std::fmt::Display) {
        self.events.push(event.to_string());
    }

    fn reach(&mut self, scenario: &'static str) {
        *self.reached.entry(scenario).or_default() += 1;
    }

    fn start(&mut self, slot: usize) {
        let number = self.started;
        self.started += 1;
        let journal = Journal::clone(&self.journal);
        let future = process::run(self.backend.clone(), journal, number, self.rng.random());
        self.processes[slot] = Some(Process {
            number,
            future: Box::pin(future),
        });
        self.log(format_args!("process {number} starts"));
    }

    /// Drops a process in the middle of what it does. What it sent stays in flight.
    fn crash(&mut self, slot: usize) {
        if let Some(Process { number, .. }) = self.processes[slot].take() {
            self.log(format_args!("process {number} crashes"));
        }
    }

    fn land(&mut self) {
        let in_flight = self.backend.in_flight();
        if in_flight.is_empty() {
            return;
        }
        let write = &in_flight[self.rng.random_range(0..in_flight.len())];
        self.backend.land(write.request);
        self.log(format_args!("lands {}", write.request));
        self.follow_the_effects();
    }

    /// Polls a process once.
    fn advance(&mut self, slot: usize) {
        let Some(process) = &mut self.processes[slot] else {
            return;
        };
        let number = process.number;
        let mut context = Context::from_waker(Waker::noop());
        let polled = process.future.as_mut().poll(&mut context);
        assert!(
            matches!(polled, Poll::Pending),
            "a process should run until it is dropped"
        );
        self.follow_the_calls();
        let calls = self.journal.borrow();
        let current = calls.iter().rposition(|call| call.process == number);
        drop(calls);
        if let Some(call) = current {
            self.follow_the_requests(call);
            self.follow_the_effects();
            self.judge_call(call);
        }
    }

    /// Notes what is known when a call begins. The requests of the same turn come after it.
    fn follow_the_calls(&mut self) {
        let calls = self.journal.borrow();
        for call in &calls[self.begun.len()..] {
            let group = self.group_of(call.name);
            self.begun.push(Begun {
                registered: group.is_some(),
                created: group.is_some_and(|group| self.created.contains(&group)),
                rows: self.rows.get(call.name).cloned().unwrap_or_default(),
            });
        }
    }

    fn group_of(&self, name: &str) -> Option<GroupId> {
        let mut tables = self.registry.values();
        let found = tables.find(|(table, _)| table.name.as_ref() == name);
        found.map(|(table, _)| table.group)
    }

    fn follow_the_requests(&mut self, call: usize) {
        for request in self.backend.requests_from(self.sent.len()) {
            self.log(format_args!("call {call} sends {request:?}"));
            let listing = request.operation == Operation::List;
            let object = (!listing).then(|| match read_key(&request.key) {
                Named::Object(object) => object,
                Named::Foreign(name) => panic!("{name:?} should not be there"),
            });
            self.sent.push(Sent {
                call,
                object,
                operation: request.operation,
                fate: request.fate,
            });
        }
    }

    /// Judges every write that was applied.
    fn follow_the_effects(&mut self) {
        let effects = self.backend.effects().split_off(self.effects);
        self.effects += effects.len();
        for (request, effect) in effects {
            self.log(format_args!("{request} is applied: {effect:?}"));
            let Some(object) = self.sent[request].object else {
                panic!("a listing should have no effect");
            };
            match (object, effect) {
                (Object::Entry(REGISTRY, seq), Effect::Stored) => self.judge_claim(seq, request),
                (Object::Entry(REGISTRY, seq), _) => self.note_refused_claim(seq, request),
                (Object::Entry(group, FIRST), Effect::Stored) => {
                    self.judge_creation(group, request);
                }
                (object, Effect::Stored) => {
                    let mut tables = self.registry.values();
                    assert!(
                        tables.any(|(table, _)| table.group == object.group()),
                        "{object:?} should be in a registered group"
                    );
                }
                _ => {}
            }
        }
    }

    /// The content that the store holds, past its faults.
    fn stored(&self, object: Object) -> bytes::Bytes {
        let mut objects = self.backend.objects().into_iter();
        let stored = objects.find(|stored| read_key(&stored.key) == Named::Object(object));
        stored.expect("the object should be stored").content
    }

    fn judge_claim(&mut self, seq: Seq, request: usize) {
        let entry = Registration::decode(&self.stored(Object::Entry(REGISTRY, seq)));
        let entry = entry.expect("a stored entry should decode");
        self.registry.insert(seq, (entry, request));
        for (seq, (known, _)) in &self.registry {
            let stored = self.stored(Object::Entry(REGISTRY, *seq));
            assert_eq!(stored, known.encode(), "entry {seq} should not change");
        }
        let tables = || self.registry.values().map(|(table, _)| table);
        assert!(invariants::names_are_unique(tables()), "R-1 at {seq}");
        assert!(invariants::groups_are_unique(tables()), "R-2 at {seq}");
        let seqs = self.registry.keys().copied().collect();
        assert!(invariants::is_dense(&seqs), "R-3 at {seq}");
        let Sent { call, fate, .. } = self.sent[request];
        if fate == Fate::LostReply {
            self.reach(LOST_REPLY);
        }
        if self.has_crashed(call) {
            self.reach(AFTER_CRASH);
        }
    }

    fn note_refused_claim(&mut self, seq: Seq, request: usize) {
        let call = self.sent[request].call;
        let (entry, holder) = &self.registry[&seq];
        let scenario = if self.sent[*holder].call == call {
            OWN_ENTRY
        } else if entry.name.as_ref() == self.journal.borrow()[call].name {
            ONE_NAME
        } else {
            TWO_NAMES
        };
        self.reach(scenario);
    }

    fn judge_creation(&mut self, group: GroupId, request: usize) {
        let entry = Entry::decode(&self.stored(Object::Entry(group, FIRST)));
        let Ok(Entry::Create(creation)) = entry else {
            panic!("entry 1 should be a creation");
        };
        let mut tables = self.registry.values();
        let found = tables.find(|(table, _)| table.group == group);
        let (table, claim) = found.expect("a table should be created in a registered group");
        assert_eq!(creation.table.name, table.name.as_ref(), "in {group}");
        let claimant = self.sent[*claim].call;
        let mut requests = self.sent.iter();
        // The claimant never got as far as the table itself.
        let never_created = !requests.any(|sent| {
            sent.call == claimant
                && sent.operation == Operation::Put
                && sent.object == Some(Object::Entry(group, FIRST))
        });
        let taken_over = never_created && self.has_crashed(claimant);
        self.created.insert(group);
        if taken_over && self.sent[request].call != claimant {
            self.reach(TAKEN_OVER);
        }
    }

    /// Whether the process of a call is gone.
    fn has_crashed(&self, call: usize) -> bool {
        let process = self.journal.borrow()[call].process;
        let mut running = self.processes.iter().flatten();
        !running.any(|running| running.number == process)
    }

    /// Judges a call that has just ended.
    fn judge_call(&mut self, number: usize) {
        let call = self.journal.borrow()[number].clone();
        let Some(outcome) = call.outcome else {
            return;
        };
        if !self.judged.insert(number) {
            return;
        }
        let name = call.name;
        self.log(format_args!("call {number} on '{name}' ends: {outcome:?}"));
        let begun = &self.begun[number];
        match outcome {
            Outcome::Wrote(row) => {
                self.rows.entry(name).or_default().insert(row);
            }
            Outcome::Read(rows) => judge_rows(name, &rows, &begun.rows),
            Outcome::Unregistered => assert!(!begun.registered, "'{name}' was registered"),
            Outcome::NoTable => {
                assert!(!begun.created, "'{name}' had a table");
                self.reach(NO_TABLE);
            }
            Outcome::Conflict => {}
            Outcome::Failed(err) => {
                let mut requests = self.sent.iter();
                assert!(
                    requests.any(|sent| sent.call == number && sent.fate != Fate::Answer),
                    "a call on '{name}' should not fail on a store that answers: {err}"
                );
            }
        }
    }
}

/// A reader sees each row once, and every one that was committed before.
fn judge_rows(name: &str, rows: &[u64], committed: &BTreeSet<u64>) {
    let seen: BTreeSet<_> = rows.iter().copied().collect();
    assert_eq!(seen.len(), rows.len(), "'{name}' should hold each row once");
    let missing: Vec<_> = committed.difference(&seen).collect();
    assert!(missing.is_empty(), "'{name}' should hold {missing:?}");
}
