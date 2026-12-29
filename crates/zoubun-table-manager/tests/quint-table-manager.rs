//! Replays traces of `specs/table_manager.qnt` on the real registry and the protocol core of its
//! claimants.
//!
//! An action of the specification is a claimant that begins, or one answer. The driver does what the
//! core asked for last, on the real filesystem over a scripted backend, and hands the core the
//! answer. Then it compares every variable of the specification with the core, with what the backend
//! holds and with what the driver itself was asked. An action that the core did not ask for fails
//! the replay.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    sync::Arc,
};

use anyhow::{
    Context as _,
    bail,
    ensure,
};
use bytes::Bytes;
use futures::{
    TryStreamExt as _,
    executor::block_on,
};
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
    GroupId,
    Vfs,
    meta::{
        Catalog,
        EntryError,
        PublishError,
        Seq,
    },
};
use zoubun_file_store_testing::{
    calls::Object,
    faults::{
        Effect,
        Fate,
        FaultStore,
    },
    snapshot::{
        Named,
        read_key,
    },
};
use zoubun_table_manager::{
    REGISTRY,
    Registry,
    entry::{
        Registration,
        TableFormat,
    },
    protocol::{
        Action,
        Claimant,
        Event,
    },
};

/// The places for a claimant in the instance.
const CLAIMANTS: [i64; 3] = [1, 2, 3];

#[quint_run(
    spec = "specs/table_manager_test.qnt",
    main = "table_manager_test",
    step = "weightedStep",
    seed = "34",
    max_samples = 200,
    max_steps = 40
)]
fn claimants_with_sampled_traces_match_the_specification() -> impl Driver {
    Replay::new()
}

macro_rules! replay_fixed_runs {
    ($($name:ident: $run:literal,)+) => {$(
        #[quint_test(
            spec = "specs/table_manager_test.qnt",
            main = "table_manager_test",
            test = $run,
            seed = "34",
            max_samples = 1
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

replay_fixed_runs! {
    claimant_with_lost_reply_matches_the_specification: "lostReplyTest",
    claimant_with_own_late_publish_matches_the_specification: "latePublishMeetsItselfTest",
    claimants_with_one_name_match_the_specification: "oneNameTest",
    claimants_with_two_names_match_the_specification: "twoNamesTest",
    claimant_with_publish_landing_after_crash_matches_the_specification: "publishLandsAfterCrashTest",
    claimant_with_late_publish_refused_matches_the_specification: "latePublishRefusedTest",
}

/// The core of every claimant, and the real filesystem on a scripted backend.
struct Replay {
    backend: FaultStore,
    catalog: Catalog,
    slots: BTreeMap<i64, Option<Slot>>,
    /// What each claimant wants, in the order in which they began. The specification numbers them
    /// from 1.
    wanted: Vec<Registration>,
    told: BTreeSet<Table>,
    /// The ETags each entry has had, in order. The specification numbers them from 1.
    e_tags: BTreeMap<Key, Vec<String>>,
}

/// One claimant and what it asked for last.
struct Slot {
    id: i64,
    claimant: Claimant,
    action: Action,
}

impl Driver for Replay {
    type State = Specified;

    fn config() -> Config {
        Config {
            nondet: &["table_manager_test::table_manager::taken"],
            ..Config::default()
        }
    }

    fn step(&mut self, step: &Step) -> Result {
        self.take(step)?;
        self.follow_the_backend();
        Ok(())
    }
}

impl Replay {
    fn new() -> Self {
        let backend = FaultStore::scripted();
        let vfs = Vfs::new(Arc::new(backend.clone()));
        let json = "json".parse().expect("the extension should be valid");
        Self {
            catalog: vfs.catalog(REGISTRY, json),
            backend,
            slots: CLAIMANTS.map(|claimant| (claimant, None)).into(),
            wanted: Vec::new(),
            told: BTreeSet::new(),
            e_tags: BTreeMap::new(),
        }
    }

    /// Every action of the specification.
    fn take(&mut self, step: &Step) -> Result {
        switch!(step {
            init => { *self = Self::new(); },
            claim(claimant, name) => self.claim(claimant, name)?,
            readLog(claimant) => self.read_log(claimant)?,
            published(claimant) => self.publish(claimant, None)?,
            publishUnclear(claimant, fault: Fault) => self.publish(claimant, Some(fault))?,
            readBack(claimant) => self.read_back(claimant)?,
            landEntry(entry, content) => self.land(entry, content, Effect::Stored)?,
            landEntryRefused(entry, content) => self.land(entry, content, Effect::Refused)?,
        })
    }

    /// A new claimant with a new group.
    fn claim(&mut self, place: i64, name: i64) -> Result {
        let group = u8::try_from(self.wanted.len() + 1)?;
        let wanted = Registration {
            name: format!("table_{name}").parse()?,
            format: TableFormat::Zail,
            group: GroupId::new(1, [group; 10]),
        };
        self.wanted.push(wanted.clone());
        let mut claimant = Claimant::new(wanted);
        let slot = Slot {
            id: i64::from(group),
            action: claimant.step(Event::Claim),
            claimant,
        };
        self.slots.insert(place, Some(slot));
        Ok(())
    }

    fn read_log(&mut self, place: i64) -> Result {
        ensure!(
            self.slot(place)?.action == Action::ReadLog,
            "the core did not ask for the log"
        );
        let mut seqs: Vec<_> = block_on(self.catalog.seqs().try_collect())?;
        seqs.sort_unstable();
        let mut registry = Registry::default();
        for seq in seqs {
            let content = block_on(self.catalog.entry(seq))?;
            registry.push(Registration::decode(&content)?)?;
        }
        self.deliver(place, Event::Log(registry))
    }

    /// Publishes the entry that the core asked for, and requires the outcome that `fault` has.
    fn publish(&mut self, place: i64, fault: Option<Fault>) -> Result {
        let Action::Publish { seq, content } = self.slot(place)?.action.clone() else {
            bail!("the core did not ask for a publish");
        };
        self.backend.script(fate(fault));
        let event = match (block_on(self.catalog.publish(seq, content)), fault) {
            (Ok(()), None) => Event::Published,
            (Err(PublishError::Taken(_)), Some(Fault::Taken))
            | (
                Err(PublishError::Indeterminate(_)),
                Some(Fault::Unsent | Fault::LostReply | Fault::Late),
            ) => Event::PublishUnclear,
            (reply, fault) => bail!("a publish with the fault {fault:?} returned {reply:?}"),
        };
        self.deliver(place, event)
    }

    fn read_back(&mut self, place: i64) -> Result {
        let Action::ReadBack(seq) = self.slot(place)?.action else {
            bail!("the core did not ask for an entry");
        };
        let found = match block_on(self.catalog.entry(seq)) {
            Ok(content) => Some(content),
            Err(EntryError::NotFound(_)) => None,
            Err(err) => return Err(err.into()),
        };
        self.deliver(place, Event::ReadBack(found))
    }

    /// Hands an event to the core, and keeps what the core asks for.
    fn deliver(&mut self, place: i64, event: Event) -> Result {
        let slot = self.slot(place)?;
        slot.action = slot.claimant.step(event);
        let (id, action) = (slot.id, slot.action.clone());
        if let Action::Done(group) = action {
            let wanted = &self.wanted[usize::try_from(id - 1)?];
            self.told.insert(self.table(&Registration {
                group,
                ..wanted.clone()
            })?);
        }
        Ok(())
    }

    /// Applies a publish that is in flight, and requires the given effect.
    fn land(&mut self, entry: i64, content: i64, expected: Effect) -> Result {
        for write in self.backend.in_flight() {
            let sent = write.content.context("nothing should be deleted")?;
            if entry_number(&write.key) == entry && self.content_number(&sent)? == content {
                let effect = self.backend.land(write.request);
                ensure!(effect == expected, "entry {entry} should be {expected:?}");
                return Ok(());
            }
        }
        bail!("the publish should be in flight")
    }

    fn slot(&mut self, place: i64) -> Result<&mut Slot> {
        let slot = self.slots.get_mut(&place).and_then(Option::as_mut);
        slot.context("the claimant should have begun")
    }

    /// Notes which entries are new.
    fn follow_the_backend(&mut self) {
        for object in self.backend.objects() {
            let key = Key::of(entry_number(&object.key));
            let e_tags = self.e_tags.entry(key).or_default();
            if e_tags.last() != Some(&object.e_tag) {
                e_tags.push(object.e_tag);
            }
        }
    }

    /// The number of the claimant that made a group.
    fn group_number(&self, group: GroupId) -> Result<i64> {
        let made = self.wanted.iter().position(|wanted| wanted.group == group);
        Ok(number(
            made.context("the group should have a claimant")? + 1,
        ))
    }

    /// The number that stands for the content of an entry: that of the claimant that wrote it.
    fn content_number(&self, content: &Bytes) -> Result<i64> {
        let table = Registration::decode(content)?;
        let id = self.group_number(table.group)?;
        ensure!(
            table == self.wanted[usize::try_from(id - 1)?],
            "an entry should hold what its claimant wants"
        );
        Ok(id)
    }

    fn table(&self, table: &Registration) -> Result<Table> {
        Ok(Table {
            name: name_number(table)?,
            group: self.group_number(table.group)?,
        })
    }

    fn claimant(&self, slot: Option<&Slot>) -> Result<SpecifiedClaimant> {
        let Some(slot) = slot else {
            return Ok(SpecifiedClaimant {
                id: 0,
                phase: Phase::Absent,
            });
        };
        let phase = match &slot.action {
            Action::ReadLog => Phase::ReadingLog,
            Action::Publish { seq, .. } => Phase::Publishing(seq_number(*seq)),
            Action::ReadBack(seq) => Phase::ReadingBack(seq_number(*seq)),
            Action::Done(group) => Phase::Holding(self.group_number(*group)?),
            action => bail!("the specification has no {action:?}"),
        };
        Ok(SpecifiedClaimant { id: slot.id, phase })
    }
}

/// The variables of the specification. `taken` is not among them: it is the step itself.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Specified {
    #[serde(rename = "table_manager_test::table_manager::objects")]
    objects: BTreeMap<Key, Stored>,
    #[serde(rename = "table_manager_test::table_manager::versions")]
    versions: BTreeMap<Key, i64>,
    #[serde(rename = "table_manager_test::table_manager::inFlight")]
    in_flight: BTreeMap<InFlight, i64>,
    #[serde(rename = "table_manager_test::table_manager::claimants")]
    claimants: BTreeMap<i64, SpecifiedClaimant>,
    #[serde(rename = "table_manager_test::table_manager::wanted")]
    wanted: Vec<i64>,
    #[serde(rename = "table_manager_test::table_manager::faults")]
    faults: i64,
    #[serde(rename = "table_manager_test::table_manager::told")]
    told: BTreeSet<Table>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Key {
    group: i64,
    segment: Segment,
    name: Name,
    extension: String,
}

impl Key {
    /// The key of an entry.
    fn of(entry: i64) -> Self {
        Self {
            group: 0,
            segment: Segment::Meta,
            name: Name::Numbered(entry),
            extension: "entry".to_owned(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag")]
enum Segment {
    Meta,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Name {
    Numbered(i64),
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
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Table {
    name: i64,
    group: i64,
}

/// `Claimant` of the specification.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct SpecifiedClaimant {
    id: i64,
    phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Phase {
    Absent,
    ReadingLog,
    Publishing(i64),
    ReadingBack(i64),
    Holding(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Fault {
    Taken,
    Unsent,
    LostReply,
    Late,
}

impl State<Replay> for Specified {
    fn from_driver(driver: &Replay) -> Result<Self> {
        let versions = driver.e_tags.iter();
        let versions = versions.map(|(key, e_tags)| (key.clone(), number(e_tags.len())));
        let versions = versions.collect::<BTreeMap<_, _>>();
        let objects = driver.backend.objects().into_iter().map(|stored| {
            let key = Key::of(entry_number(&stored.key));
            let stored = Stored {
                content: driver.content_number(&stored.content)?,
                version: versions[&key],
            };
            Ok((key, stored))
        });
        let mut in_flight = BTreeMap::new();
        for write in driver.backend.in_flight() {
            let content = write.content.context("nothing should be deleted")?;
            let write = InFlight::LateCreate {
                key: Key::of(entry_number(&write.key)),
                content: driver.content_number(&content)?,
            };
            *in_flight.entry(write).or_default() += 1;
        }
        let claimants = driver.slots.iter();
        let claimants =
            claimants.map(|(place, slot)| Ok((*place, driver.claimant(slot.as_ref())?)));
        let failed = driver.backend.requests().into_iter();
        let failed = failed.filter(|fate| *fate != Fate::Answer).count();
        Ok(Self {
            objects: objects.collect::<Result<_>>()?,
            in_flight,
            claimants: claimants.collect::<Result<_>>()?,
            wanted: driver
                .wanted
                .iter()
                .map(name_number)
                .collect::<Result<_>>()?,
            faults: number(failed),
            told: driver.told.clone(),
            versions,
        })
    }
}

/// What the backend is told to do. It finds out by itself that a number is taken.
fn fate(fault: Option<Fault>) -> Fate {
    match fault {
        None | Some(Fault::Taken) => Fate::Answer,
        Some(Fault::Unsent) => Fate::FailBefore,
        Some(Fault::LostReply) => Fate::LostReply,
        Some(Fault::Late) => Fate::Late,
    }
}

/// The number that stands for the name of a table.
fn name_number(table: &Registration) -> Result<i64> {
    let number = table.name.as_ref().strip_prefix("table_");
    Ok(number.context("the name should have a number")?.parse()?)
}

/// The number of the entry of the registry under a key.
fn entry_number(key: &str) -> i64 {
    match read_key(key) {
        Named::Object(Object::Entry(REGISTRY, seq)) => seq_number(seq),
        other => panic!("{other:?} should not be there"),
    }
}

fn seq_number(seq: Seq) -> i64 {
    i64::try_from(seq.get()).expect("the numbers are small")
}

fn number(count: usize) -> i64 {
    i64::try_from(count).expect("counts are small")
}
