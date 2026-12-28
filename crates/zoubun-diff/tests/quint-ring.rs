//! Replays traces of `specs/ring.qnt` on the real ring.
//!
//! An action of the specification is one call of the ring. The driver makes the call with the
//! arguments of the trace, and after each step compares every variable of the specification with
//! what the ring holds and gave out.

use std::{
    collections::BTreeMap,
    num::NonZeroUsize,
};

use anyhow::{
    Context as _,
    ensure,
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
use zoubun_diff::ring::{
    Length,
    Link,
    Released,
    ReplaceRefused,
    Settled,
    Start,
    invariants::{
        self,
        Emitted,
        Witness,
    },
    protocol::{
        Mark,
        Ring,
    },
};

const LENGTH: usize = 4;
const READERS: usize = 2;

macro_rules! replay_sampled_traces {
    ($($name:ident: $seed:literal,)+) => {$(
        #[quint_run(
            spec = "specs/ring_test.qnt",
            main = "ring_test",
            step = "weightedStep",
            seed = $seed,
            max_samples = 100,
            max_steps = 40
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

// Several tests, so that they run side by side.
replay_sampled_traces! {
    ring_with_sampled_traces_of_seed_1_matches_the_specification: "1",
    ring_with_sampled_traces_of_seed_2_matches_the_specification: "2",
    ring_with_sampled_traces_of_seed_3_matches_the_specification: "3",
}

macro_rules! replay_fixed_runs {
    ($($name:ident: $run:literal,)+) => {$(
        #[quint_test(
            spec = "specs/ring_test.qnt",
            main = "ring_test",
            test = $run,
            seed = "4",
            max_samples = 1
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

replay_fixed_runs! {
    ring_with_final_replacement_matches_the_specification: "finalReplacementTest",
    ring_with_slow_reader_matches_the_specification: "slowReaderTest",
    ring_with_refused_replacement_matches_the_specification: "refusedTest",
    ring_with_returning_branch_matches_the_specification: "returningBranchTest",
}

/// The labels from the start entry up to this one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Labels(Vec<i64>);

impl Link for Labels {
    fn follows(&self, parent: &Self) -> bool {
        self.0
            .split_last()
            .is_some_and(|(_, before)| *before == parent.0)
    }

    fn same_parent(&self, other: &Self) -> bool {
        let before = |labels: &Self| labels.0.split_last().map(|(_, before)| before.to_vec());
        before(self) == before(other)
    }
}

/// The real ring, and what it did so far.
struct Replay {
    ring: Ring<Labels, ()>,
    witness: Witness<Labels>,
    /// The reader of the last step, if it was one that reads.
    drained: Option<usize>,
}

impl Driver for Replay {
    type State = Specified;

    fn config() -> Config {
        Config {
            nondet: &["ring_test::ring::taken"],
            ..Config::default()
        }
    }

    fn step(&mut self, step: &Step) -> Result {
        self.drained = None;
        switch!(step {
            init => { *self = Self::new(); },
            appendNext(link) => {
                self.ring.append(&Labels(link), &None)?;
                self.witness.observe(&self.ring);
            },
            replace(link, count) => {
                self.replace(link, count)?.context("the ring refused it")?;
                self.witness.observe(&self.ring);
            },
            refuse(link, count) => {
                let result = self.replace(link, count)?;
                ensure!(result == Err(ReplaceRefused::OutOfReach), "{result:?}");
                self.witness.observe(&self.ring);
            },
            writeLeft => {
                ensure!(self.ring.write_left(), "the ring stored nothing");
                self.witness.observe(&self.ring);
            },
            settle(link) => {
                let link = Labels(link);
                self.ring.settle(Released { link, kind: Settled::Reported });
                self.witness.observe(&self.ring);
            },
            drain(reader) => {
                let reader = index(reader)?;
                let emissions = self.ring.drain(reader)?.context("nothing to read")?;
                self.witness.record(reader, &emissions);
                self.drained = Some(reader);
            },
            cancel(reader) => {
                self.ring.cancel(index(reader)?);
                self.witness.observe(&self.ring);
            },
        })
    }
}

impl Replay {
    fn new() -> Self {
        let released = Released {
            link: Labels(Vec::new()),
            kind: Settled::Reported,
        };
        let ring = Ring::new(
            Length::try_from(LENGTH).expect("the length should be 2 or more"),
            Start::Fresh {
                released,
                rows: None,
            },
            NonZeroUsize::new(READERS).expect("there should be a reader"),
        );
        Self {
            witness: Witness::new(&ring),
            ring,
            drained: None,
        }
    }

    /// Asks the ring for the fork point, as the writer does, and for the replacement.
    fn replace(
        &mut self,
        link: Vec<i64>,
        count: usize,
    ) -> Result<std::result::Result<(), ReplaceRefused>> {
        let first = link.len() + 1 - count;
        let entries = (first..=link.len()).map(|length| Labels(link[..length].to_vec()));
        let entries = entries.map(|link| (link, None)).collect::<Vec<_>>();
        let parent = self.ring.find(&entries[0].0).context("no fork point")?;
        Ok(self.ring.replace(parent, entries))
    }
}

/// The variables of the specification. `taken` is not among them: it is the step itself.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Specified {
    #[serde(rename = "ring_test::ring::ring")]
    ring: SpecifiedRing,
    #[serde(rename = "ring_test::ring::nets")]
    nets: BTreeMap<i64, Vec<i64>>,
    #[serde(rename = "ring_test::ring::given")]
    given: Given,
    #[serde(rename = "ring_test::ring::furthest")]
    furthest: u64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecifiedRing {
    written: Vec<SpecifiedEntry>,
    slots: BTreeMap<i64, Maybe<u64>>,
    finality: u64,
    generation: u64,
    anchor: SpecifiedMark,
    undelivered: Vec<SpecifiedMark>,
    held: Maybe<Vec<i64>>,
    left: Vec<Vec<i64>>,
    readers: BTreeMap<i64, SpecifiedReader>,
    settled: Maybe<SettledStep>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SpecifiedEntry {
    link: Vec<i64>,
    generation: u64,
    orphaned_by: Maybe<u64>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SpecifiedMark {
    seq: u64,
    link: Vec<i64>,
    kind: Kind,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum Kind {
    Reported,
    Assumed,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum SpecifiedReader {
    Reading {
        next: u64,
        generation: u64,
        released: SpecifiedMark,
    },
    Cancelled,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SettledStep {
    seq: u64,
    left: u64,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Given {
    reader: i64,
    output: Vec<Output>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Output {
    Retract(u64),
    Insert(u64),
    Boundary {
        closed: u64,
        released: SpecifiedMark,
    },
}

/// The option of the specification, which is a variant like any other.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Maybe<T> {
    Some(T),
    None,
}

impl<T> From<Option<T>> for Maybe<T> {
    fn from(option: Option<T>) -> Self {
        option.map_or(Self::None, Self::Some)
    }
}

impl State<Replay> for Specified {
    fn from_driver(driver: &Replay) -> Result<Self> {
        let Replay {
            ring,
            witness,
            drained,
        } = driver;
        for (name, holds) in invariants::all() {
            ensure!(holds(ring, witness), "{name} does not hold");
        }
        let slots = ring.slots().iter().map(|slot| {
            let seq = slot.as_ref().map(|slot| slot.entry().seq().get());
            Maybe::from(seq)
        });
        let readers = ring.readers().iter().map(|reader| match reader {
            Some(cursor) => SpecifiedReader::Reading {
                next: cursor.next().get(),
                generation: cursor.generation().get(),
                released: mark(cursor.released()),
            },
            None => SpecifiedReader::Cancelled,
        });
        let written = witness.written().iter().map(|entry| SpecifiedEntry {
            link: entry.link.0.clone(),
            generation: entry.generation.get(),
            orphaned_by: entry.orphaned_by.map(|by| by.get()).into(),
        });
        let output = witness.emitted().iter().map(|emitted| match emitted {
            Emitted::Retract(seq) => Output::Retract(seq.get()),
            Emitted::Insert(seq) => Output::Insert(seq.get()),
            Emitted::Boundary { closed, released } => Output::Boundary {
                closed: closed.get(),
                released: mark(released),
            },
        });
        let settled = witness.settled().map(|(seq, left)| SettledStep {
            seq: seq.get(),
            left: left as u64,
        });
        Ok(Self {
            ring: SpecifiedRing {
                written: written.collect(),
                slots: (0..).zip(slots).collect(),
                finality: ring.finality().get(),
                generation: ring.generation().get(),
                anchor: mark(ring.anchor()),
                undelivered: ring.undelivered().map(mark).collect(),
                held: ring.held().map(|held| held.link.0.clone()).into(),
                left: ring.left().map(|link| link.0.clone()).collect(),
                readers: (1..).zip(readers).collect(),
                settled: settled.into(),
            },
            nets: (1..)
                .zip((0..READERS).map(|reader| witness.net(reader).to_vec()))
                .collect(),
            given: Given {
                reader: drained.map_or(Ok(0), |reader| i64::try_from(reader + 1))?,
                output: output.collect(),
            },
            furthest: witness.furthest().get(),
        })
    }
}

fn mark(mark: &Mark<Labels>) -> SpecifiedMark {
    SpecifiedMark {
        seq: mark.seq.get(),
        link: mark.released.link.0.clone(),
        kind: match mark.released.kind {
            Settled::Reported => Kind::Reported,
            Settled::Assumed => Kind::Assumed,
        },
    }
}

/// The readers of the specification are numbered from 1.
fn index(reader: usize) -> Result<usize> {
    reader.checked_sub(1).context("there is no reader 0")
}
