//! Model check of the claim of a name: claimants of one name and of another, through every order of
//! their requests, failures, crashes and writes that land late. Also on stores that break a promise,
//! to show which outcome depends on it.

use std::{
    collections::BTreeSet,
    slice,
};

use bytes::Bytes;
use stateright::{
    Checker,
    Model,
    Path,
    Property,
};
use zoubun_file_store::{
    Extension,
    GroupId,
    meta::Seq,
    model::Namespace,
};

use crate::{
    entry::{
        REGISTRY,
        Registration,
        TableFormat::{
            self,
            Mast,
            Zail,
        },
    },
    invariants,
    protocol::{
        Action,
        Claimant,
        Event,
        Failure,
    },
    registry::Registry,
};

/// What the claimants want. The number of requests that can fail is lower than what a claimant
/// repeats, so none gives up while the store keeps its promises.
#[derive(Debug, Clone)]
struct World {
    wants: Vec<(&'static str, TableFormat)>,
    faults: u8,
    crashes: u8,
    store: Promises,
}

/// What the store promises. A check switches one off to show what depends on it.
#[derive(Debug, Clone, Copy)]
struct Promises {
    /// Whether a create that meets an entry leaves it as it is, as every store must that has
    /// conditional writes.
    keeps_entries: bool,
    /// Whether the read of an entry that is there finds it.
    finds_entries: bool,
    /// Whether a listing shows every entry. One that misses entries only lowers the head, because
    /// each number below the highest one listed is read.
    lists_head: bool,
}

const KEPT: Promises = Promises {
    keeps_entries: true,
    finds_entries: true,
    lists_head: true,
};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    store: Namespace,
    places: Vec<Place>,
    /// Publishes whose caller has an error or is gone, and that will still be applied.
    late: BTreeSet<(Seq, Bytes)>,
    /// What claimants were told, also those that crashed later.
    told: BTreeSet<Registration>,
    /// Groups that were made.
    groups: u8,
    faults: u8,
    crashes: u8,
    /// A claimant read its own entry back.
    found_own: bool,
    /// A claimant lost a number to an entry of another, and began again.
    began_again: bool,
    /// A publish was applied after the caller had crashed.
    landed_after_crash: bool,
    /// A claimant read a log without a table that one had been told of before.
    read_stale_log: bool,
}

/// A claimant and what it wants next.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Place {
    wanted: Registration,
    claimant: Claimant,
    action: Action,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Happening {
    Perform(usize),
    /// The request fails and does nothing.
    Fail(usize),
    /// The publish is applied, and its reply is lost.
    LoseReply(usize),
    /// The publish fails, and is applied later.
    Delay(usize),
    /// The claimant is lost, and another one claims the same name with a group of its own. A
    /// publish that it was waiting for can still be applied.
    Crash(usize),
    Land(usize),
    /// The entry is there, and the read says that there is none.
    MissEntry(usize),
    /// The log is read only up to entry `head`, and there are more.
    HideHead {
        number: usize,
        head: usize,
    },
}

fn json() -> Extension {
    "json".parse().expect("the extension should be valid")
}

impl Place {
    fn new((name, format): (&str, TableFormat), group: u8) -> Self {
        let wanted = Registration {
            name: name.parse().expect("the name should be valid"),
            format,
            group: GroupId::new(1, [group; 10]),
        };
        let mut claimant = Claimant::new(wanted.clone());
        Self {
            action: claimant.step(Event::Claim),
            claimant,
            wanted,
        }
    }
}

impl State {
    fn seqs(&self) -> BTreeSet<Seq> {
        let seqs = self.store.seqs(REGISTRY, &json());
        seqs.expect("every entry should be one of the registry")
    }

    fn entry(&self, seq: Seq) -> Option<Bytes> {
        // The model has one error: there is no such entry.
        self.store.entry(REGISTRY, &json(), seq).ok()
    }

    fn tables(&self) -> Vec<Registration> {
        let entries = self.seqs().into_iter().filter_map(|seq| self.entry(seq));
        let tables = entries.map(|entry| Registration::decode(&entry));
        tables
            .collect::<Result<_, _>>()
            .expect("every entry should decode")
    }

    /// Whether it created the entry.
    fn publish(&mut self, world: &World, seq: Seq, content: Bytes) -> bool {
        if !world.store.keeps_entries {
            let retired = self.store.retire(REGISTRY, &json(), seq);
            retired.expect("the model should not fail");
        }
        // `Taken` is the only error of the model.
        self.store.publish(REGISTRY, &json(), seq, content).is_ok()
    }
}

impl Model for World {
    type State = State;
    type Action = Happening;

    fn init_states(&self) -> Vec<State> {
        let places = (1..).zip(&self.wants);
        let places = places.map(|(group, want)| Place::new(*want, group));
        let places = places.collect::<Vec<_>>();
        vec![State {
            store: Namespace::default(),
            groups: self.wants.len() as u8,
            places,
            late: BTreeSet::new(),
            told: BTreeSet::new(),
            faults: 0,
            crashes: 0,
            found_own: false,
            began_again: false,
            landed_after_crash: false,
            read_stale_log: false,
        }]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        for (number, place) in state.places.iter().enumerate() {
            let publishes = matches!(place.action, Action::Publish { .. });
            let reads_back = matches!(place.action, Action::ReadBack(_));
            if publishes || reads_back || place.action == Action::ReadLog {
                happenings.push(Happening::Perform(number));
            }
            if let Action::ReadBack(seq) = place.action
                && !self.store.finds_entries
                && state.entry(seq).is_some()
            {
                happenings.push(Happening::MissEntry(number));
            }
            if place.action == Action::ReadLog && !self.store.lists_head {
                let heads = 0..state.seqs().len();
                happenings.extend(heads.map(|head| Happening::HideHead { number, head }));
            }
            // A log that cannot be read ends the claim outside the protocol, like a crash.
            if state.faults < self.faults && (publishes || reads_back) {
                happenings.push(Happening::Fail(number));
            }
            if state.faults < self.faults && publishes {
                happenings.push(Happening::LoseReply(number));
                happenings.push(Happening::Delay(number));
            }
            if state.crashes < self.crashes {
                happenings.push(Happening::Crash(number));
            }
        }
        happenings.extend((0..state.late.len()).map(Happening::Land));
    }

    fn next_state(&self, last: &State, happening: Happening) -> Option<State> {
        let mut next = last.clone();
        let number = match happening {
            Happening::Land(index) => {
                let write = last.late.iter().nth(index)?.clone();
                next.late.remove(&write);
                let (seq, content) = write;
                let mut waiting = last.places.iter().map(|place| place.wanted.encode());
                let orphaned = !waiting.any(|wanted| wanted == content);
                next.landed_after_crash |= next.publish(self, seq, content) && orphaned;
                return Some(next);
            }
            Happening::Crash(number) => {
                if let Action::Publish { seq, content } = &last.places[number].action {
                    next.late.insert((*seq, content.clone()));
                }
                next.crashes += 1;
                next.groups += 1;
                next.places[number] = Place::new(self.wants[number], next.groups);
                return Some(next);
            }
            Happening::Perform(number)
            | Happening::MissEntry(number)
            | Happening::HideHead { number, .. } => number,
            Happening::Fail(number) | Happening::LoseReply(number) | Happening::Delay(number) => {
                next.faults += 1;
                number
            }
        };
        let event = match (last.places[number].action.clone(), happening) {
            (Action::ReadLog, _) => {
                let mut tables = next.tables();
                if let Happening::HideHead { head, .. } = happening {
                    tables.truncate(head);
                }
                let mut registry = Registry::default();
                for table in tables {
                    // A corrupt log ends the claim outside the protocol.
                    registry.push(table).ok()?;
                }
                next.read_stale_log |= !invariants::log_has_told(&next.told, registry.tables());
                Event::Log(registry)
            }
            (Action::Publish { seq, content }, Happening::Perform(_)) => {
                if next.publish(self, seq, content) {
                    Event::Published
                } else {
                    Event::PublishUnclear
                }
            }
            (Action::Publish { seq, content }, Happening::LoseReply(_)) => {
                next.publish(self, seq, content);
                Event::PublishUnclear
            }
            (Action::Publish { seq, content }, Happening::Delay(_)) => {
                next.late.insert((seq, content));
                Event::PublishUnclear
            }
            (Action::Publish { .. }, _) => Event::PublishUnclear,
            (Action::ReadBack(_), Happening::MissEntry(_)) => Event::ReadBack(None),
            (Action::ReadBack(seq), Happening::Perform(_)) => Event::ReadBack(next.entry(seq)),
            _ => Event::Unanswered,
        };
        let read_back = matches!(event, Event::ReadBack(_));
        let place = &mut next.places[number];
        place.action = place.claimant.step(event);
        if let Action::Done(group) = place.action {
            next.told.insert(Registration {
                group,
                ..place.wanted.clone()
            });
            next.found_own |= read_back;
        }
        next.began_again |= read_back && place.action == Action::ReadLog;
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(NAMES, |_, state: &State| {
                invariants::names_are_unique(&state.tables())
            }),
            Property::always(GROUPS, |_, state: &State| {
                invariants::groups_are_unique(&state.tables())
            }),
            Property::always(DENSE, |_, state: &State| {
                invariants::is_dense(&state.seqs())
            }),
            Property::always(TOLD, |_, state: &State| {
                let tables = state.tables();
                let mut told = state.told.iter();
                told.all(|told| invariants::told_is_registered(told, &tables))
            }),
            Property::always(FRESH, |_, state: &State| !state.read_stale_log),
            Property::always(FAILS_UNRESOLVED, |_, state: &State| {
                let mut places = state.places.iter();
                places.all(|place| match place.action {
                    Action::Fail(failure) => matches!(failure, Failure::Unresolved(_)),
                    _ => true,
                })
            }),
            Property::always(NEVER_GIVES_UP, |_, state: &State| {
                let mut places = state.places.iter();
                !places.any(|place| matches!(place.action, Action::Fail(_)))
            }),
            Property::sometimes("every claim ends", |_, state: &State| {
                let mut places = state.places.iter();
                places.all(|place| matches!(place.action, Action::Done(_) | Action::Refuse(_)))
            }),
            Property::sometimes(
                "a claimant gets the group of another",
                |_, state: &State| {
                    let mut places = state.places.iter();
                    places.any(|place| {
                    matches!(place.action, Action::Done(group) if group != place.wanted.group)
                })
                },
            ),
            Property::sometimes("a claimant finds its own entry", |_, state: &State| {
                state.found_own
            }),
            Property::sometimes("a claimant loses its number", |_, state: &State| {
                state.began_again
            }),
            Property::sometimes("an entry lands after a crash", |_, state: &State| {
                state.landed_after_crash
            }),
            Property::sometimes("another format is refused", |world, state: &State| {
                // Only a world that wants two formats can reach it.
                world.wants.iter().all(|(_, format)| *format == Zail)
                    || state
                        .places
                        .iter()
                        .any(|place| matches!(place.action, Action::Refuse(_)))
            }),
        ]
    }
}

const NAMES: &str = "R-1: no name is registered twice";
const GROUPS: &str = "R-2: no group is registered twice";
const DENSE: &str = "R-3: the numbers have no gap";
const TOLD: &str = "R-4: a claimant is told what is registered";
const FRESH: &str = "a log that is read has every table that a claimant was told of before";
const FAILS_UNRESOLVED: &str = "a claimant that gives up says that the entry is unresolved";
const NEVER_GIVES_UP: &str = "a claimant does not give up";

/// Explores every state of `world`, which is bounded.
fn explore(world: World) -> impl Checker<World> {
    let bounds = format!("{world:?}");
    let checker = world.checker().spawn_bfs().join();
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker
}

/// The state after `happenings`, each of which must be possible when it comes.
fn follow(world: &World, happenings: &[Happening]) -> State {
    let [init] = <[State; 1]>::try_from(world.init_states()).expect("a world begins in one state");
    let path = Path::from_actions(world, init, happenings);
    let path = path.expect("every step should be possible");
    path.last_state().clone()
}

#[test]
fn step_with_every_order_of_claims_registers_each_name_once() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail), ("blocks", Zail)],
        faults: 1,
        crashes: 1,
        store: KEPT,
    };

    //* When
    let checker = explore(world);

    //* Then
    checker.assert_properties();
}

#[test]
fn step_with_two_formats_of_one_name_registers_one() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Mast)],
        faults: 2,
        crashes: 1,
        store: KEPT,
    };

    //* When
    let checker = explore(world);

    //* Then
    checker.assert_properties();
}

#[test]
#[ignore = "large bound"]
fn step_with_every_order_of_more_faults_registers_each_name_once() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail), ("blocks", Zail)],
        faults: 3,
        crashes: 2,
        store: KEPT,
    };

    //* When
    let checker = explore(world);

    //* Then
    checker.assert_properties();
}

/// Shows that the check can find a violation: without conditional writes, a late publish replaces an
/// entry. R-3 stands, because an entry that is replaced leaves no gap.
#[test]
fn step_with_a_store_that_replaces_entries_breaks_the_invariants() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("blocks", Zail)],
        faults: 1,
        crashes: 0,
        store: Promises {
            keeps_entries: false,
            ..KEPT
        },
    };

    //* When
    let checker = explore(world);

    //* Then
    for broken in [NAMES, GROUPS, TOLD] {
        checker.assert_any_discovery(broken);
    }
    checker.assert_no_discovery(DENSE);
}

/// A read that misses an entry costs a claimant its retries, and at worst an answer.
#[test]
fn step_with_a_store_that_misses_entries_ends_unresolved_at_worst() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail), ("blocks", Zail)],
        faults: 1,
        crashes: 0,
        store: Promises {
            finds_entries: false,
            ..KEPT
        },
    };

    //* When
    let checker = explore(world);

    //* Then
    for kept in [NAMES, GROUPS, DENSE, TOLD, FRESH, FAILS_UNRESOLVED] {
        checker.assert_no_discovery(kept);
    }
    checker.assert_any_discovery(NEVER_GIVES_UP);
}

/// A log without its head cannot make a claimant register a name twice, because the number that it
/// wants is taken. But whoever only reads the log does not see a table that is registered.
#[test]
fn step_with_a_store_that_hides_the_head_breaks_only_what_is_read() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail), ("blocks", Zail)],
        faults: 1,
        crashes: 0,
        store: Promises {
            lists_head: false,
            ..KEPT
        },
    };

    //* When
    let checker = explore(world);

    //* Then
    for kept in [NAMES, GROUPS, DENSE, TOLD, NEVER_GIVES_UP] {
        checker.assert_no_discovery(kept);
    }
    checker.assert_any_discovery(FRESH);
}

#[test]
#[ignore = "large bound"]
fn step_with_a_store_that_misses_entries_and_hides_the_head_registers_each_name_once() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail), ("blocks", Zail)],
        faults: 1,
        crashes: 1,
        store: Promises {
            finds_entries: false,
            lists_head: false,
            ..KEPT
        },
    };

    //* When
    let checker = explore(world);

    //* Then
    for kept in [NAMES, GROUPS, DENSE, TOLD, FAILS_UNRESOLVED] {
        checker.assert_no_discovery(kept);
    }
    for broken in [NEVER_GIVES_UP, FRESH] {
        checker.assert_any_discovery(broken);
    }
}

#[test]
fn step_with_own_late_publish_in_the_way_finds_its_own_entry() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail)],
        faults: 1,
        crashes: 0,
        store: KEPT,
    };
    let happenings = [
        Happening::Perform(0), // reads the log
        Happening::Delay(0),   // its publish is in flight
        Happening::Perform(0), // reads back, finds none
        Happening::Land(0),
        Happening::Perform(0), // publishes again, refused
        Happening::Perform(0), // reads back its own entry
    ];

    //* When
    let state = follow(&world, &happenings);

    //* Then
    let own = &state.places[0];
    assert_eq!(own.action, Action::Done(own.wanted.group));
    assert_eq!(
        state.tables(),
        slice::from_ref(&own.wanted),
        "one entry is written"
    );
}

#[test]
fn step_with_a_publish_landing_after_a_crash_takes_the_group_of_the_lost_claimant() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail)],
        faults: 0,
        crashes: 1,
        store: KEPT,
    };
    let lost = Place::new(world.wants[0], 1).wanted;
    let happenings = [
        Happening::Perform(0), // reads the log
        Happening::Crash(0),   // its publish is in flight
        Happening::Perform(0), // the next one reads the log
        Happening::Land(0),
        Happening::Perform(0), // publishes, refused
        Happening::Perform(0), // reads back the entry of the lost one
        Happening::Perform(0), // reads the log, finds the name
    ];

    //* When
    let state = follow(&world, &happenings);

    //* Then
    assert_eq!(state.places[0].action, Action::Done(lost.group));
    assert_eq!(state.tables(), [lost], "one entry should be written");
}

#[test]
fn step_with_a_publish_of_a_lost_claimant_after_the_next_changes_nothing() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail)],
        faults: 0,
        crashes: 1,
        store: KEPT,
    };
    let happenings = [
        Happening::Perform(0), // reads the log
        Happening::Crash(0),   // its publish is in flight
        Happening::Perform(0), // the next one reads the log
        Happening::Perform(0), // publishes
        Happening::Land(0),    // refused
    ];

    //* When
    let state = follow(&world, &happenings);

    //* Then
    let next = &state.places[0];
    assert!(state.late.is_empty(), "the publish should have landed");
    assert_eq!(next.action, Action::Done(next.wanted.group));
    assert_eq!(
        state.tables(),
        slice::from_ref(&next.wanted),
        "its entry stays"
    );
}

#[test]
fn step_with_own_entry_missed_once_finds_it_after_a_refused_publish() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail)],
        faults: 1,
        crashes: 0,
        store: Promises {
            finds_entries: false,
            ..KEPT
        },
    };
    let happenings = [
        Happening::Perform(0),   // reads the log
        Happening::LoseReply(0), // its entry is written
        Happening::MissEntry(0),
        Happening::Perform(0), // publishes again, refused
        Happening::Perform(0), // reads back its own entry
    ];

    //* When
    let state = follow(&world, &happenings);

    //* Then
    let own = &state.places[0];
    assert_eq!(own.action, Action::Done(own.wanted.group));
    assert_eq!(
        state.tables(),
        slice::from_ref(&own.wanted),
        "one entry is written"
    );
}

#[test]
fn step_with_the_entry_of_its_name_hidden_reads_the_log_again() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail)],
        faults: 0,
        crashes: 0,
        store: Promises {
            lists_head: false,
            ..KEPT
        },
    };
    let happenings = [
        Happening::Perform(0),                      // reads the log
        Happening::Perform(0),                      // publishes
        Happening::HideHead { number: 1, head: 0 }, // reads an empty log
        Happening::Perform(1),                      // publishes, refused
        Happening::Perform(1),                      // reads back the entry of the other
        Happening::Perform(1),                      // reads the log, finds the name
    ];

    //* When
    let state = follow(&world, &happenings);

    //* Then
    let first = &state.places[0].wanted;
    assert!(state.read_stale_log, "the first log should lack the table");
    assert_eq!(state.places[1].action, Action::Done(first.group));
    assert_eq!(
        state.tables(),
        slice::from_ref(first),
        "one entry is written"
    );
}
