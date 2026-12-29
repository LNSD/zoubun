//! Model check of the claim of a name: claimants of one name and of another, through every order of
//! their requests, failures, crashes and writes that land late.

use std::collections::BTreeSet;

use bytes::Bytes;
use stateright::{
    Checker,
    Model,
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
    },
    registry::Registry,
};

/// What the claimants want. The number of requests that can fail is lower than what a claimant
/// repeats, so none gives up.
#[derive(Debug, Clone)]
struct World {
    wants: Vec<(&'static str, TableFormat)>,
    faults: u8,
    crashes: u8,
    /// Whether a create that meets an entry leaves it as it is, as every store must that has
    /// conditional writes.
    keeps_entries: bool,
}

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
        if !world.keeps_entries {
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
        }]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        for (number, place) in state.places.iter().enumerate() {
            let publishes = matches!(place.action, Action::Publish { .. });
            let reads_back = matches!(place.action, Action::ReadBack(_));
            if publishes || reads_back || place.action == Action::ReadLog {
                happenings.push(Happening::Perform(number));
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
            Happening::Perform(number) => number,
            Happening::Fail(number) | Happening::LoseReply(number) | Happening::Delay(number) => {
                next.faults += 1;
                number
            }
        };
        let event = match (last.places[number].action.clone(), happening) {
            (Action::ReadLog, _) => {
                let mut registry = Registry::default();
                for table in next.tables() {
                    // A corrupt log ends the claim outside the protocol.
                    registry.push(table).ok()?;
                }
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
            Property::always("a claimant does not give up", |_, state: &State| {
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

/// Explores every state of `world`, which is bounded.
fn explore(world: World) -> impl Checker<World> {
    let bounds = format!("{world:?}");
    let checker = world.checker().spawn_bfs().join();
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker
}

#[test]
fn step_with_every_order_of_claims_registers_each_name_once() {
    //* Given
    let world = World {
        wants: vec![("logs", Zail), ("logs", Zail), ("blocks", Zail)],
        faults: 1,
        crashes: 1,
        keeps_entries: true,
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
        keeps_entries: true,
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
        keeps_entries: true,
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
        keeps_entries: false,
    };

    //* When
    let checker = explore(world);

    //* Then
    for broken in [NAMES, GROUPS, TOLD] {
        checker.assert_any_discovery(broken);
    }
    checker.assert_no_discovery(DENSE);
}
