//! Model check of the ring: every order of its writer's and readers' steps, within the bounds of
//! [`World`].
//!
//! The invariants judge a state. Whether a replacement had to be refused is about a call, so it is
//! compared here with the [`Witness`], which has every entry there ever was and no slots.

use std::num::NonZeroUsize;

use stateright::{
    Checker as _,
    Model,
    Property,
};

use crate::ring::{
    Length,
    Link,
    Released,
    ReplaceRefused,
    Settled,
    Start,
    invariants::{
        Emitted,
        Witness,
        all,
    },
    protocol::Ring,
};

/// The bounds of the check.
#[derive(Debug, Clone)]
struct World {
    length: usize,
    readers: usize,
    /// How deep the tree of entries is. Each entry can be followed by two.
    depth: usize,
    /// How many entries are written at most.
    writes: usize,
}

/// The branches taken from the start entry. Two entries are the same if all before them is.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Path(Vec<u8>);

impl Link for Path {
    fn follows(&self, parent: &Self) -> bool {
        self.0.split_last().is_some_and(|(_, up)| *up == parent.0)
    }

    fn same_parent(&self, other: &Self) -> bool {
        let up = |path: &Self| path.0.split_last().map(|(_, up)| up.to_vec());
        up(self) == up(other)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    ring: Ring<Path, ()>,
    witness: Witness<Path>,
    /// How many entries were taken to be written.
    taken: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Happening {
    Append(Path),
    Replace(Vec<Path>),
    WriteLeft,
    Settle(Path),
    Drain(usize),
    Cancel(usize),
}

impl World {
    fn paths(&self) -> Vec<Path> {
        let mut paths = Vec::new();
        let mut last = vec![Vec::new()];
        for _ in 0..self.depth {
            let next = last.iter().flat_map(|path| {
                [0, 1].map(|branch| {
                    let mut path = path.clone();
                    path.push(branch);
                    path
                })
            });
            last = next.collect();
            paths.extend(last.iter().cloned().map(Path));
        }
        paths
    }

    /// The place of the entry whose slot the next one takes, if there were that many.
    fn overwritten(&self, state: &State) -> Option<usize> {
        state.witness.written().len().checked_sub(self.length)
    }

    /// The place of the newest live entry that `link` follows and that is not behind the anchor.
    fn parent_of(state: &State, link: &Path) -> Option<usize> {
        let anchor = state.ring.anchor().seq.get();
        let written = state.witness.written().iter().enumerate();
        let mut live = written.filter(|(_, entry)| entry.orphaned_by.is_none());
        live.rfind(|(place, entry)| *place as u64 >= anchor && link.follows(&entry.link))
            .map(|(place, _)| place)
    }

    /// Why the ring has to refuse to replace what comes after `parent`, if it has to.
    fn refusal(&self, state: &State, parent: usize) -> Option<ReplaceRefused> {
        let written = state.witness.written();
        let is_replaced = |place: usize| place > parent && written[place].orphaned_by.is_none();
        if state.ring.left().len() > 0 {
            Some(ReplaceRefused::Unfinished)
        } else if !(0..written.len()).any(is_replaced) {
            Some(ReplaceRefused::NothingReplaced)
        } else if self.overwritten(state).is_some_and(is_replaced) {
            Some(ReplaceRefused::OutOfReach)
        } else {
            None
        }
    }
}

impl Model for World {
    type State = State;
    type Action = Happening;

    fn init_states(&self) -> Vec<State> {
        let released = Released {
            link: Path(Vec::new()),
            kind: Settled::Reported,
        };
        let ring = Ring::new(
            Length::try_from(self.length).expect("the length should be 2 or more"),
            Start::Fresh {
                released,
                rows: None,
            },
            NonZeroUsize::new(self.readers).expect("there should be a reader"),
        );
        let witness = Witness::new(&ring);
        vec![State {
            ring,
            witness,
            taken: 0,
        }]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        let readers = state.ring.readers();
        let running = (0..readers.len()).filter(|reader| readers[*reader].is_some());
        happenings.extend(running.clone().map(Happening::Drain));
        // Without readers the writer has ended, so the last one stays.
        if running.clone().count() > 1 {
            happenings.extend(running.map(Happening::Cancel));
        }
        if state.ring.left().len() > 0 {
            happenings.push(Happening::WriteLeft);
        }
        for path in self.paths() {
            happenings.push(Happening::Settle(path.clone()));
            let Some(budget) = self.writes.checked_sub(state.taken) else {
                continue;
            };
            for count in 1..=budget.min(path.0.len()) {
                let entries = (path.0.len() - count + 1..=path.0.len())
                    .map(|depth| Path(path.0[..depth].to_vec()))
                    .collect::<Vec<_>>();
                happenings.push(Happening::Replace(entries));
            }
            if budget > 0 {
                happenings.push(Happening::Append(path));
            }
        }
    }

    fn next_state(&self, last: &State, happening: Happening) -> Option<State> {
        let mut next = last.clone();
        next.witness.forget_last();
        match happening {
            Happening::Append(link) => {
                next.ring.append(&link, &None).ok()?;
                next.taken += 1;
            }
            Happening::Replace(entries) => {
                let parent = next.ring.find(&entries[0]);
                assert_eq!(
                    parent.map(|parent| parent.get() as usize),
                    Self::parent_of(last, &entries[0]),
                    "the parent should be found if it can be replaced after: {last:?}"
                );
                let parent = parent?;
                let refusal = self.refusal(last, parent.get() as usize);
                next.taken += entries.len();
                let entries = entries.into_iter().map(|link| (link, None)).collect();
                let result = next.ring.replace(parent, entries);
                assert_eq!(
                    result.err(),
                    refusal,
                    "only what has to be refused should be: {last:?}"
                );
                if result.is_err() {
                    assert_eq!(next.ring, last.ring, "a refusal should change nothing");
                    return None;
                }
            }
            Happening::WriteLeft => {
                if !next.ring.write_left() {
                    return None;
                }
            }
            Happening::Settle(link) => {
                let kind = Settled::Reported;
                next.ring.settle(Released { link, kind });
            }
            Happening::Drain(reader) => {
                let emissions = next.ring.drain(reader);
                let emissions = emissions.expect("the links should lead back")?;
                next.witness.record(reader, &emissions);
                return Some(next);
            }
            Happening::Cancel(reader) => next.ring.cancel(reader),
        }
        next.witness.observe(&next.ring);
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        // One property for all, which names those that fail: a property is a function and cannot
        // carry the invariant it is about.
        vec![
            Property::always(HOLDS, |_, state: &State| {
                let broken = all()
                    .into_iter()
                    .filter(|(_, holds)| !holds(&state.ring, &state.witness));
                let broken = broken.map(|(name, _)| name).collect::<Vec<_>>();
                if !broken.is_empty() {
                    println!("broken: {broken:?}");
                }
                broken.is_empty()
            }),
            Property::sometimes("a reader takes back an entry", |_, state: &State| {
                matches!(state.witness.emitted(), [Emitted::Retract(_), ..])
            }),
            Property::sometimes("the writer waits", |_, state: &State| {
                !state.ring.has_room()
            }),
            Property::sometimes("an orphan is kept behind finality", |_, state: &State| {
                let mut slots = state.ring.slots().iter().flatten();
                slots.any(|slot| {
                    slot.orphaned_by().is_some() && slot.entry().seq() < state.ring.finality()
                })
            }),
            Property::sometimes("the full ring lets an entry go", |_, state: &State| {
                state.ring.anchor().released.kind == Settled::Assumed
            }),
            Property::sometimes(
                "a settled entry waits for a replacement",
                |_, state: &State| {
                    let held = state.ring.held().map(|held| &held.link);
                    state.ring.left().any(|left| Some(left) == held)
                },
            ),
        ]
    }
}

const HOLDS: &str = "every invariant holds";

/// For each instance. Several run at once.
const THREADS: usize = 4;

/// Checks one instance in a test of its own, so that they run side by side.
macro_rules! check_instances {
    ($($(#[$attribute:meta])* $name:ident: $length:literal, $readers:literal, $depth:literal, $writes:literal;)+) => {$(
        #[test]
        $(#[$attribute])*
        fn $name() {
            //* Given
            let world = World {
                length: $length,
                readers: $readers,
                depth: $depth,
                writes: $writes,
            };
            let bounds = format!("{world:?}");

            //* When
            let checker = world.checker().threads(THREADS).spawn_bfs().join();

            //* Then
            println!("{bounds}: {} unique states", checker.unique_state_count());
            checker.assert_no_discovery(HOLDS);
        }
    )+};
}

check_instances! {
    ring_with_two_slots_and_one_reader_keeps_the_invariants: 2, 1, 2, 4;
    ring_with_two_slots_and_three_readers_keeps_the_invariants: 2, 3, 2, 2;
    ring_with_three_slots_and_one_reader_keeps_the_invariants: 3, 1, 3, 4;
    ring_with_four_slots_and_one_reader_keeps_the_invariants: 4, 1, 2, 5;
    ring_with_four_slots_and_two_readers_keeps_the_invariants: 4, 2, 2, 3;
    #[ignore = "large bound"]
    ring_with_two_slots_and_more_writes_keeps_the_invariants: 2, 2, 3, 5;
    #[ignore = "large bound"]
    ring_with_two_slots_three_readers_and_more_writes_keeps_the_invariants: 2, 3, 2, 4;
    #[ignore = "large bound"]
    ring_with_three_slots_and_more_writes_keeps_the_invariants: 3, 2, 2, 5;
    #[ignore = "large bound"]
    ring_with_three_slots_and_three_readers_keeps_the_invariants: 3, 3, 2, 4;
    #[ignore = "large bound"]
    ring_with_four_slots_and_more_writes_keeps_the_invariants: 4, 2, 2, 5;
    #[ignore = "large bound"]
    ring_with_four_slots_and_deeper_tree_keeps_the_invariants: 4, 2, 3, 4;
    #[ignore = "large bound"]
    ring_with_four_slots_and_three_readers_keeps_the_invariants: 4, 3, 2, 4;
}

/// The instance that is large enough for every situation.
#[test]
fn ring_with_every_order_of_steps_reaches_every_situation() {
    //* Given
    let world = World {
        length: 3,
        readers: 2,
        depth: 2,
        writes: 4,
    };

    //* When
    let checker = world.checker().threads(THREADS).spawn_bfs().join();

    //* Then
    println!("{} unique states", checker.unique_state_count());
    checker.assert_properties();
}
