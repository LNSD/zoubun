//! Model check of the creation of a table: two creators, each with an entry of its own, through every
//! order of their requests, failures and writes that land late.

use bytes::Bytes;
use stateright::{
    Checker as _,
    Model,
    Property,
};
use zoubun_file_store::{
    Extension,
    GroupId,
    model::Namespace,
};

use crate::{
    entry::FIRST,
    protocol::{
        CreateAction,
        CreateEvent,
        Creator,
    },
};

const GROUP: GroupId = GroupId::new(1, [1; 10]);

/// At most this many requests fail. Fewer than a creator repeats, so none gives up.
#[derive(Debug, Clone)]
struct World {
    faults: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    store: Namespace,
    /// Each creator and what it wants.
    creators: [(Creator, CreateAction); 2],
    /// Publishes whose caller has an error, and that will still be applied.
    late: Vec<Bytes>,
    faults: u8,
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
    Land(usize),
}

fn entries() -> Extension {
    "json".parse().expect("the extension should be valid")
}

impl State {
    fn found(&self) -> Option<Bytes> {
        // The model has one error: there is no such entry.
        self.store.entry(GROUP, &entries(), FIRST).ok()
    }

    /// Whether it created the entry.
    fn publish(&mut self, content: Bytes) -> bool {
        let published = self.store.publish(GROUP, &entries(), FIRST, content);
        // `Taken` is the only error of the model.
        published.is_ok()
    }
}

impl Model for World {
    type State = State;
    type Action = Happening;

    fn init_states(&self) -> Vec<State> {
        let creator = |content: &'static [u8]| {
            let mut creator = Creator::new(Bytes::from_static(content));
            let action = creator.step(CreateEvent::Create);
            (creator, action)
        };
        vec![State {
            store: Namespace::default(),
            creators: [creator(b"one"), creator(b"two")],
            late: Vec::new(),
            faults: 0,
        }]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        for (number, (_, action)) in state.creators.iter().enumerate() {
            let publishes = matches!(action, CreateAction::Publish(_));
            if publishes || *action == CreateAction::ReadBack {
                happenings.push(Happening::Perform(number));
                if state.faults < self.faults {
                    happenings.push(Happening::Fail(number));
                    if publishes {
                        happenings.push(Happening::LoseReply(number));
                        happenings.push(Happening::Delay(number));
                    }
                }
            }
        }
        happenings.extend((0..state.late.len()).map(Happening::Land));
    }

    fn next_state(&self, last: &State, happening: Happening) -> Option<State> {
        let mut next = last.clone();
        let number = match happening {
            Happening::Land(index) => {
                let content = next.late.remove(index);
                next.publish(content);
                return Some(next);
            }
            Happening::Perform(number) => number,
            Happening::Fail(number) | Happening::LoseReply(number) | Happening::Delay(number) => {
                next.faults += 1;
                number
            }
        };
        let event = match (last.creators[number].1.clone(), happening) {
            (CreateAction::Publish(content), Happening::Perform(_)) => {
                if next.publish(content) {
                    CreateEvent::Published
                } else {
                    CreateEvent::PublishUnclear
                }
            }
            (CreateAction::Publish(content), Happening::LoseReply(_)) => {
                next.publish(content);
                CreateEvent::PublishUnclear
            }
            (CreateAction::Publish(content), Happening::Delay(_)) => {
                next.late.push(content);
                CreateEvent::PublishUnclear
            }
            (CreateAction::Publish(_), _) => CreateEvent::PublishUnclear,
            (_, Happening::Perform(_)) if next.found().is_some() => CreateEvent::Found,
            (_, Happening::Perform(_)) => CreateEvent::Absent,
            _ => CreateEvent::Unanswered,
        };
        let (creator, action) = &mut next.creators[number];
        *action = creator.step(event);
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(
                "a creator opens only a table that exists",
                |_, state: &State| {
                    let mut creators = state.creators.iter();
                    state.found().is_some()
                        || !creators.any(|(_, action)| *action == CreateAction::Open)
                },
            ),
            Property::always("a creator does not give up", |_, state: &State| {
                let mut creators = state.creators.iter();
                !creators.any(|(_, action)| matches!(action, CreateAction::Fail(_)))
            }),
            Property::sometimes("both open the table of one", |_, state: &State| {
                let mut creators = state.creators.iter();
                creators.all(|(_, action)| *action == CreateAction::Open)
            }),
            Property::sometimes(
                "a table appears after its creator failed",
                |_, state: &State| {
                    state.found().is_some()
                        && state.creators.iter().all(|(_, action)| {
                            matches!(action, CreateAction::Publish(_) | CreateAction::ReadBack)
                        })
                },
            ),
        ]
    }
}

#[test]
fn step_with_every_order_of_two_creators_opens_one_table() {
    //* Given
    let world = World { faults: 4 };
    let bounds = format!("{world:?}");

    //* When
    let checker = world.checker().spawn_bfs().join();

    //* Then
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker.assert_properties();
}
