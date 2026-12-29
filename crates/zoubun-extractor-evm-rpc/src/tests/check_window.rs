//! Model check of the window of a pipeline: every order in which the node can answer, and the next
//! stage can have room.

use stateright::{
    Checker,
    Model,
    Property,
};

use crate::backfill::window::{
    Action,
    Event,
    Limits,
    Window,
};

/// The blocks from 3 to `end`.
#[derive(Debug, Clone)]
struct World {
    end: u64,
    limits: Limits,
}

const START: u64 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    window: Window,
    has_room: bool,
    /// The first block that was never asked for.
    asked: u64,
    /// The first block that was not passed on.
    passed: u64,
    /// Every request began where the one before it ended, and so did every reply passed on.
    in_order: bool,
    finished: bool,
}

impl State {
    fn perform(&mut self, world: &World, event: Event) {
        for action in self.window.step(event) {
            match action {
                Action::Ask(numbers) => {
                    self.in_order &= numbers.start == self.asked && numbers.start < numbers.end;
                    self.asked = numbers.end;
                }
                Action::Pass(first) => {
                    let answered = !self.window.in_flight().contains(&first);
                    self.in_order &= first == self.passed && self.has_room && answered;
                    self.has_room = false;
                    self.passed = world.end.min(first + world.limits.request_blocks);
                }
                Action::Finish => self.finished = true,
            }
        }
    }
}

impl Model for World {
    type State = State;
    type Action = Event;

    fn init_states(&self) -> Vec<State> {
        let mut state = State {
            window: Window::new(START..self.end, self.limits),
            has_room: false,
            asked: START,
            passed: START,
            in_order: true,
            finished: false,
        };
        state.perform(self, Event::Start);
        vec![state]
    }

    fn actions(&self, state: &State, events: &mut Vec<Event>) {
        let in_flight = state.window.in_flight().iter().copied();
        events.extend(in_flight.map(Event::Answered));
        if !state.has_room && !state.finished {
            events.push(Event::Room);
        }
    }

    fn next_state(&self, last: &State, event: Event) -> Option<State> {
        let mut next = last.clone();
        next.has_room |= event == Event::Room;
        next.perform(self, event);
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always("no block is left out or repeated", |_, state: &State| {
                state.in_order
            }),
            Property::always("both budgets are kept", |_, state: &State| {
                state.window.is_within_limits()
            }),
            Property::always(
                "it finishes after the last block",
                |world, state: &State| state.finished == (state.passed == world.end),
            ),
            Property::eventually("it finishes", |_, state: &State| state.finished),
            Property::sometimes("all requests are used", |world, state: &State| {
                state.window.in_flight().len() == world.limits.requests
            }),
            Property::sometimes(
                "a late block fills the places behind it",
                |world, state: &State| {
                    state.window.in_flight().len() == 1
                        && state.window.in_flight().contains(&state.passed)
                        && state.window.waiting() == world.limits.reorder_blocks
                },
            ),
        ]
    }
}

#[test]
fn step_with_every_order_of_answers_passes_each_block_once_and_in_order() {
    let limits = [(1, 1, 0), (2, 1, 2), (2, 1, 4), (3, 2, 4), (3, 3, 6)];
    for (requests, request_blocks, reorder_blocks) in limits {
        //* Given
        let world = World {
            end: START + 13,
            limits: Limits {
                requests,
                request_blocks,
                reorder_blocks,
            },
        };

        //* When
        let checker = world.clone().checker().spawn_bfs().join();

        //* Then
        println!("{world:?}: {} unique states", checker.unique_state_count());
        checker.assert_properties();
    }
}
