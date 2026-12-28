//! Model check of the writer: its state machine through every order of calls, answers, failures and
//! cancelled calls, within the bounds of [`World`].

use std::{
    collections::BTreeSet,
    num::NonZeroUsize,
};

use bytes::Bytes;
use stateright::{
    Checker as _,
    HasDiscoveries,
    Model,
    Property,
};

use super::backends::{
    extension,
    file,
    group,
};
use crate::{
    data::{
        invariants::{
            StoreEvent,
            never_visible_short,
            nothing_asked_after_the_end,
            nothing_completed_after_a_failed_part,
            visible_in_order,
        },
        upload::{
            Action,
            Answer,
            Event,
            Upload,
        },
    },
    model::Namespace,
};

/// The bounds of the check, and the rule that is missing from it, if any.
#[derive(Debug, Clone)]
struct World {
    part_size: NonZeroUsize,
    max_in_flight: usize,
    /// The most bytes the caller writes, and the most calls it makes.
    bytes: usize,
    calls: usize,
    without: Option<Rule>,
}

/// A rule of the state machine that the world can take away, to show that a property needs it.
///
/// The code under check is never changed. The world hides from it the fact that the rule acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    /// Nothing is completed after a failed part.
    FailedPartEndsTheUpload,
    /// A cancelled call ends the writer.
    CancelledCallEndsTheUpload,
    /// Nothing is asked after a completion or an abort.
    EndIsFinal,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    writer: Upload,
    /// The writer as it was before the last call, while the world takes away a rule that needs it.
    before: Option<Upload>,
    /// What the writer waits for. `None` between two calls.
    waiting: Option<Action>,
    /// The parts of the open upload in the order they were sent.
    parts: Vec<(Vec<u8>, Part)>,
    store: Namespace,
    /// The chunk of the call that is not answered yet.
    offered: Vec<u8>,
    /// The bytes of every chunk that was accepted or whose call was cancelled.
    written: Vec<u8>,
    events: Vec<StoreEvent>,
    calls: usize,
    cancelled: bool,
    closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Part {
    InFlight,
    Stored,
    Failed,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Happening {
    CallWrite(usize),
    CallClose,
    CallAbort,
    /// The caller drops the future of its call.
    Cancel,
    /// The request that the writer waits for succeeds.
    Succeed,
    /// It fails and changes nothing.
    Fail,
    /// It takes effect, and its answer is a failure.
    LoseReply,
    PartStored(usize),
    PartFailed(usize),
    NoPartReady,
}

impl World {
    fn new(without: Option<Rule>) -> Self {
        Self {
            part_size: NonZeroUsize::new(2).expect("2 is non-zero"),
            max_in_flight: 3,
            bytes: 9,
            calls: 6,
            without,
        }
    }

    /// Feeds one event to the production code and carries out what needs no answer.
    fn step(&self, state: &mut State, event: Event) {
        for action in state.writer.step(event) {
            assert_eq!(state.waiting, None, "only the last action should wait");
            match action {
                Action::StorePart(part) => {
                    state.events.push(StoreEvent::PartAsked);
                    state.parts.push((part.concat(), Part::InFlight));
                }
                Action::Answer(answer) => {
                    let offered = std::mem::take(&mut state.offered);
                    if answer == Answer::Done {
                        state.written.extend(offered);
                    }
                    if self.without == Some(Rule::EndIsFinal)
                        && has_ended(&state.events)
                        && let Some(before) = state.before.take()
                    {
                        state.writer = before;
                    }
                }
                Action::Put(_) => state.wait(action, Some(StoreEvent::PutAsked)),
                Action::Open => state.wait(action, Some(StoreEvent::OpenAsked)),
                Action::Complete => state.wait(action, Some(StoreEvent::CompleteAsked)),
                Action::Abort => state.wait(action, Some(StoreEvent::AbortAsked)),
                Action::AwaitPart | Action::PollPart => state.wait(action, None),
            }
        }
    }
}

/// Whether a completion was confirmed or an abort was asked.
fn has_ended(events: &[StoreEvent]) -> bool {
    events.iter().any(|event| {
        matches!(
            event,
            StoreEvent::CompleteConfirmed | StoreEvent::AbortAsked
        )
    })
}

impl State {
    fn wait(&mut self, action: Action, event: Option<StoreEvent>) {
        self.events.extend(event);
        self.waiting = Some(action);
    }

    fn visible(&self) -> Option<Bytes> {
        self.store
            .read(group(1), &extension("parquet"), file(1))
            .ok()
    }

    fn in_flight(&self) -> impl Iterator<Item = usize> {
        let parts = self.parts.iter().enumerate();
        parts
            .filter(|(_, (_, part))| *part == Part::InFlight)
            .map(|(index, _)| index)
    }

    /// The store does what it was asked, and answers whether it could. A completion takes the parts
    /// that were stored: a real store does not know that one is missing, unless the client says so.
    fn apply(&mut self, action: &Action, part_size: NonZeroUsize) -> bool {
        let (kind, id) = (extension("parquet"), file(1));
        match action {
            Action::Put(content) => self
                .store
                .create(group(1), &kind, id, content.concat().into())
                .is_ok(),
            Action::Complete => {
                let stored = self.parts.iter().filter(|(_, part)| *part == Part::Stored);
                let content: Vec<u8> = stored.flat_map(|(bytes, _)| bytes.clone()).collect();
                self.store
                    .write(group(1), &kind, id, content.into(), part_size)
                    .is_ok()
            }
            _ => true,
        }
    }
}

impl Model for World {
    type State = State;
    type Action = Happening;

    fn init_states(&self) -> Vec<State> {
        let limit = NonZeroUsize::new(self.max_in_flight).expect("the limit should be non-zero");
        vec![State {
            writer: Upload::new(self.part_size, limit),
            before: None,
            waiting: None,
            parts: Vec::new(),
            store: Namespace::default(),
            offered: Vec::new(),
            written: Vec::new(),
            events: Vec::new(),
            calls: 0,
            cancelled: false,
            closed: false,
        }]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        match &state.waiting {
            None if state.calls < self.calls => {
                let left = self.bytes - state.written.len();
                happenings.extend((0..=left.min(5)).map(Happening::CallWrite));
                happenings.extend([Happening::CallClose, Happening::CallAbort]);
            }
            None => {}
            Some(waiting) => {
                happenings.push(Happening::Cancel);
                if let Action::AwaitPart | Action::PollPart = waiting {
                    for part in state.in_flight() {
                        happenings.push(Happening::PartStored(part));
                        happenings.push(Happening::PartFailed(part));
                    }
                }
                match waiting {
                    Action::PollPart => happenings.push(Happening::NoPartReady),
                    Action::AwaitPart => {}
                    _ => happenings.extend([
                        Happening::Succeed,
                        Happening::Fail,
                        Happening::LoseReply,
                    ]),
                }
            }
        }
    }

    fn next_state(&self, last: &State, happening: Happening) -> Option<State> {
        let mut next = last.clone();
        let event = match happening {
            Happening::CallWrite(_) | Happening::CallClose | Happening::CallAbort => {
                next.calls += 1;
                next.before = self.without.is_some().then(|| next.writer.clone());
                match happening {
                    Happening::CallWrite(len) => {
                        // Numbered from the start of the file, so that no two bytes are equal.
                        let start = next.written.len();
                        next.offered = (start..start + len).map(|n| n as u8).collect();
                        Event::Write(next.offered.clone().into())
                    }
                    Happening::CallClose => Event::Close,
                    _ => Event::Abort,
                }
            }
            Happening::Cancel => {
                // What it may have been given counts as written: no file may appear without it.
                let offered = std::mem::take(&mut next.offered);
                next.written.extend(offered);
                next.waiting = None;
                next.cancelled = true;
                if self.without == Some(Rule::CancelledCallEndsTheUpload) {
                    next.writer = next.before.take().expect("a call should be cancelled");
                }
                return Some(next);
            }
            Happening::PartStored(part) => {
                next.parts[part].1 = Part::Stored;
                next.waiting = None;
                Event::PartStored
            }
            Happening::PartFailed(part) => {
                next.parts[part].1 = Part::Failed;
                next.events.push(StoreEvent::PartFailed);
                next.waiting = None;
                if self.without == Some(Rule::FailedPartEndsTheUpload) {
                    Event::PartStored
                } else {
                    Event::Failed
                }
            }
            Happening::NoPartReady => {
                next.waiting = None;
                Event::NoPartReady
            }
            Happening::Succeed | Happening::Fail | Happening::LoseReply => {
                let action = next.waiting.take()?;
                if happening != Happening::Fail && !next.apply(&action, self.part_size) {
                    // Only a writer without its rules asks for a second file under its ID. The store
                    // refuses, which is `Fail`.
                    return None;
                }
                match (&action, happening == Happening::Succeed) {
                    // The writer does not look at the result of an abort.
                    (Action::Abort, _) => Event::Aborted,
                    (_, false) => Event::Failed,
                    (Action::Open, true) => Event::Opened,
                    (Action::Put(_), true) => {
                        next.closed = true;
                        Event::Stored
                    }
                    (_, true) => {
                        next.events.push(StoreEvent::CompleteConfirmed);
                        next.closed = true;
                        Event::Stored
                    }
                }
            }
        };
        self.step(&mut next, event);
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(NEVER_SHORT, |_, state: &State| {
                never_visible_short(state.visible().as_deref(), &state.written)
            }),
            Property::always(IN_ORDER, |_, state: &State| {
                visible_in_order(state.visible().as_deref(), &state.written)
            }),
            Property::always(NOT_AFTER_FAILURE, |_, state: &State| {
                nothing_completed_after_a_failed_part(&state.events)
            }),
            Property::always(NOT_AFTER_END, |_, state: &State| {
                nothing_asked_after_the_end(&state.events)
            }),
            Property::always(
                "parts in flight stay within the limit",
                |world: &World, state: &State| {
                    state.in_flight().count() <= world.max_in_flight
                        || state.events.contains(&StoreEvent::AbortAsked)
                },
            ),
            Property::always("a confirmed file is visible", |_, state: &State| {
                !state.closed || state.visible().is_some()
            }),
            Property::sometimes("a small file is put", |_, state: &State| {
                state.closed && state.parts.is_empty()
            }),
            Property::sometimes("a file of four parts is completed", |_, state: &State| {
                state.closed && state.parts.len() == 4
            }),
            Property::sometimes("a file is visible and not confirmed", |_, state: &State| {
                !state.closed && state.visible().is_some()
            }),
            Property::sometimes("a failed part leads to an abort", |_, state: &State| {
                state
                    .events
                    .ends_with(&[StoreEvent::PartFailed, StoreEvent::AbortAsked])
            }),
            Property::sometimes("the limit is reached", |world: &World, state: &State| {
                state.in_flight().count() == world.max_in_flight
            }),
            Property::sometimes("a call follows a cancelled one", |_, state: &State| {
                state.cancelled && state.events.last() == Some(&StoreEvent::AbortAsked)
            }),
        ]
    }
}

const NEVER_SHORT: &str = "a file is never visible with fewer bytes than were written";
const IN_ORDER: &str = "a completed file is the chunks in the order they were written";
const NOT_AFTER_FAILURE: &str = "nothing is completed after a failed part";
const NOT_AFTER_END: &str = "no call follows a completion or an abort";

#[test]
fn upload_with_every_order_of_events_keeps_the_invariants() {
    //* Given
    let world = World::new(None);
    let bounds = format!("{world:?}");

    //* When
    let checker = world.checker().spawn_bfs().join();

    //* Then
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker.assert_properties();
}

/// A way to break `invariant` when `rule` is taken away, if there is one.
fn counterexample(rule: Rule, invariant: &'static str) -> Option<Vec<Happening>> {
    let checker = World::new(Some(rule))
        .checker()
        .finish_when(HasDiscoveries::AnyOf(BTreeSet::from([invariant])))
        .spawn_bfs()
        .join();
    let trace = checker.discovery(invariant)?.into_actions();
    println!("without {rule:?}, not \"{invariant}\": {trace:?}");
    Some(trace)
}

#[test]
fn counterexample_without_failed_part_rule_for_completion_is_found() {
    //* Given
    let rule = Rule::FailedPartEndsTheUpload;

    //* When
    let trace = counterexample(rule, NOT_AFTER_FAILURE);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn counterexample_without_failed_part_rule_for_size_is_found() {
    //* Given
    let rule = Rule::FailedPartEndsTheUpload;

    //* When
    let trace = counterexample(rule, NEVER_SHORT);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn counterexample_without_cancelled_call_rule_for_size_is_found() {
    //* Given
    let rule = Rule::CancelledCallEndsTheUpload;

    //* When
    let trace = counterexample(rule, NEVER_SHORT);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn counterexample_without_cancelled_call_rule_for_order_is_found() {
    //* Given
    let rule = Rule::CancelledCallEndsTheUpload;

    //* When
    let trace = counterexample(rule, IN_ORDER);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn counterexample_without_final_end_for_silence_is_found() {
    //* Given
    let rule = Rule::EndIsFinal;

    //* When
    let trace = counterexample(rule, NOT_AFTER_END);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}
