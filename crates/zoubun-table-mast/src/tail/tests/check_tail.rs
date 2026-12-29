//! Model check of the tail: its protocol through every order of chain changes, answers and
//! abandoned polls, within the bounds of [`World`].

use std::collections::BTreeSet;

use stateright::{
    Checker as _,
    HasDiscoveries,
    Model,
    Property,
};

use crate::tail::{
    Action,
    BlockHash,
    BlockId,
    BlockNumber,
    Event,
    Tail,
    invariants::{
        content_is_canonical,
        forgotten_is_final,
    },
    model::FakeChain,
};

const FIRST: BlockNumber = BlockNumber::new(1);

/// The bounds of the check, and the rule that is missing from it, if any.
#[derive(Debug, Clone)]
struct World {
    /// The most blocks the chain has at once, and the labels that a block can have.
    height: usize,
    labels: u8,
    without: Option<Rule>,
}

/// A rule of the protocol, or a promise of the chain, that the world can take away, to show that a
/// property needs it.
///
/// The code under check is never changed. The world hides from it the fact that the rule acts on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rule {
    /// What was delivered is compared with the chain before it is forgotten.
    CompareBeforeForgetting,
    /// A block is delivered only on top of its parent.
    ParentIsDelivered,
    /// The chain never replaces a final block. This one is the chain's to keep, not the tail's.
    FinalBlocksStay,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct State {
    chain: FakeChain<()>,
    tail: Tail<()>,
    /// What the tail asked for last, or how its last poll ended.
    last: Option<Action<()>>,
    /// What was delivered and not retracted.
    held: Vec<BlockId>,
    /// The chain as it was at the answer that a boundary rests on: the last comparison, or the block
    /// that is appended. Empty between two polls.
    compared: Vec<BlockId>,
    /// The last poll ended because the chain had changed after the comparison.
    overtaken: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Happening {
    Mine(u8),
    Truncate(BlockNumber),
    Finalize(BlockNumber),
    /// The caller polls. If a poll is under way, it was dropped or one of its requests failed.
    Poll,
    /// The chain answers what the tail asked.
    Answer,
}

impl State {
    /// A chain without a block, and a tail that has read nothing.
    fn new() -> Self {
        Self {
            chain: FakeChain::new(FIRST),
            tail: Tail::new(FIRST),
            last: None,
            held: Vec::new(),
            compared: Vec::new(),
            overtaken: false,
        }
    }

    fn canonical(&self) -> Vec<BlockId> {
        self.chain.blocks().iter().map(|block| block.id).collect()
    }

    /// The chain's answer to what the tail asked, if it asked something.
    fn answer(&self, without: Option<Rule>) -> Option<Event<()>> {
        match self.last.as_ref()? {
            Action::AskFinalized => Some(Event::Finalized(self.chain.finalized())),
            Action::AskHash(number) => {
                let hash = self.chain.hash(*number);
                Some(Event::Hash(match without {
                    Some(Rule::CompareBeforeForgetting) => self.held_hash(*number),
                    _ => hash,
                }))
            }
            Action::AskBlock(number) => {
                let mut block = self.chain.block(*number);
                if without == Some(Rule::ParentIsDelivered)
                    && let Some(block) = &mut block
                    && let Some(before) = number.get().checked_sub(1)
                    && let Some(hash) = self.held_hash(BlockNumber::new(before))
                {
                    block.parent = hash;
                }
                Some(Event::Block(block))
            }
            Action::Deliver(_) | Action::Wait | Action::End(_) => None,
        }
    }

    fn held_hash(&self, number: BlockNumber) -> Option<BlockHash> {
        let mut held = self.held.iter();
        held.find(|block| block.number == number)
            .map(|block| block.hash)
    }

    /// Feeds one event to the production code and carries out a delivery.
    fn step(&mut self, event: Event<()>) {
        let has_block = matches!(event, Event::Block(Some(_)));
        if !matches!(event, Event::Block(None)) {
            self.compared = self.canonical();
        }
        let action = self.tail.step(event);
        if let Action::Deliver(delivery) = &action {
            for block in &delivery.retracted {
                assert_eq!(
                    self.held.pop(),
                    Some(block.id),
                    "the newest should go first"
                );
            }
            if let Some(block) = &delivery.appended {
                self.held.push(block.id);
            }
        }
        self.overtaken = has_block && action == Action::Wait;
        self.last = Some(action);
    }

    /// One whole poll, while the chain stands still.
    fn poll(&mut self) {
        self.step(Event::Poll);
        while let Some(answer) = self.answer(None) {
            self.step(answer);
        }
    }

    /// Forgets how the last poll ended, so that states that differ in nothing else are one.
    fn leave_the_boundary(&mut self) {
        if !self.is_polling() {
            self.last = None;
            self.compared.clear();
            self.overtaken = false;
        }
    }

    fn is_polling(&self) -> bool {
        self.answer(None).is_some()
    }

    /// Whether the last poll ended in a boundary that is not true of the chain.
    fn is_wrong(&self) -> bool {
        let Some(Action::Deliver(delivery)) = &self.last else {
            return false;
        };
        !content_is_canonical(&self.held, &self.compared, FIRST, delivery.next)
    }

    /// Whether the tail can still withdraw every delivered block that the chain can replace.
    fn forgot_only_final(&self) -> bool {
        let forgotten = self.held.len() - self.tail.revisable();
        forgotten_is_final(
            &self.held[..forgotten],
            &self.canonical(),
            self.chain.finalized(),
        )
    }

    /// Whether polls alone bring the tail to the end of the chain, once the chain stands still.
    fn catches_up(&self) -> bool {
        let mut state = self.clone();
        // One poll per block, one that retracts, and one that finds nothing more.
        for _ in 0..self.chain.blocks().len() + 2 {
            state.poll();
            match state.last {
                Some(Action::Deliver(_)) => {}
                Some(Action::Wait) => return state.held == state.canonical(),
                _ => return false,
            }
        }
        false
    }
}

impl Model for World {
    type State = State;
    type Action = Happening;

    fn init_states(&self) -> Vec<State> {
        vec![State::new()]
    }

    fn actions(&self, state: &State, happenings: &mut Vec<Happening>) {
        let blocks = state.chain.blocks();
        if blocks.len() < self.height {
            happenings.extend((1..=self.labels).map(Happening::Mine));
        }
        for number in blocks.iter().map(|block| block.id.number) {
            let is_final = Some(number) <= state.chain.finalized();
            if !is_final || self.without == Some(Rule::FinalBlocksStay) {
                happenings.push(Happening::Truncate(number));
            }
            if !is_final {
                happenings.push(Happening::Finalize(number));
            }
        }
        happenings.push(Happening::Poll);
        if state.is_polling() {
            happenings.push(Happening::Answer);
        }
    }

    fn next_state(&self, last: &State, happening: Happening) -> Option<State> {
        let mut next = last.clone();
        next.leave_the_boundary();
        match happening {
            Happening::Mine(label) => {
                next.chain.mine(label, ());
            }
            Happening::Truncate(from) if self.without == Some(Rule::FinalBlocksStay) => {
                next.chain.truncate_final(from);
            }
            Happening::Truncate(from) => next.chain.truncate(from),
            Happening::Finalize(number) => next.chain.finalize(number),
            Happening::Poll => next.step(Event::Poll),
            Happening::Answer => next.step(last.answer(self.without)?),
        }
        Some(next)
    }

    fn properties(&self) -> Vec<Property<Self>> {
        vec![
            Property::always(CANONICAL, |_, state: &State| !state.is_wrong()),
            Property::always(GOES_ON, |_, state: &State| {
                !matches!(state.last, Some(Action::End(_)))
            }),
            Property::always(FORGETS_FINAL, |_, state: &State| state.forgot_only_final()),
            Property::always(CATCHES_UP, |world: &World, state: &State| {
                world.without.is_some() || state.catches_up()
            }),
            Property::sometimes("a block is replaced by a final one", |_, state: &State| {
                match &state.last {
                    Some(Action::Deliver(delivery)) => {
                        let appended = delivery.appended.as_ref();
                        !delivery.retracted.is_empty()
                            && appended.is_some_and(|block| {
                                Some(block.id.number) <= state.chain.finalized()
                            })
                    }
                    _ => false,
                }
            }),
            Property::sometimes(
                "two blocks are retracted at once",
                |_, state: &State| matches!(&state.last, Some(Action::Deliver(d)) if d.retracted.len() == 2),
            ),
            Property::sometimes(
                "a poll only retracts",
                |_, state: &State| matches!(&state.last, Some(Action::Deliver(d)) if d.appended.is_none()),
            ),
            Property::sometimes("the chain changes under a poll", |_, state: &State| {
                state.overtaken
            }),
            Property::sometimes("every delivered block is final", |_, state: &State| {
                state.held.len() == 2 && state.tail.revisable() == 0
            }),
        ]
    }
}

const CANONICAL: &str = "what is held at a boundary is the content of the chain";
const GOES_ON: &str = "a chain that keeps its final blocks never ends the read";
const FORGETS_FINAL: &str = "every forgotten block is final and canonical";
const CATCHES_UP: &str = "the tail reaches the end of a chain that stands still";

#[test]
fn step_with_every_order_of_events_keeps_the_invariants() {
    //* Given
    let world = World {
        height: 3,
        labels: 2,
        without: None,
    };
    let bounds = format!("{world:?}");

    //* When
    let checker = world.checker().spawn_bfs().join();

    //* Then
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker.assert_properties();
}

#[test]
#[ignore = "large bound"]
fn step_with_every_order_of_events_on_longer_chain_keeps_the_invariants() {
    //* Given
    let world = World {
        height: 4,
        labels: 2,
        without: None,
    };
    let bounds = format!("{world:?}");

    //* When
    let checker = world.checker().threads(8).spawn_bfs().join();

    //* Then
    println!("{bounds}: {} unique states", checker.unique_state_count());
    checker.assert_properties();
}

/// A way to break `invariant` when `rule` is taken away, if there is one.
fn counterexample(rule: Rule, invariant: &'static str) -> Option<Vec<Happening>> {
    let world = World {
        height: 3,
        labels: 2,
        without: Some(rule),
    };
    let checker = world
        .checker()
        .finish_when(HasDiscoveries::AnyOf(BTreeSet::from([invariant])))
        .spawn_bfs()
        .join();
    let trace = checker.discovery(invariant)?.into_actions();
    println!("without {rule:?}, not \"{invariant}\": {trace:?}");
    Some(trace)
}

#[test]
fn counterexample_without_comparison_for_going_on_is_found() {
    //* Given
    let rule = Rule::CompareBeforeForgetting;

    //* When
    let trace = counterexample(rule, GOES_ON);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn counterexample_without_parent_rule_for_content_is_found() {
    //* Given
    let rule = Rule::ParentIsDelivered;

    //* When
    let trace = counterexample(rule, CANONICAL);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn counterexample_without_finality_for_forgetting_is_found() {
    //* Given
    let rule = Rule::FinalBlocksStay;

    //* When
    let trace = counterexample(rule, FORGETS_FINAL);

    //* Then
    assert!(trace.is_some(), "the invariant should need the rule");
}

#[test]
fn step_with_block_replaced_after_comparison_delivers_nothing() {
    //* Given
    let mut state = State::new();
    let replaced = state.chain.mine(1, ());
    state.poll();
    state.step(Event::Poll);
    for question in ["the finalized number", "the hash of the delivered block"] {
        let answer = state.answer(None).expect(question);
        state.step(answer);
    }
    state.chain.truncate(FIRST);
    let replacement = state.chain.mine(2, ());
    let successor = state.chain.mine(2, ());
    state.chain.finalize(successor.number);
    let answer = state.answer(None).expect("the next block");

    //* When
    state.step(answer);

    //* Then
    assert_eq!(state.last, Some(Action::Wait), "the block does not fit");
    assert_eq!(state.held, [replaced], "nothing should be withdrawn yet");
    state.poll();
    assert_eq!(
        state.held,
        [replacement],
        "the next poll should compare again"
    );
}

/// A tail that has delivered and forgotten the only block, which was final, and a chain that then
/// replaced it. Returns the forgotten block too.
fn forgotten_block_replaced() -> (State, BlockId) {
    let mut state = State::new();
    let forgotten = state.chain.mine(1, ());
    state.chain.finalize(FIRST);
    state.poll();
    state.poll();
    assert_eq!(state.tail.revisable(), 0, "the block should be forgotten");
    state.chain.truncate_final(FIRST);
    state.chain.mine(2, ());
    assert!(
        !state.forgot_only_final(),
        "the chain broke its promise, and nothing tells the tail yet"
    );
    (state, forgotten)
}

#[test]
fn step_with_final_block_replaced_and_no_successor_keeps_waiting() {
    //* Given
    let (mut state, forgotten) = forgotten_block_replaced();
    state.poll();
    assert_eq!(state.last, Some(Action::Wait), "there is no block to read");

    //* When
    state.poll();

    //* Then
    assert_eq!(state.last, Some(Action::Wait), "there is still none");
    assert_eq!(state.held, [forgotten], "the replaced block should stay");
}

#[test]
fn step_with_later_successor_of_replaced_final_block_ends_the_read() {
    //* Given
    let (mut state, forgotten) = forgotten_block_replaced();
    state.poll();
    let successor = state.chain.mine(2, ());

    //* When
    state.poll();

    //* Then
    assert!(
        matches!(
            state.last,
            Some(Action::End(gap)) if gap.settled == forgotten && gap.position == successor.number
        ),
        "the read should end at the successor: {:?}",
        state.last
    );
    assert_eq!(
        state.held,
        [forgotten],
        "nothing should be delivered on top"
    );
}

/// Records what the tail does today, which is not what [`crate::tail`] promises: a boundary that the
/// tail cannot establish should end the read. It takes a chain that has replaced a final block.
#[test]
fn step_with_shorter_chain_after_final_block_replaced_delivers_false_boundary() {
    //* Given
    let mut state = State::new();
    let forgotten = state.chain.mine(1, ());
    state.chain.finalize(FIRST);
    let revisable = state.chain.mine(1, ());
    state.poll();
    state.poll();
    assert_eq!(state.held, [forgotten, revisable], "both are delivered");
    state.chain.truncate_final(FIRST);
    state.chain.mine(2, ());

    //* When
    state.poll();

    //* Then
    assert!(
        matches!(
            &state.last,
            Some(Action::Deliver(delivery))
                if delivery.appended.is_none() && delivery.next == revisable.number
        ),
        "only the second block should be withdrawn: {:?}",
        state.last
    );
    assert_eq!(state.held, [forgotten], "the replaced block should stay");
    assert!(state.is_wrong(), "the boundary is not true of the chain");
    state.poll();
    assert_eq!(state.last, Some(Action::Wait), "the read should go on");
}
