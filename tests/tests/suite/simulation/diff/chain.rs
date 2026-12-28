//! A tail that follows a scripted node.

use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
    },
};

use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_diff::{
    chain::{
        Block,
        Finality,
        Head,
        Node,
        NodeError,
        StartAt,
        Tail,
        TailError,
        open,
    },
    ring::{
        Length,
        Options,
    },
};
use zoubun_schema::block::BlockNum;

use super::{
    Run,
    audience::Audience,
    task::{
        Task,
        give_way,
    },
    tree::{
        Id,
        ROOT,
        SlotLink,
        Tree,
        schema,
    },
};

/// Steps of one run, before the chain stands still. One step polls one call once.
const STEPS: usize = 1200;

/// Ticks after the chain stands still. The first can only start over, and an answer that is not
/// complete needs one more.
const LAST_TICKS: usize = 4;

/// The situations of the chain and the tail.
pub const SCENARIOS: [&str; 10] = [
    "the tail waits for a reader",
    "the chain moves during a descent",
    "a descent reads a block of another branch",
    "the chain returns to a branch it left",
    "an answer is from an older view",
    "a replaced position is empty on the new branch",
    "a replacement is beyond the ring",
    "the node does not answer",
    "the last reader leaves",
    "the tail reaches the head",
];

/// What the node can say about finality.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finalizes {
    Never,
    Reports,
    ByDepth(u64),
}

struct State {
    rng: ChaCha8Rng,
    tree: Tree,
    head: Id,
    /// The last block that the chain reports as final. It is never replaced.
    last_final: Id,
    finalizes: Finalizes,
    /// The heads before this one, which an answer can still be from.
    earlier: Vec<Id>,
    /// Out of 1000 answers, those that are from an earlier head.
    lags: u32,
    /// Out of 10 000 requests, those that fail.
    fails: u32,
    /// The highest slot that an answer called final.
    told: u64,
    /// What each answer called final: every block up to a slot, on the branch of a block.
    finals: Vec<(Id, u64)>,
    /// The chain moved, or an answer was old, since the tick began.
    is_disturbed: bool,
    /// The tick reads a branch downward.
    descends: bool,
    failed: bool,
    lagged: usize,
    /// The block of the last answer.
    served: Id,
    /// How often a block of a descent was not the one before the last.
    unlinked: usize,
}

impl State {
    /// The head that the next answer is based on.
    fn view(&mut self) -> Id {
        if !self.earlier.is_empty() && self.rng.random_ratio(self.lags, 1000) {
            self.is_disturbed = true;
            self.lagged += 1;
            return self.earlier[self.rng.random_range(0..self.earlier.len())];
        }
        self.head
    }

    fn request(&mut self) -> Result<Id, NodeError> {
        if self.rng.random_ratio(self.fails, 10_000) {
            self.failed = true;
            return Err(NodeError::new(std::io::Error::other("the node is down")));
        }
        Ok(self.view())
    }

    fn block(&self, id: Id) -> Block<SlotLink> {
        Block {
            link: self.tree.link(id).clone(),
            rows: self.tree.rows(id).cloned(),
        }
    }
}

#[derive(Clone)]
struct ScriptedNode(Arc<Mutex<State>>);

impl ScriptedNode {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("no one should panic with the script")
    }

    /// Lets others go first, as often as the seed says.
    async fn travel(&self) {
        let times = self.state().rng.random_range(0..4);
        give_way(times).await;
    }
}

impl Node for ScriptedNode {
    type Link = SlotLink;

    async fn head(&self) -> Result<Head<SlotLink>, NodeError> {
        self.travel().await;
        let view = self.state().request();
        let answer = view.map(|head| {
            let mut state = self.state();
            let link = state.tree.link(head).clone();
            let finality = match state.finalizes {
                Finalizes::Never => None,
                Finalizes::Reports => {
                    // An older view can have an older final block.
                    let last = state.tree.fork_point(head, state.last_final);
                    Some(Finality::Reported(state.tree.link(last).clone()))
                }
                Finalizes::ByDepth(depth) => Some(Finality::Assumed(BlockNum::new(
                    link.slot.saturating_sub(depth),
                ))),
            };
            let last = match &finality {
                None => None,
                Some(Finality::Reported(last)) => Some((last.id, last.slot)),
                Some(Finality::Assumed(up_to)) => Some((head, up_to.get())),
            };
            state.told = state.told.max(last.map_or(0, |(_, up_to)| up_to));
            state.finals.extend(last);
            Head { link, finality }
        });
        self.travel().await;
        answer
    }

    async fn block(&self, at: BlockNum) -> Result<Option<Block<SlotLink>>, NodeError> {
        self.travel().await;
        let view = self.state().request();
        let answer = view.map(|head| {
            let mut state = self.state();
            let mut branch = state.tree.branch(head).into_iter();
            let found = branch.find(|id| state.tree.link(*id).slot == at.get());
            let found = found.inspect(|id| state.served = *id);
            found.map(|id| state.block(id))
        });
        self.travel().await;
        answer
    }

    async fn block_below(
        &self,
        below: BlockNum,
        above: BlockNum,
    ) -> Result<Option<Block<SlotLink>>, NodeError> {
        self.state().descends = true;
        self.travel().await;
        let view = self.state().request();
        let answer = view.map(|head| {
            let mut state = self.state();
            let between = above.get() + 1..below.get();
            let mut branch = state.tree.branch(head).into_iter().rev();
            let found = branch.find(|id| between.contains(&state.tree.link(*id).slot));
            if let Some(id) = found {
                let is_unlinked = state.tree.parent(state.served) != found;
                state.unlinked += usize::from(is_unlinked);
                state.served = id;
            }
            found.map(|id| state.block(id))
        });
        self.travel().await;
        answer
    }
}

type Ticked = Result<Tail<ScriptedNode>, TailError<Id>>;

enum Follows {
    Idle(Tail<ScriptedNode>),
    Ticking(Task<Ticked>),
    Ended(TailError<Id>),
}

struct World {
    rng: ChaCha8Rng,
    node: ScriptedNode,
    audience: Audience,
    length: usize,
    /// `None` only while a step changes it.
    tail: Option<Follows>,
}

pub fn run(seed: u64) -> Run {
    let mut world = World::new(seed);
    for _ in 0..STEPS {
        world.step();
    }
    world.finish();
    Run {
        events: world.audience.events,
        reached: world.audience.reached,
    }
}

impl World {
    fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let tree = Tree::new(&mut rng);
        let finalizes = match rng.random_range(0..3) {
            0 => Finalizes::Never,
            1 => Finalizes::Reports,
            _ => Finalizes::ByDepth(rng.random_range(5..12)),
        };
        let state = State {
            tree,
            head: ROOT,
            last_final: ROOT,
            finalizes,
            earlier: Vec::new(),
            lags: if rng.random_ratio(1, 4) { 30 } else { 0 },
            fails: if rng.random_ratio(1, 8) { 20 } else { 0 },
            told: 0,
            finals: Vec::new(),
            is_disturbed: false,
            descends: false,
            failed: false,
            lagged: 0,
            served: ROOT,
            unlinked: 0,
            rng: ChaCha8Rng::seed_from_u64(rng.random()),
        };
        let node = ScriptedNode(Arc::new(Mutex::new(state)));
        let length = rng.random_range(2..14);
        let options = Options {
            length: Length::try_from(length).expect("the length should be 2 or more"),
            schema: schema(),
            readers: NonZeroUsize::new(rng.random_range(1..4)).expect("it should not be 0"),
        };
        let mut world = Self {
            audience: Audience::new(Vec::new(), false),
            length,
            tail: None,
            node,
            rng,
        };
        // The start is final once a depth of blocks is on it.
        for _ in 0..12 {
            world.grow();
        }
        let start = BlockNum::new(world.node.state().tree.link(ROOT).slot);
        let is_fresh = world.rng.random();
        let start = if is_fresh {
            StartAt::Fresh(start)
        } else {
            StartAt::Resumed {
                position: start,
                identity: ROOT,
            }
        };
        let node = world.node.clone();
        let fails = std::mem::take(&mut world.node.state().fails);
        let lags = std::mem::take(&mut world.node.state().lags);
        let mut opening = Task::start(|_| async move { open(node, &options, start).await });
        let opened = loop {
            if let Some(opened) = opening.poll() {
                break opened;
            }
        };
        let (tail, readers) = opened.expect("the start should be final");
        world.node.state().fails = fails;
        world.node.state().lags = lags;
        world.audience = Audience::new(readers, is_fresh);
        world.tail = Some(Follows::Idle(tail));
        world
    }

    fn step(&mut self) {
        match self.rng.random_range(0..1000) {
            0..30 => self.audience.disturb(&mut self.rng),
            30..60 => self.grow(),
            60..75 => self.fork(),
            75..95 => self.finalize(),
            95..500 => self.go_on(),
            _ => {
                let awake = self.audience.awake();
                if !awake.is_empty() {
                    let index = awake[self.rng.random_range(0..awake.len())];
                    self.poll_reader(index);
                }
            }
        }
    }

    fn poll_reader(&mut self, index: usize) {
        self.audience.poll(index, &self.node.state().tree);
    }

    /// Moves the head, which is seen in the middle of a tick.
    fn move_to(&mut self, head: Id) {
        let mut state = self.node.state();
        let before = std::mem::replace(&mut state.head, head);
        state.earlier.push(before);
        if state.earlier.len() > 3 {
            state.earlier.remove(0);
        }
        let is_replaced = state.tree.fork_point(before, head) != before;
        state.is_disturbed |= is_replaced;
        if is_replaced && state.descends && matches!(self.tail, Some(Follows::Ticking(_))) {
            self.audience.count("the chain moves during a descent");
        }
        self.audience.events.push(format!("n head {head}"));
    }

    fn grow(&mut self) {
        let head = {
            let mut state = self.node.state();
            let head = state.head;
            state.tree.grow(head, &mut self.rng)
        };
        self.move_to(head);
    }

    /// Replaces the end of the chain, by new blocks or by a branch that was there before.
    fn fork(&mut self) {
        let mut state = self.node.state();
        let revisable = state.tree.branch(state.head);
        let last = revisable.iter().position(|id| *id == state.last_final);
        let revisable = &revisable[last.expect("the final block should stay")..];
        // Mostly shallow. One in 64 is as deep as it can be.
        let deepest = revisable.len() - 1;
        if deepest == 0 {
            return;
        }
        let depth = if self.rng.random_ratio(1, 64) {
            deepest
        } else {
            self.rng.random_range(1..=deepest.min(4))
        };
        let parent = revisable[deepest - depth];
        let replaced = revisable[deepest - depth + 1];
        let known = state.tree.children(parent);
        let known = known.into_iter().filter(|id| *id != replaced);
        let known = known.collect::<Vec<_>>();
        let mut head = if !known.is_empty() && self.rng.random_ratio(1, 3) {
            self.audience.count("the chain returns to a branch it left");
            known[self.rng.random_range(0..known.len())]
        } else {
            state.tree.grow(parent, &mut self.rng)
        };
        for _ in 1..self.rng.random_range(1..=depth + 1) {
            let known = state.tree.children(head);
            head = match known.last() {
                Some(known) => *known,
                None => state.tree.grow(head, &mut self.rng),
            };
        }
        let slots = |branch: Vec<Id>| {
            let slots = branch.into_iter().map(|id| state.tree.link(id).slot);
            slots.collect::<Vec<_>>()
        };
        let (old, new) = (
            slots(state.tree.branch(state.head)),
            slots(state.tree.branch(head)),
        );
        let end = new.last().copied().unwrap_or_default();
        if old.iter().any(|slot| *slot < end && !new.contains(slot)) {
            self.audience
                .count("a replaced position is empty on the new branch");
        }
        drop(state);
        self.move_to(head);
    }

    /// Makes a block final, often one that was just replaced into the chain.
    fn finalize(&mut self) {
        let mut state = self.node.state();
        if state.finalizes != Finalizes::Reports {
            return;
        }
        let branch = state.tree.branch(state.head);
        let last = branch.iter().position(|id| *id == state.last_final);
        let last = last.expect("the final block should stay");
        let next = self.rng.random_range(last..branch.len());
        state.last_final = branch[self.rng.random_range(last..=next)];
        let event = format!("n final {}", state.last_final);
        drop(state);
        self.audience.events.push(event);
    }

    /// Whether the tail can go on now.
    fn is_awake(&self) -> bool {
        match &self.tail {
            Some(Follows::Idle(_)) => true,
            Some(Follows::Ticking(task)) => task.is_awake(),
            Some(Follows::Ended(_)) | None => false,
        }
    }

    /// Starts a tick, or lets the running one go on.
    fn go_on(&mut self) {
        if !self.is_awake() {
            return;
        }
        let mut task = match self.tail.take() {
            Some(Follows::Ticking(task)) => task,
            Some(Follows::Idle(tail)) => {
                let mut state = self.node.state();
                state.is_disturbed = false;
                state.descends = false;
                self.audience.events.push("t tick".to_owned());
                Task::start(|_| tail.tick())
            }
            Some(Follows::Ended(_)) | None => panic!("only a tail that is there should go on"),
        };
        let Some(ticked) = task.poll() else {
            if !task.is_awake() {
                self.audience.count("the tail waits for a reader");
            }
            self.tail = Some(Follows::Ticking(task));
            return;
        };
        let event = match &ticked {
            Ok(_) => "t done".to_owned(),
            Err(err) => format!("t {err:?}"),
        };
        self.audience.events.push(event);
        self.tail = Some(match ticked {
            Ok(tail) => Follows::Idle(tail),
            Err(err) => Follows::Ended(err),
        });
    }

    /// Lets the chain stand still and everyone go on until nothing is left to do.
    fn finish(&mut self) {
        self.audience.resume_all();
        {
            let mut state = self.node.state();
            state.lags = 0;
            state.fails = 0;
        }
        // A head below the last released block looks like a node that is behind. The tail ignores it.
        while !self.is_ahead() {
            self.grow();
        }
        for _ in 0..LAST_TICKS {
            self.run_until_asleep();
            let is_stuck = matches!(self.tail, Some(Follows::Ticking(_)));
            assert!(!is_stuck, "the tail should not be stuck");
            self.go_on();
        }
        self.run_until_asleep();

        let log = self.audience.log().unwrap_or_default().to_vec();
        match self.tail.take() {
            Some(Follows::Idle(tail)) => {
                assert!(
                    !self.audience.is_empty(),
                    "a tail should not follow for nobody"
                );
                let head = self.node.state().head;
                for reader in self.audience.staying() {
                    assert_eq!(reader.log, log, "every reader should be given the same");
                    assert_eq!(reader.tip(), head, "every reader should reach the head");
                }
                self.audience.count("the tail reaches the head");
                drop(tail);
            }
            Some(Follows::Ended(err)) => self.check_end(&log, &err),
            Some(Follows::Ticking(_)) | None => panic!("the tail should not be stuck"),
        }
        self.run_until_asleep();
        assert!(self.audience.has_ended(), "each stream should end");
        let (lagged, unlinked) = {
            let state = self.node.state();
            (state.lagged, state.unlinked)
        };
        for _ in 0..lagged {
            self.audience.count("an answer is from an older view");
        }
        for _ in 0..unlinked {
            self.audience
                .count("a descent reads a block of another branch");
        }
    }

    /// Whether the head is above every other block, so above all that the tail can know.
    fn is_ahead(&self) -> bool {
        let state = self.node.state();
        let highest = state.tree.highest_slot();
        let head = state.tree.link(state.head);
        head.slot == highest && state.told < highest
    }

    /// Checks that the script has the reason for which the tail ended.
    fn check_end(&mut self, log: &[Id], err: &TailError<Id>) {
        let state = self.node.state();
        match err {
            TailError::Head(_) | TailError::Block(_) => {
                assert!(state.failed, "the node should have failed: {err:?}");
                self.audience.count("the node does not answer");
            }
            TailError::NoReaders(_) => {
                assert!(self.audience.is_empty(), "a reader should still be there");
                self.audience.count("the last reader leaves");
            }
            TailError::InvalidBlock { .. } => {
                assert!(state.is_disturbed, "every block should be linked: {err:?}");
            }
            TailError::ForkBeyondRing { pointer, length } => {
                assert_eq!(*length, self.length);
                if !state.is_disturbed {
                    self.audience.count("a replacement is beyond the ring");
                }
                let Some(newest) = log.last() else {
                    return;
                };
                let fork = state.tree.fork_point(*newest, pointer.identity);
                let branch = state.tree.branch(*newest);
                let place = branch.iter().position(|id| *id == fork);
                let place = place.expect("the fork point should be on the branch");
                let is_replaced = |id: &&Id| log.iter().rev().any(|read| read == *id);
                let first = branch.get(place + 1).filter(is_replaced);
                let written = first.and_then(|id| log.iter().rposition(|read| read == id));
                let is_too_old = written.is_some_and(|at| log.len() - at >= self.length);
                // Only a branch that the tail wrote can release its blocks.
                let marks = state.finals.iter().filter(|(id, _)| log.contains(id));
                let mut released = marks.filter_map(|(id, up_to)| {
                    let branch = state.tree.branch(*id).into_iter().rev();
                    let mut old = branch.filter(|id| state.tree.link(*id).slot <= *up_to);
                    old.next()
                });
                let is_final = released.any(|id| branch[place + 1..].contains(&id));
                assert!(
                    is_too_old || is_final || state.is_disturbed || self.audience.is_empty(),
                    "the ring should reach the fork point {fork}: {err:?}"
                );
            }
            TailError::Append(_) | TailError::Replace(_) => {
                panic!("the tail should only write what follows: {err:?}")
            }
        }
    }

    fn run_until_asleep(&mut self) {
        loop {
            let ticks = matches!(self.tail, Some(Follows::Ticking(_))) && self.is_awake();
            let awake = self.audience.awake();
            match self.rng.random_range(0..=awake.len()) {
                0 if ticks => self.go_on(),
                0 if awake.is_empty() => return,
                0 => self.poll_reader(awake[0]),
                index => self.poll_reader(awake[index - 1]),
            }
        }
    }
}
