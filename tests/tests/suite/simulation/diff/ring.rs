//! A writer that drives the ring by itself, with a model of what it stored.

use std::{
    cell::Cell,
    num::NonZeroUsize,
    rc::Rc,
};

use arrow_array::RecordBatch;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_diff::ring::{
    AppendError,
    Length,
    NoReaders,
    Options,
    Released,
    ReplaceError,
    ReplaceRefused,
    Settled,
    Start,
    Writer,
    open,
};

use super::{
    Run,
    audience::Audience,
    task::{
        Stop,
        Task,
    },
    tree::{
        Id,
        ROOT,
        SlotLink,
        Tree,
        schema,
    },
};

/// Steps of one run, before everyone finishes. One step polls one call once.
const STEPS: usize = 600;

/// The situations of the writer.
pub const SCENARIOS: [&str; 8] = [
    "the writer waits for a reader",
    "a waiting append is dropped",
    "a half-written replacement is dropped",
    "a replacement is refused",
    "a block is settled before it is stored",
    "a block is settled during a replacement",
    "the writer leaves during a replacement",
    "the last reader leaves",
];

/// How a call of the writer ended.
enum Outcome {
    Appended,
    Replaced,
    OutOfReach,
    /// The replacement starts before the anchor.
    NotFound,
    NoReaders,
    /// It was told to stop. The replacement was taken already, or not.
    Dropped {
        taken: bool,
    },
}

enum Call {
    Append(Id),
    Replace {
        /// The place of the parent on the branch.
        parent: usize,
        blocks: Vec<Id>,
    },
}

type Running = (Call, Task<(Writer<SlotLink>, Outcome)>);

struct World {
    rng: ChaCha8Rng,
    tree: Tree,
    audience: Audience,
    length: usize,
    /// `None` while a call runs, and after the writer left.
    writer: Option<Writer<SlotLink>>,
    running: Option<Running>,
    /// The live branch, from the start on, each block with its place in `stored`.
    branch: Vec<(Id, usize)>,
    /// Every block the writer stored, or will store to finish a replacement.
    stored: Vec<Id>,
    /// The place on the branch of the last settled block.
    settled: usize,
    /// The newest call to settle, until it takes effect.
    held: Option<Id>,
    /// A replacement was dropped, and nothing has finished it yet.
    unfinished: bool,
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
        let length = rng.random_range(2..7);
        let options = Options {
            length: Length::try_from(length).expect("the length should be 2 or more"),
            schema: schema(),
            readers: NonZeroUsize::new(rng.random_range(1..4)).expect("it should not be 0"),
        };
        let released = Released {
            link: tree.link(ROOT).clone(),
            kind: Settled::Reported,
        };
        let is_fresh = rng.random();
        let start = if is_fresh {
            let rows = tree.rows(ROOT).cloned();
            Start::Fresh { released, rows }
        } else {
            Start::Resumed(released)
        };
        let (writer, readers) = open(&options, start).expect("the rows should fit the ring");
        Self {
            audience: Audience::new(readers, is_fresh),
            length,
            writer: Some(writer),
            running: None,
            branch: vec![(ROOT, 0)],
            stored: if is_fresh { vec![ROOT] } else { Vec::new() },
            settled: 0,
            held: None,
            unfinished: false,
            rng,
            tree,
        }
    }

    fn step(&mut self) {
        match self.rng.random_range(0..100) {
            0..8 => self.audience.disturb(&mut self.rng),
            8..12 => {
                if let Some((_, task)) = &self.running {
                    task.stop();
                }
            }
            12..18 => self.settle(),
            18..55 => self.go_on(),
            _ => {
                let awake = self.audience.awake();
                if !awake.is_empty() {
                    let index = awake[self.rng.random_range(0..awake.len())];
                    self.audience.poll(index, &self.tree);
                }
            }
        }
    }

    /// Starts a call of the writer, or lets the running one go on.
    fn go_on(&mut self) {
        let (call, mut task) = match self.running.take() {
            Some(running) => running,
            None => {
                let Some(writer) = self.writer.take() else {
                    return;
                };
                if self.rng.random_ratio(2, 3) {
                    self.start_append(writer)
                } else {
                    self.start_replace(writer)
                }
            }
        };
        if !task.is_awake() {
            self.running = Some((call, task));
            return;
        }
        match task.poll() {
            None => {
                self.audience.count("the writer waits for a reader");
                self.running = Some((call, task));
            }
            Some((writer, outcome)) => self.note(writer, &call, &outcome),
        }
    }

    fn block(&self, id: Id) -> (SlotLink, Option<RecordBatch>) {
        (self.tree.link(id).clone(), self.tree.rows(id).cloned())
    }

    /// A block after `parent`: a new one, or one that was there before.
    fn next_block(&mut self, parent: Id) -> Id {
        let known = self.tree.children(parent);
        if !known.is_empty() && self.rng.random_ratio(1, 3) {
            return known[self.rng.random_range(0..known.len())];
        }
        self.tree.grow(parent, &mut self.rng)
    }

    fn start_append(&mut self, mut writer: Writer<SlotLink>) -> Running {
        let (newest, _) = self.branch[self.branch.len() - 1];
        let id = self.next_block(newest);
        if self.rng.random_ratio(1, 10) {
            writer.settle(self.tree.link(id).clone(), Settled::Reported);
            self.audience
                .count("a block is settled before it is stored");
            self.held = Some(id);
        }
        let (link, rows) = self.block(id);
        let task = Task::start(|stop| async move {
            let outcome = match stop.or(writer.append(link, rows)).await {
                Some(Ok(())) => Outcome::Appended,
                Some(Err(AppendError::NoReaders(NoReaders))) => Outcome::NoReaders,
                Some(Err(err)) => panic!("the block should be the next one: {err:?}"),
                None => Outcome::Dropped { taken: false },
            };
            (writer, outcome)
        });
        self.audience.events.push(format!("w append {id}"));
        (Call::Append(id), task)
    }

    fn start_replace(&mut self, writer: Writer<SlotLink>) -> Running {
        let depth = self.rng.random_range(1..=self.length + 1);
        let last = self.branch.len() - 1;
        if last == 0 {
            return self.start_append(writer);
        }
        let parent = last.saturating_sub(depth);
        let (mut newest, _) = self.branch[parent];
        let mut blocks = Vec::new();
        for _ in 0..self.rng.random_range(1..5) {
            newest = if blocks.is_empty() {
                // The first one is another than the one it replaces.
                let replaced = self.branch[parent + 1].0;
                let next = self.next_block(newest);
                if next == replaced {
                    self.tree.grow(newest, &mut self.rng)
                } else {
                    next
                }
            } else {
                self.next_block(newest)
            };
            blocks.push(newest);
        }
        self.audience.events.push(format!("w replace {blocks:?}"));
        let entries = blocks.iter().map(|id| self.block(*id)).collect();
        let task = Task::start(|stop| replace(writer, entries, stop));
        (Call::Replace { parent, blocks }, task)
    }

    fn note(&mut self, writer: Writer<SlotLink>, call: &Call, outcome: &Outcome) {
        if matches!(outcome, Outcome::NoReaders) {
            assert!(self.audience.is_empty(), "a reader should still be there");
            self.audience.count("the last reader leaves");
            self.audience.events.push("w no readers".to_owned());
            return;
        }
        // The call finished an earlier replacement first, if it came that far.
        if !matches!(outcome, Outcome::Dropped { taken: false }) {
            self.unfinished = false;
            self.apply_held();
        }
        match (call, outcome) {
            (Call::Append(id), Outcome::Appended) => self.store(&[*id]),
            (Call::Append(id), Outcome::Dropped { .. }) => {
                let newest = writer.live().newest().id;
                assert_ne!(newest, *id, "an append that waits should store nothing");
                self.audience.count("a waiting append is dropped");
            }
            (Call::Append(_), _) => panic!("an append should not end as a replacement"),
            (Call::Replace { .. }, Outcome::Dropped { taken: false }) => {}
            (Call::Replace { parent, blocks }, outcome) => {
                let first_orphan = self.branch[parent + 1].1;
                let is_in_reach = self.stored.len() - first_orphan < self.length;
                let is_allowed = *parent >= self.settled && is_in_reach;
                let is_taken = matches!(outcome, Outcome::Replaced | Outcome::Dropped { .. });
                assert_eq!(
                    is_taken, is_allowed,
                    "only a reachable fork should be taken"
                );
                if is_taken {
                    self.branch.truncate(parent + 1);
                    self.store(blocks);
                } else {
                    self.audience.count("a replacement is refused");
                }
                if matches!(outcome, Outcome::Dropped { .. }) {
                    self.audience.count("a half-written replacement is dropped");
                }
            }
        }
        let (newest, _) = self.branch[self.branch.len() - 1];
        self.unfinished = writer.live().newest().id != newest;
        self.apply_held();
        self.audience.events.push("w done".to_owned());
        self.writer = Some(writer);
    }

    fn store(&mut self, blocks: &[Id]) {
        for id in blocks {
            self.branch.push((*id, self.stored.len()));
            self.stored.push(*id);
        }
    }

    fn apply_held(&mut self) {
        if self.unfinished {
            return;
        }
        let place = self
            .branch
            .iter()
            .position(|(id, _)| Some(*id) == self.held);
        if let Some(place) = place {
            self.settled = self.settled.max(place);
            self.held = None;
        }
    }

    /// Settles a live block, or one that a dropped replacement has still to write.
    fn settle(&mut self) {
        let Some(writer) = &mut self.writer else {
            return;
        };
        if self.settled >= self.branch.len() - 1 {
            return;
        }
        // Often the oldest, so that there is something left to replace.
        let last = self.branch.len() - 1;
        let place = self.rng.random_range(self.settled + 1..=last);
        let place = place.min(self.rng.random_range(self.settled + 1..=last));
        let id = self.branch[place].0;
        writer.settle(self.tree.link(id).clone(), Settled::Reported);
        if self.unfinished {
            self.audience
                .count("a block is settled during a replacement");
        }
        self.held = Some(id);
        self.apply_held();
        self.audience.events.push(format!("w settle {id}"));
    }

    /// Lets everyone go on until nothing is left to do, and compares what they have.
    fn finish(&mut self) {
        self.audience.resume_all();
        let leaves = self.rng.random_ratio(1, 4);
        if leaves {
            // A crash in the middle of whatever the writer does.
            if self.unfinished || matches!(self.running, Some((Call::Replace { .. }, _))) {
                self.audience
                    .count("the writer leaves during a replacement");
            }
            self.running = None;
            self.writer = None;
        }
        self.run_until_asleep();
        assert!(self.running.is_none(), "the writer should not be stuck");
        if let Some(writer) = self.writer.take() {
            // One more append finishes a replacement that was dropped.
            self.running = Some(self.start_append(writer));
            self.run_until_asleep();
            assert!(self.running.is_none(), "the writer should not be stuck");
        }
        self.writer = None;
        self.run_until_asleep();

        let log = self.audience.log().unwrap_or_default();
        if !leaves && !self.audience.is_empty() {
            assert_eq!(log, self.stored, "every stored block should be read");
        }
        for reader in self.audience.staying() {
            assert_eq!(reader.log, log, "every reader should be given the same");
        }
        assert!(self.audience.has_ended(), "each stream should end");
    }

    fn run_until_asleep(&mut self) {
        loop {
            let writes = self.running.as_ref();
            let writes = writes.is_some_and(|(_, task)| task.is_awake());
            let awake = self.audience.awake();
            match self.rng.random_range(0..=awake.len()) {
                0 if writes => self.go_on(),
                0 if awake.is_empty() => return,
                0 => self.audience.poll(awake[0], &self.tree),
                index => self.audience.poll(awake[index - 1], &self.tree),
            }
        }
    }
}

async fn replace(
    mut writer: Writer<SlotLink>,
    blocks: Vec<(SlotLink, Option<RecordBatch>)>,
    stop: Stop,
) -> (Writer<SlotLink>, Outcome) {
    let taken = Rc::new(Cell::new(false));
    let first = blocks[0].0.clone();
    let call = async {
        let parent = match writer.find(&first).await {
            Err(NoReaders) => return Outcome::NoReaders,
            Ok(None) => return Outcome::NotFound,
            Ok(Some(parent)) => parent,
        };
        assert!(!parent.is_newest(), "there should be something to replace");
        // The first poll of the call takes the replacement or refuses it.
        taken.set(true);
        match parent.replace(blocks).await {
            Ok(()) => Outcome::Replaced,
            Err(ReplaceError::Refused(ReplaceRefused::OutOfReach)) => Outcome::OutOfReach,
            Err(ReplaceError::NoReaders(NoReaders)) => Outcome::NoReaders,
            Err(err) => panic!("the blocks should be linked: {err:?}"),
        }
    };
    let outcome = stop.or(call).await;
    let taken = taken.get();
    (writer, outcome.unwrap_or(Outcome::Dropped { taken }))
}
