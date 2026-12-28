//! The readers of one ring, each at its own pace.

use rand::{
    RngExt as _,
    rngs::ChaCha8Rng,
};
use zoubun_diff::ring::{
    BrokenLinks,
    Item,
    Reader,
};

use super::{
    Reached,
    follower::Follower,
    task::Task,
    tree::{
        Id,
        SlotLink,
        Tree,
    },
};

type Given = Option<Result<Option<Item<SlotLink>>, BrokenLinks>>;

/// The situations of readers.
pub const SCENARIOS: [&str; 6] = [
    "a reader drops a wait",
    "a reader is given a block that others know as replaced",
    "a reader leaves",
    "a returned block is inserted again",
    "a block without rows is taken back",
    "a reader takes back two blocks or more in one step",
];

enum State {
    Idle(Reader<SlotLink>),
    Waiting(Task<(Reader<SlotLink>, Given)>),
    /// The stream ended.
    Ended,
    /// The reader was dropped.
    Left,
}

struct Seat {
    state: State,
    paused: bool,
    follower: Follower,
    /// Blocks taken back since the last insertion.
    taken_back: usize,
}

/// All readers, and what they were given.
pub struct Audience {
    seats: Vec<Seat>,
    pub events: Vec<String>,
    pub reached: Reached,
}

impl Audience {
    pub fn new(readers: Vec<Reader<SlotLink>>, with_root: bool) -> Self {
        let seats = readers.into_iter().map(|reader| Seat {
            state: State::Idle(reader),
            paused: false,
            follower: Follower::new(with_root),
            taken_back: 0,
        });
        Self {
            seats: seats.collect(),
            events: Vec::new(),
            reached: Reached::new(),
        }
    }

    pub fn count(&mut self, scenario: &'static str) {
        *self.reached.entry(scenario).or_default() += 1;
    }

    /// The readers that can go on now.
    pub fn awake(&self) -> Vec<usize> {
        let seats = self.seats.iter().enumerate();
        let awake = seats.filter(|(_, seat)| {
            !seat.paused
                && match &seat.state {
                    State::Idle(_) => true,
                    State::Waiting(task) => task.is_awake(),
                    State::Ended | State::Left => false,
                }
        });
        awake.map(|(index, _)| index).collect()
    }

    /// Whether every reader was dropped.
    pub fn is_empty(&self) -> bool {
        let mut seats = self.seats.iter();
        seats.all(|seat| matches!(seat.state, State::Left))
    }

    /// Whether the stream of every reader that stayed is over.
    pub fn has_ended(&self) -> bool {
        let mut seats = self.seats.iter();
        seats.all(|seat| matches!(seat.state, State::Left | State::Ended))
    }

    /// The readers that were not dropped.
    pub fn staying(&self) -> impl Iterator<Item = &Follower> {
        let seats = self.seats.iter();
        let staying = seats.filter(|seat| !matches!(seat.state, State::Left));
        staying.map(|seat| &seat.follower)
    }

    /// Lets one reader go on.
    pub fn poll(&mut self, index: usize, tree: &Tree) {
        let seat = &mut self.seats[index];
        let mut task = match std::mem::replace(&mut seat.state, State::Left) {
            State::Idle(mut reader) => Task::start(|stop| async move {
                let given = stop.or(reader.next()).await;
                (reader, given)
            }),
            State::Waiting(task) => task,
            State::Ended | State::Left => panic!("only a reader that is there should go on"),
        };
        let Some((reader, given)) = task.poll() else {
            seat.state = State::Waiting(task);
            return;
        };
        seat.state = State::Idle(reader);
        let Some(given) = given else {
            self.events.push(format!("r{index} gave up"));
            return self.count("a reader drops a wait");
        };
        let Some(item) = given.expect("the links of a tree should be sound") else {
            seat.follower.end();
            seat.state = State::Ended;
            return self.events.push(format!("r{index} end"));
        };
        self.take(index, &item, tree);
    }

    fn take(&mut self, index: usize, item: &Item<SlotLink>, tree: &Tree) {
        let seat = &mut self.seats[index];
        let before = seat.follower.log.clone();
        let event = seat.follower.take(item, tree);
        self.events.push(format!("r{index} {event}"));
        let Item::Delta(delta) = item else {
            return;
        };
        let id = delta.link().id;
        if seat.follower.log.len() == before.len() {
            seat.taken_back += 1;
            if seat.taken_back == 2 {
                self.count("a reader takes back two blocks or more in one step");
            }
            if delta.rows().is_none() {
                self.count("a block without rows is taken back");
            }
            return;
        }
        seat.taken_back = 0;
        if before.contains(&id) {
            self.count("a returned block is inserted again");
        }
        let replaced = self.seats.iter().any(|other| {
            let later = other.follower.log.get(before.len() + 1..);
            later.is_some_and(|later| {
                let mut later = later.iter();
                later.any(|later| tree.fork_point(id, *later) != id)
            })
        });
        if replaced {
            self.count("a reader is given a block that others know as replaced");
        }
    }

    /// Makes one reader pause, go on, give up a wait or leave.
    pub fn disturb(&mut self, rng: &mut ChaCha8Rng) {
        let index = rng.random_range(0..self.seats.len());
        let seat = &mut self.seats[index];
        match rng.random_range(0..100) {
            0..40 => seat.paused = true,
            40..75 => seat.paused = false,
            75..99 => {
                if let State::Waiting(task) = &seat.state {
                    task.stop();
                }
            }
            _ => {
                if !matches!(seat.state, State::Left | State::Ended) {
                    seat.state = State::Left;
                    self.events.push(format!("r{index} left"));
                    self.count("a reader leaves");
                }
            }
        }
    }

    pub fn resume_all(&mut self) {
        for seat in &mut self.seats {
            seat.paused = false;
        }
    }

    /// The blocks that the readers were given, which are the same for all, as far as each one got.
    pub fn log(&self) -> Option<&[Id]> {
        let logs = self.staying().map(|follower| follower.log.as_slice());
        let longest = logs.max_by_key(|log| log.len())?;
        for seat in &self.seats {
            let log = &seat.follower.log;
            assert!(longest.starts_with(log) || log.starts_with(longest));
        }
        Some(longest)
    }
}
