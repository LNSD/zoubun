//! Replays traces of `specs/live_tail.qnt` on the real tail.
//!
//! An action of the specification is one change of the chain, a poll, or one answer. The driver
//! answers from the fake chain, only what the tail asked for, and compares every variable of the
//! specification after each step.

use std::collections::BTreeMap;

use anyhow::{
    Context as _,
    ensure,
};
use quint_connect::{
    Config,
    Driver,
    Result,
    State,
    Step,
    quint_run,
    quint_test,
    switch,
};
use serde::Deserialize;
use zoubun_table_mast::tail::{
    Action,
    BlockHash,
    BlockId,
    BlockNumber,
    Event,
    Tail,
    invariants::content_is_canonical,
    model::FakeChain,
};

const FIRST: BlockNumber = BlockNumber::new(1);

#[quint_run(
    spec = "specs/live_tail_test.qnt",
    main = "live_tail_test",
    seed = "4",
    max_samples = 200,
    max_steps = 40
)]
fn tail_with_sampled_traces_matches_the_specification() -> impl Driver {
    Replay::new()
}

macro_rules! replay_fixed_runs {
    ($($name:ident: $run:literal,)+) => {$(
        #[quint_test(
            spec = "specs/live_tail_test.qnt",
            main = "live_tail_test",
            test = $run,
            seed = "4",
            max_samples = 1
        )]
        fn $name() -> impl Driver {
            Replay::new()
        }
    )+};
}

replay_fixed_runs! {
    tail_with_block_replaced_and_finalized_matches_the_specification: "replacedAndFinalizedTest",
    tail_with_block_replaced_under_poll_matches_the_specification: "replacedUnderPollTest",
    tail_with_rapid_finalization_matches_the_specification: "rapidFinalizationTest",
    tail_with_abandoned_poll_matches_the_specification: "abandonedPollTest",
}

/// The real tail on the fake chain.
struct Replay {
    chain: FakeChain<()>,
    /// The labels that lead to each block that ever was in the chain.
    labels: BTreeMap<BlockHash, Vec<i64>>,
    tail: Tail<()>,
    last: Option<Action<()>>,
    held: Vec<BlockId>,
    told: Option<BlockNumber>,
    compared: Vec<BlockId>,
}

impl Driver for Replay {
    type State = Specified;

    fn config() -> Config {
        Config {
            nondet: &["live_tail_test::live_tail::taken"],
            ..Config::default()
        }
    }

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => { *self = Self::new(); },
            mine(number) => self.mine(number)?,
            truncate(number) => self.chain.truncate(block_number(number)),
            finalize(number) => self.chain.finalize(block_number(number)),
            poll => {
                self.told = None;
                self.compared = self.canonical();
                self.deliver(Event::Poll)?;
            },
            answerFinalized => {
                ensure!(self.last == Some(Action::AskFinalized), "asked {:?}", self.last);
                self.told = self.chain.finalized();
                self.compared = self.canonical();
                self.deliver(Event::Finalized(self.told))?;
            },
            answerHash(number) => {
                let number = block_number(number);
                ensure!(self.last == Some(Action::AskHash(number)), "asked {:?}", self.last);
                self.compared = self.canonical();
                self.deliver(Event::Hash(self.chain.hash(number)))?;
            },
            answerBlock(number) => {
                let number = block_number(number);
                ensure!(self.last == Some(Action::AskBlock(number)), "asked {:?}", self.last);
                let block = self.chain.block(number);
                if block.is_some() {
                    self.compared = self.canonical();
                }
                self.deliver(Event::Block(block))?;
            },
        })
    }
}

impl Replay {
    fn new() -> Self {
        Self {
            chain: FakeChain::new(FIRST),
            labels: BTreeMap::new(),
            tail: Tail::new(FIRST),
            last: None,
            held: Vec::new(),
            told: None,
            compared: Vec::new(),
        }
    }

    fn mine(&mut self, label: i64) -> Result {
        let mut labels = self
            .canonical()
            .last()
            .map_or_else(Vec::new, |parent| self.labels_of(*parent));
        labels.push(label);
        let block = self.chain.mine(u8::try_from(label)?, ());
        self.labels.insert(block.hash, labels);
        Ok(())
    }

    /// Feeds one event to the tail and carries out a delivery.
    fn deliver(&mut self, event: Event<()>) -> Result {
        let action = self.tail.step(event);
        if let Action::Deliver(delivery) = &action {
            for block in &delivery.retracted {
                ensure!(
                    self.held.pop() == Some(block.id),
                    "the newest block should go first"
                );
            }
            self.held
                .extend(delivery.appended.iter().map(|block| block.id));
            ensure!(
                content_is_canonical(&self.held, &self.compared, FIRST, delivery.next),
                "the tail holds {:?} at boundary {}",
                self.held,
                delivery.next
            );
        }
        self.last = Some(action);
        Ok(())
    }

    fn canonical(&self) -> Vec<BlockId> {
        self.chain.blocks().iter().map(|block| block.id).collect()
    }

    fn labels_of(&self, block: BlockId) -> Vec<i64> {
        self.labels[&block.hash].clone()
    }
}

/// The variables of the specification. `taken` is not among them: it is the step itself.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Specified {
    #[serde(rename = "live_tail_test::live_tail::chain")]
    chain: Vec<i64>,
    #[serde(rename = "live_tail_test::live_tail::finalized")]
    finalized: i64,
    #[serde(rename = "live_tail_test::live_tail::reader")]
    reader: SpecifiedReader,
    #[serde(rename = "live_tail_test::live_tail::told")]
    told: i64,
    #[serde(rename = "live_tail_test::live_tail::compared")]
    compared: Vec<i64>,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SpecifiedReader {
    held: Vec<Vec<i64>>,
    settled: i64,
    phase: Phase,
}

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Phase {
    Idle,
    AskedFinalized,
    AskedHash(i64),
    AskedBlock(i64),
    Appended,
    Retracted,
    Waiting,
    Ended,
}

impl State<Replay> for Specified {
    fn from_driver(driver: &Replay) -> Result<Self> {
        let labels = |blocks: &[BlockId]| {
            let last = blocks.last();
            last.map_or_else(Vec::new, |last| driver.labels_of(*last))
        };
        let settled = driver.held.len().checked_sub(driver.tail.revisable());
        let phase = match &driver.last {
            None => Phase::Idle,
            Some(Action::AskFinalized) => Phase::AskedFinalized,
            Some(Action::AskHash(number)) => Phase::AskedHash(plain(Some(*number))?),
            Some(Action::AskBlock(number)) => Phase::AskedBlock(plain(Some(*number))?),
            Some(Action::Deliver(delivery)) if delivery.appended.is_some() => Phase::Appended,
            Some(Action::Deliver(_)) => Phase::Retracted,
            Some(Action::Wait) => Phase::Waiting,
            Some(Action::End(_)) => Phase::Ended,
        };
        Ok(Self {
            chain: labels(&driver.canonical()),
            finalized: plain(driver.chain.finalized())?,
            reader: SpecifiedReader {
                held: driver.held.iter().map(|id| driver.labels_of(*id)).collect(),
                settled: i64::try_from(settled.context("more is revisable than is held")?)?,
                phase,
            },
            told: plain(driver.told)?,
            compared: labels(&driver.compared),
        })
    }
}

fn block_number(number: i64) -> BlockNumber {
    BlockNumber::new(u64::try_from(number).expect("the numbers are not negative"))
}

/// How many blocks there are up to this one. The first block has number 1.
fn plain(number: Option<BlockNumber>) -> Result<i64> {
    Ok(number.map_or(Ok(0), |number| i64::try_from(number.get()))?)
}
