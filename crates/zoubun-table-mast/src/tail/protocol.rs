//! The protocol of the tail, as a state machine that asks for one thing at a time.
//!
//! A poll decides everything before it changes anything. Until the last answer is in, the only new
//! state is the [`Phase`], so a poll that fails or is dropped halfway loses nothing, and the next
//! one starts over.
//!
//! The order of the questions carries the safety. The finalized number is read *before* the
//! comparison. A delivered block that is found canonical afterwards, at or below that number, is
//! then the final block, and not one that the final block replaced.

use std::collections::VecDeque;

use super::chain::{
    Block,
    BlockHash,
    BlockId,
    BlockNumber,
};

/// The state of one read.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Tail<R> {
    /// The newest delivered block that is final. Its rows are no longer held.
    settled: Option<BlockId>,
    /// The delivered blocks that may still be withdrawn, oldest first, each the parent of the next.
    revisable: VecDeque<Block<R>>,
    /// The next unread position.
    next: BlockNumber,
    phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Phase {
    Idle,
    AwaitFinalized,
    /// Whether the last of the first `keep` revisable blocks is canonical. `keep` is not zero.
    AwaitHash {
        finalized: Option<BlockNumber>,
        keep: usize,
    },
    /// The block after the first `keep` revisable blocks, all of which are canonical.
    AwaitBlock {
        finalized: Option<BlockNumber>,
        keep: usize,
    },
    Ended(Discontinuity),
}

/// What happened to the tail: the caller polls it, or the chain answers.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Event<R> {
    /// Starts a poll, and gives up one that is under way.
    Poll,
    Finalized(Option<BlockNumber>),
    Hash(Option<BlockHash>),
    Block(Option<Block<R>>),
}

/// What the tail wants next. The first three ask the chain, the others end the poll.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Action<R> {
    AskFinalized,
    AskHash(BlockNumber),
    AskBlock(BlockNumber),
    Deliver(Delivery<R>),
    /// There is nothing to deliver now.
    Wait,
    End(Discontinuity),
}

/// The changes of one poll, up to and including a boundary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Delivery<R> {
    /// Blocks delivered earlier that the chain replaced, newest first. Their rows are withdrawn.
    pub retracted: Vec<Block<R>>,
    /// The block that follows what is left.
    pub appended: Option<Block<R>>,
    /// The boundary: every position below this one is closed. It is lower than the last one when
    /// more was retracted than appended.
    pub next: BlockNumber,
}

/// The chain does not continue from a block that was final when it was delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, thiserror::Error)]
#[error(
    "The chain changed below its finalized block: block {position} has parent {parent}, not the \
     delivered block {} with hash {}",
    settled.number,
    settled.hash
)]
pub struct Discontinuity {
    pub position: BlockNumber,
    pub parent: BlockHash,
    pub settled: BlockId,
}

impl<R: Clone> Tail<R> {
    /// A read that delivers the block at `from` first.
    pub fn new(from: BlockNumber) -> Self {
        Self {
            settled: None,
            revisable: VecDeque::new(),
            next: from,
            phase: Phase::Idle,
        }
    }

    /// How many delivered blocks are held because they may still be withdrawn.
    pub fn revisable(&self) -> usize {
        self.revisable.len()
    }

    /// Takes one event and says what the tail wants next.
    ///
    /// An answer to a question that was not asked starts the poll over. Once the read has ended,
    /// every event gets the same [`Action::End`].
    pub fn step(&mut self, event: Event<R>) -> Action<R> {
        // The phase is idle from here on: a branch that sets no other one ends the poll.
        match (std::mem::replace(&mut self.phase, Phase::Idle), event) {
            (Phase::Ended(gap), _) => self.end(gap),
            (Phase::AwaitFinalized, Event::Finalized(finalized)) => {
                self.compare(finalized, self.revisable.len())
            }
            (Phase::AwaitHash { finalized, keep }, Event::Hash(canonical)) => {
                if canonical == self.parent_after(keep) {
                    self.ask_block(finalized, keep)
                } else {
                    self.compare(finalized, keep - 1)
                }
            }
            (Phase::AwaitBlock { finalized, keep }, Event::Block(block)) => {
                self.conclude(finalized, keep, block)
            }
            // Every event by name, so that a new one does not compile until it is handled above.
            (_, Event::Poll | Event::Finalized(_) | Event::Hash(_) | Event::Block(_)) => {
                self.phase = Phase::AwaitFinalized;
                Action::AskFinalized
            }
        }
    }

    /// Asks whether the last of the first `keep` blocks is canonical. Those before it then are too,
    /// because each is the parent of the next.
    fn compare(&mut self, finalized: Option<BlockNumber>, keep: usize) -> Action<R> {
        let last = keep
            .checked_sub(1)
            .and_then(|last| self.revisable.get(last));
        let Some(last) = last else {
            return self.ask_block(finalized, 0);
        };
        self.phase = Phase::AwaitHash { finalized, keep };
        Action::AskHash(last.id.number)
    }

    fn ask_block(&mut self, finalized: Option<BlockNumber>, keep: usize) -> Action<R> {
        self.phase = Phase::AwaitBlock { finalized, keep };
        Action::AskBlock(self.position_after(keep))
    }

    /// Has every answer: the only place that changes what was delivered.
    fn conclude(
        &mut self,
        finalized: Option<BlockNumber>,
        keep: usize,
        block: Option<Block<R>>,
    ) -> Action<R> {
        if let Some(block) = &block
            && let Some(parent) = self.parent_after(keep)
            && parent != block.parent
        {
            return match self.settled {
                Some(settled) if keep == 0 => self.end(Discontinuity {
                    position: block.id.number,
                    parent: block.parent,
                    settled,
                }),
                // The chain changed after the comparison. The next poll compares again.
                _ => Action::Wait,
            };
        }

        let position = self.position_after(keep);
        let retracted: Vec<_> = self.revisable.drain(keep..).rev().collect();
        while let Some(oldest) = self.revisable.front()
            && finalized.is_some_and(|finalized| oldest.id.number <= finalized)
        {
            self.settled = Some(oldest.id);
            self.revisable.pop_front();
        }
        self.next = block
            .as_ref()
            .map_or(position, |block| block.id.number.next());
        if retracted.is_empty() && block.is_none() {
            return Action::Wait;
        }
        self.revisable.extend(block.clone());
        Action::Deliver(Delivery {
            retracted,
            appended: block,
            next: self.next,
        })
    }

    fn end(&mut self, gap: Discontinuity) -> Action<R> {
        self.phase = Phase::Ended(gap);
        Action::End(gap)
    }

    /// The hash that the block after the first `keep` revisable blocks must have as its parent.
    /// `None` when nothing was delivered before it.
    fn parent_after(&self, keep: usize) -> Option<BlockHash> {
        match keep.checked_sub(1) {
            Some(last) => self.revisable.get(last).map(|block| block.id.hash),
            None => self.settled.map(|settled| settled.hash),
        }
    }

    fn position_after(&self, keep: usize) -> BlockNumber {
        let replaced = self.revisable.get(keep);
        replaced.map_or(self.next, |block| block.id.number)
    }
}
