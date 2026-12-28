//! Runs the protocol against a chain. Every decision is the protocol's.

use super::{
    chain::{
        BlockNumber,
        Chain,
    },
    protocol::{
        Action,
        Delivery,
        Discontinuity,
        Event,
        Tail,
    },
};

/// One read of the live end of a chain.
#[derive(Debug)]
pub struct LiveTail<C: Chain> {
    chain: C,
    tail: Tail<C::Rows>,
}

impl<C: Chain<Rows: Clone>> LiveTail<C> {
    /// A read of `chain` that delivers the block at `from` first.
    pub fn new(chain: C, from: BlockNumber) -> Self {
        Self {
            chain,
            tail: Tail::new(from),
        }
    }

    /// How many delivered blocks are held because they may still be withdrawn.
    pub fn revisable(&self) -> usize {
        self.tail.revisable()
    }

    /// The next changes, or `None` when there are none now.
    ///
    /// It delivers at most one new block, so a caller polls again at once after a delivery, and
    /// waits before it polls again after `None`. Dropping the future loses nothing.
    ///
    /// # Errors
    ///
    /// After [`PollError::Discontinuity`] the read has ended, and every later poll returns the same
    /// error. After any other error the read is as it was before the poll, and can be polled again.
    pub async fn poll(&mut self) -> Result<Option<Delivery<C::Rows>>, PollError<C::Error>> {
        let mut event = Event::Poll;
        loop {
            event = match self.tail.step(event) {
                Action::AskFinalized => {
                    let finalized = self.chain.finalized().await;
                    Event::Finalized(finalized.map_err(PollError::Finalized)?)
                }
                Action::AskHash(number) => {
                    let hash = self.chain.hash(number).await;
                    Event::Hash(hash.map_err(|source| PollError::Hash { number, source })?)
                }
                Action::AskBlock(number) => {
                    let block = self.chain.block(number).await;
                    Event::Block(block.map_err(|source| PollError::Block { number, source })?)
                }
                Action::Deliver(delivery) => return Ok(Some(delivery)),
                Action::Wait => return Ok(None),
                Action::End(gap) => return Err(PollError::Discontinuity(gap)),
            };
        }
    }
}

/// Errors returned by [`LiveTail::poll`].
#[derive(Debug, thiserror::Error)]
pub enum PollError<E: std::error::Error + 'static> {
    /// The finalized block could not be read.
    #[error("Failed to read the number of the finalized block")]
    Finalized(#[source] E),

    /// A delivered block could not be compared with the chain.
    #[error("Failed to read the hash of block {number}")]
    Hash { number: BlockNumber, source: E },

    /// The next block could not be read.
    #[error("Failed to read block {number}")]
    Block { number: BlockNumber, source: E },

    /// The chain replaced a block that was final. The read has ended.
    #[error("The read cannot continue")]
    Discontinuity(#[source] Discontinuity),
}
