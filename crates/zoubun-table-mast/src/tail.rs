//! The live tail: follows the end of a chain whose newest blocks can still be replaced.
//!
//! The tail keeps every block it delivered until that block is final, because only then is it sure
//! that the block never has to be withdrawn. Finality alone does not say *which* block became final:
//! between two polls the chain can replace a delivered block and finalize the replacement. So the
//! tail first compares what it delivered with the chain, and forgets a block only after that.
//!
//! **Invariant.** Right after a [`Delivery`], the net of everything delivered is the content of the
//! chain below [`Delivery::next`], as the chain was at some moment of the poll. If the tail cannot
//! establish that, the read ends with a [`Discontinuity`].
//!
//! [`Tail`] is the protocol, with no I/O. [`LiveTail`] runs it against a [`Chain`].

mod chain;
pub mod invariants;
mod live;
pub mod model;
mod protocol;
#[cfg(test)]
mod tests;

pub use self::{
    chain::{
        Block,
        BlockHash,
        BlockId,
        BlockNumber,
        Chain,
    },
    live::{
        LiveTail,
        PollError,
    },
    protocol::{
        Action,
        Delivery,
        Discontinuity,
        Event,
        Tail,
    },
};
