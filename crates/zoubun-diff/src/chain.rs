//! Follows the end of a blockchain, and gives its changes to a [`ring`](crate::ring).
//!
//! A node does not say that it replaced a block. The [`Tail`] finds out: a block that does not
//! follow the last one, or a head that it does not know, lies on another branch. It then reads that
//! branch downward until it meets a block that it has, and only then replaces what comes after.
//!
//! Nothing here depends on one chain. An adapter supplies a [`BlockLink`] and a [`Node`]. Positions
//! may skip, and are the only thing a block is asked for by, because a node serves the branch that
//! it now takes for the right one.

mod node;
mod tail;
#[cfg(test)]
mod tests;

pub use self::{
    node::{
        Block,
        BlockLink,
        Finality,
        Head,
        Node,
        NodeError,
    },
    tail::{
        ForkPointer,
        OpenError,
        StartAt,
        Tail,
        TailError,
        open,
    },
};
