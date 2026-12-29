//! How a block names itself and its parent.

use zoubun_diff::{
    chain::BlockLink,
    ring,
};
use zoubun_schema::block::{
    BlockHash,
    BlockNum,
};

/// The number and the hash of a block, and the hash of its parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Link {
    /// The height of the block.
    pub number: BlockNum,
    /// The hash of the block itself.
    pub hash: BlockHash,
    /// The hash of the block before it.
    pub parent_hash: BlockHash,
}

impl ring::Link for Link {
    fn follows(&self, parent: &Self) -> bool {
        self.parent_hash == parent.hash
    }

    fn same_parent(&self, other: &Self) -> bool {
        self.parent_hash == other.parent_hash
    }
}

impl BlockLink for Link {
    type Identity = BlockHash;

    fn position(&self) -> BlockNum {
        self.number
    }

    fn identity(&self) -> BlockHash {
        self.hash
    }
}
