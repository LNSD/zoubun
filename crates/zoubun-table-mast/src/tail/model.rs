//! A chain as a pure value, for tests and model checks of whatever reads one.

use std::hash::{
    DefaultHasher,
    Hash as _,
    Hasher as _,
};

use super::chain::{
    Block,
    BlockHash,
    BlockId,
    BlockNumber,
};

/// A chain that changes only when it is told to.
///
/// A block is told apart by its label and by everything before it, and not by its rows. The same
/// labels give the same hashes, so a chain can leave a fork and return to it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FakeChain<R> {
    first: BlockNumber,
    blocks: Vec<Block<R>>,
    finalized: Option<BlockNumber>,
}

impl<R> FakeChain<R> {
    /// A chain without a block, whose first one will be at `first`.
    pub fn new(first: BlockNumber) -> Self {
        Self {
            first,
            blocks: Vec::new(),
            finalized: None,
        }
    }

    /// Adds a block at the end.
    pub fn mine(&mut self, label: u8, rows: R) -> BlockId {
        let last = self.blocks.last().map(|block| block.id);
        let number = last.map_or(self.first, |last| last.number.next());
        let parent = last.map_or(BlockHash::new([0; 32]), |last| last.hash);
        let mut hasher = DefaultHasher::new();
        (number, parent, label).hash(&mut hasher);
        let mut hash = [0; 32];
        hash[24..].copy_from_slice(&hasher.finish().to_be_bytes());
        let id = BlockId {
            number,
            hash: BlockHash::new(hash),
        };
        self.blocks.push(Block { id, parent, rows });
        id
    }

    /// Removes the block at `from` and every later one. Mining then builds another fork.
    ///
    /// # Panics
    ///
    /// Panics if the block at `from` is final.
    pub fn truncate(&mut self, from: BlockNumber) {
        assert!(
            self.finalized.is_none_or(|finalized| finalized < from),
            "block {from} is final"
        );
        self.blocks.retain(|block| block.id.number < from);
    }

    /// Removes the block at `from` and every later one, even if they are final. If final ones go, the
    /// newest block that is left is the newest final one.
    ///
    /// No chain that keeps its promise does this. It shows what a reader does when one breaks it.
    pub fn truncate_final(&mut self, from: BlockNumber) {
        self.blocks.retain(|block| block.id.number < from);
        let last = self.blocks.last().map(|block| block.id.number);
        self.finalized = self.finalized.min(last);
    }

    /// Makes the block at `number` and every earlier one final.
    ///
    /// # Panics
    ///
    /// Panics if there is no block at `number`, or if a later one is final already.
    pub fn finalize(&mut self, number: BlockNumber) {
        assert!(self.find(number).is_some(), "there is no block {number}");
        assert!(
            self.finalized.is_none_or(|finalized| finalized <= number),
            "finality does not go back to block {number}"
        );
        self.finalized = Some(number);
    }

    /// The number of the newest final block.
    pub fn finalized(&self) -> Option<BlockNumber> {
        self.finalized
    }

    /// The hash of the block at `number`.
    pub fn hash(&self, number: BlockNumber) -> Option<BlockHash> {
        self.find(number).map(|block| block.id.hash)
    }

    /// The block at `number`.
    pub fn block(&self, number: BlockNumber) -> Option<Block<R>>
    where
        R: Clone,
    {
        self.find(number).cloned()
    }

    /// Every block, oldest first.
    pub fn blocks(&self) -> &[Block<R>] {
        &self.blocks
    }

    fn find(&self, number: BlockNumber) -> Option<&Block<R>> {
        self.blocks.iter().find(|block| block.id.number == number)
    }
}
