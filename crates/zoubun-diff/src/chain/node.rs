//! What the tail asks of a chain and of a node that serves it.

use arrow_array::RecordBatch;
use zoubun_schema::block::BlockNum;

use crate::ring::Link;

/// The link of a block: where it is, which one it is, and what tells its parent.
pub trait BlockLink: Link {
    /// What names a block among all others, such as its hash.
    type Identity: Clone + Eq + std::fmt::Debug;

    /// The position on the chain. A block has a higher one than its parent, not always by one.
    fn position(&self) -> BlockNum;

    /// Which block it is. Another branch has another block at the same position.
    fn identity(&self) -> Self::Identity;
}

/// A node that serves blocks by position, from the branch it now takes for the right one.
///
/// The tail does not repeat a failed request. Whatever is worth repeating, and how long a request
/// may take, is up to the implementation.
pub trait Node {
    /// How the chain links its blocks.
    type Link: BlockLink;

    /// The newest block, and what is final, from one view of the chain.
    fn head(&self) -> impl Future<Output = Result<Head<Self::Link>, NodeError>> + Send;

    /// The block at a position, or `None` if there is none.
    fn block(
        &self,
        at: BlockNum,
    ) -> impl Future<Output = Result<Option<Block<Self::Link>>, NodeError>> + Send;

    /// The nearest block between two positions, both left out, seen from `below` downward.
    fn block_below(
        &self,
        below: BlockNum,
        above: BlockNum,
    ) -> impl Future<Output = Result<Option<Block<Self::Link>>, NodeError>> + Send;
}

/// Why a [`Node`] did not answer.
///
/// Opaque on purpose: the tail ends with it and never looks inside.
// A deliberate exception to the ban on erased errors: no caller above the seam matches on what a
// node answered, and naming its type would put a parameter on every error above it.
pub struct NodeError(Box<dyn std::error::Error + Send + Sync + 'static>);

impl NodeError {
    /// Wraps the implementation's error.
    pub fn new(err: impl std::error::Error + Send + Sync + 'static) -> Self {
        Self(Box::new(err))
    }
}

impl std::fmt::Debug for NodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for NodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for NodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

/// A block and what it adds to the table.
#[derive(Debug, Clone, PartialEq)]
pub struct Block<L> {
    /// The link of the block.
    pub link: L,
    /// The rows of the block, without `_weight`, or `None` if the table gets none from it.
    pub rows: Option<RecordBatch>,
}

/// The end of the chain, as a node sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Head<L> {
    /// The newest block.
    pub link: L,
    /// What is final, or `None` if nobody can say.
    pub finality: Option<Finality<L>>,
}

/// Which blocks are never replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Finality<L> {
    /// The chain says that this block and all before it are final.
    Reported(L),
    /// The blocks up to this position are old enough, by a depth or by a time.
    Assumed(BlockNum),
}
