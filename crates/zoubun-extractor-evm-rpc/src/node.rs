//! A node as the tail of one table sees it.

use zoubun_diff::chain::{
    Block,
    Head,
    Node,
    NodeError,
};
use zoubun_schema::block::BlockNum;

use crate::{
    link::Link,
    round::Round,
    rpc::{
        RpcError,
        Transport,
    },
};

/// Serves the blocks of the current round with their rows for one table.
#[derive(Debug)]
pub struct TableNode<'a, T> {
    round: &'a Round<'a, T>,
    /// The place of the table in the plan.
    table: usize,
}

impl<'a, T> TableNode<'a, T> {
    pub const fn new(round: &'a Round<'a, T>, table: usize) -> Self {
        Self { round, table }
    }
}

impl<T: Transport> Node for TableNode<'_, T> {
    type Link = Link;

    async fn head(&self) -> Result<Head<Link>, NodeError> {
        Ok(self.round.head())
    }

    async fn block(&self, at: BlockNum) -> Result<Option<Block<Link>>, NodeError> {
        let block = self.round.block(self.table, at, false).await;
        block.map_err(|err| NodeError::new(UnservedError(err)))
    }

    async fn block_below(
        &self,
        below: BlockNum,
        above: BlockNum,
    ) -> Result<Option<Block<Link>>, NodeError> {
        // An EVM chain has a block at every number, so a node without this one is behind. Taking it
        // for a gap would end the tail as if the fork were deeper than the ring.
        let nearest = below.get().checked_sub(1).map(BlockNum::new);
        let Some(nearest) = nearest.filter(|nearest| *nearest > above) else {
            return Ok(None);
        };
        let block = self.round.block(self.table, nearest, true).await;
        block.map_err(|err| NodeError::new(UnservedError(err)))
    }
}

/// A block was not read
// A `NodeError` shows only what caused the error in it, so that one has to be a cause.
#[derive(Debug, thiserror::Error)]
#[error("a request to the node failed")]
struct UnservedError(#[source] RpcError);

/// Whether the node did not serve a request, and may later.
pub fn is_outage(err: &NodeError) -> bool {
    let cause = std::error::Error::source(err);
    let cause = cause.and_then(|cause| cause.downcast_ref::<RpcError>());
    cause.is_some_and(RpcError::is_outage)
}
