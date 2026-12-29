//! Where a table that was written before goes on.

use std::collections::BTreeMap;

use zoubun_schema::block::{
    BlockHash,
    BlockNum,
};
use zoubun_table_zail::{
    Seq,
    entry::Boundary,
};

use crate::{
    finality::FinalitySource,
    frontier::{
        Frontier,
        TokenError,
    },
    rpc::{
        Client,
        RpcError,
        Transport,
    },
};

/// The commit to go on from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResumePoint {
    pub seq: Seq,
    /// What is left to read after it, or `None` if nothing was read before it.
    pub frontier: Option<Frontier>,
}

/// Compares the ends of commits with the chain, as it is at one time.
///
/// The commits of all tables have many blocks in common. Each is asked for once.
pub struct Check<'a, T> {
    client: &'a Client<T>,
    finality: FinalitySource,
    /// The highest final number.
    up_to: BlockNum,
    on_chain: BTreeMap<BlockNum, BlockHash>,
}

impl<'a, T: Transport> Check<'a, T> {
    pub const fn new(client: &'a Client<T>, finality: FinalitySource, up_to: BlockNum) -> Self {
        Self {
            client,
            finality,
            up_to,
            on_chain: BTreeMap::new(),
        }
    }

    /// Finds the newest of the `candidates` whose blocks are final and on the chain.
    ///
    /// They are the ends of the commits from the settled one to the head, as
    /// [`Opened::candidates`](zoubun_table_zail::Opened::candidates) returns them. The chain is asked
    /// only for blocks that are final, and by number, so it is never asked for a replaced one.
    ///
    /// # Errors
    ///
    /// Nothing was written, and nothing should be.
    pub async fn newest_final(
        &mut self,
        candidates: &[(Seq, Boundary, Option<u64>)],
    ) -> Result<ResumePoint, ResumePointError> {
        let mut refused = ResumePointError::NoCandidate;
        for (seq, end, _) in candidates.iter().rev() {
            let frontier = Frontier::read(end).map_err(ResumePointError::Token)?;
            // Where nothing was read, there is nothing that a chain could contradict.
            let refusal = match &frontier {
                Some(frontier) => self.refuse(frontier).await?,
                None => None,
            };
            let Some(err) = refusal else {
                let seq = *seq;
                return Ok(ResumePoint { seq, frontier });
            };
            refused = err;
        }
        // The loop ended at the oldest candidate, which is the settled commit.
        Err(refused)
    }

    /// Why the table cannot go on from there, if it cannot.
    async fn refuse(
        &mut self,
        frontier: &Frontier,
    ) -> Result<Option<ResumePointError>, ResumePointError> {
        // The tail begins at that block, and can never take it back.
        let settled = frontier.tail_start();
        if settled > self.up_to {
            let up_to = self.up_to;
            return Ok(Some(ResumePointError::Behind { settled, up_to }));
        }
        let tail = frontier.tail_link().map(|link| (link.number, link.hash));
        // What the node reported final cannot change. What only a depth calls final can, also below
        // the tail.
        let assumed = matches!(self.finality, FinalitySource::Depth(_));
        let history = frontier.ends_below_tail().filter(|_| assumed);
        for (number, hash) in tail.into_iter().chain(history) {
            if self.hash_at(number).await? != hash {
                return Ok(Some(ResumePointError::OffChain { number, hash }));
            }
        }
        Ok(None)
    }

    async fn hash_at(&mut self, number: BlockNum) -> Result<BlockHash, ResumePointError> {
        if let Some(hash) = self.on_chain.get(&number) {
            return Ok(*hash);
        }
        let link = self.client.existing_link(number).await;
        let hash = link.map_err(ResumePointError::Block)?.hash;
        self.on_chain.insert(number, hash);
        Ok(hash)
    }
}

/// Why a table cannot go on. Nothing was written to it.
#[derive(Debug, thiserror::Error)]
pub enum ResumePointError {
    /// The node did not say which block is at the end of a commit
    #[error("failed to read the block at the end of a commit")]
    Block(#[source] RpcError),

    /// A commit was written by something else
    #[error("the table has a boundary of another producer")]
    Token(#[source] TokenError),

    /// The chain replaced a block that was settled
    ///
    /// The table holds rows that are not on this chain, and will not take them back. Either the node
    /// is on another chain than before, or its network broke its own finality.
    #[error("block {number} ({hash}) is settled in the table, but it is not on the chain")]
    OffChain {
        /// The number of the block
        number: BlockNum,
        /// Its hash in the table
        hash: BlockHash,
    },

    /// What the table has settled is not final yet, as this node sees it
    ///
    /// The node is behind the one that was asked before, or a larger depth is configured now.
    #[error("block {settled} is settled in the table, but only {up_to} is final")]
    Behind {
        /// The block that has to be final
        settled: BlockNum,
        /// The highest final number
        up_to: BlockNum,
    },

    /// The table offers no commit to go on from
    #[error("the table has no commit to go on from")]
    NoCandidate,
}
