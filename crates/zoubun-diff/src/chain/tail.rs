//! The fetch: compares the node with the newest entries of the ring, and writes the difference.

use zoubun_schema::block::BlockNum;

use super::node::{
    Block,
    BlockLink,
    Finality,
    Node,
    NodeError,
};
use crate::ring::{
    self,
    AppendError,
    Length,
    Link as _,
    NoReaders,
    Options,
    Reader,
    Released,
    ReplaceError,
    ReplaceRefused,
    RowsError,
    Settled,
    Start,
    Writer,
};

/// Where a tail starts: at a block that is final.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartAt<I> {
    /// Deliver the block at this position first.
    Fresh(BlockNum),
    /// The consumer has the block already. Start above it, if the chain still has it.
    Resumed {
        /// The position of the block.
        position: BlockNum,
        /// The identity that was recorded with it.
        identity: I,
    },
}

impl<I> StartAt<I> {
    const fn position(&self) -> BlockNum {
        match self {
            Self::Fresh(position) | Self::Resumed { position, .. } => *position,
        }
    }
}

/// Opens the tail of the chain that `node` serves.
///
/// # Errors
///
/// No row was delivered when this fails.
pub async fn open<N: Node>(
    node: N,
    options: &Options,
    start: StartAt<Identity<N>>,
) -> Result<(Tail<N>, Vec<Reader<N::Link>>), OpenError<Identity<N>>> {
    let position = start.position();
    let head = node.head().await.map_err(OpenError::Head)?;
    let block = node.block(position).await.map_err(OpenError::Block)?;
    let block = block.filter(|block| block.link.position() == position);
    let Block { link, rows } = block.ok_or(OpenError::NoBlock { position })?;

    if let StartAt::Resumed { identity, .. } = &start
        && *identity != link.identity()
    {
        let pointer = ForkPointer::to(&link);
        return Err(OpenError::OtherBlock { pointer });
    }
    let (kind, is_final) = match &head.finality {
        None => (Settled::Assumed, true),
        Some(Finality::Assumed(up_to)) => (Settled::Assumed, position <= *up_to),
        Some(Finality::Reported(last)) => {
            let same = position == last.position() && link.identity() == last.identity();
            (Settled::Reported, position < last.position() || same)
        }
    };
    if !is_final {
        let pointer = ForkPointer::to(&link);
        return Err(OpenError::NotFinal { pointer });
    }

    let released = Released { link, kind };
    let start = match start {
        StartAt::Fresh(_) => Start::Fresh { released, rows },
        StartAt::Resumed { .. } => Start::Resumed(released),
    };
    let (writer, readers) = ring::open(options, start).map_err(OpenError::Rows)?;
    let tail = Tail {
        node,
        writer,
        length: options.length,
        unlinked: None,
    };
    Ok((tail, readers))
}

/// Errors returned by [`open`].
#[derive(Debug, thiserror::Error)]
pub enum OpenError<I: std::fmt::Debug> {
    /// The node did not say what its newest block is
    #[error("failed to read the head of the chain")]
    Head(#[source] NodeError),

    /// The node did not say what block is at the start
    #[error("failed to read the start block")]
    Block(#[source] NodeError),

    /// The chain has no block where the tail starts
    #[error("there is no block at the start position {position}")]
    NoBlock {
        /// The start position.
        position: BlockNum,
    },

    /// The chain has another block than the one that was recorded
    ///
    /// The block was replaced while nobody was following, so what the consumer has is not on this
    /// chain.
    #[error("the chain has another block at the recorded position: {pointer}")]
    OtherBlock {
        /// The block that the chain has.
        pointer: ForkPointer<I>,
    },

    /// The start block can still be replaced
    ///
    /// The tail cannot take back its first block, so it starts only at one that is final.
    #[error("the start block is not final: {pointer}")]
    NotFinal {
        /// The start block.
        pointer: ForkPointer<I>,
    },

    /// The rows of the start block, or the schema, do not fit the ring
    #[error("the start block cannot be stored")]
    Rows(#[source] RowsError),
}

/// Follows a chain and writes its changes into a ring.
///
/// Dropping it ends the stream of the readers.
#[derive(Debug)]
pub struct Tail<N: Node> {
    node: N,
    writer: Writer<N::Link>,
    length: Length,
    /// The block that did not follow the one below it in the last descent.
    unlinked: Option<N::Link>,
}

/// What names a block of the chain of a node.
type Identity<N> = <<N as Node>::Link as BlockLink>::Identity;

impl<N: Node> Tail<N> {
    /// Looks at the head of the chain once, and writes what changed since the last time.
    ///
    /// It waits while the readers are behind. A failure ends the stream, and so does dropping the
    /// future: only a tick that succeeds gives back the tail. Whatever was delivered stays as it is.
    ///
    /// # Errors
    ///
    /// Nothing is retracted for the blocks that the error is about.
    pub async fn tick(mut self) -> Result<Self, TailError<Identity<N>>> {
        if self.writer.is_abandoned() {
            return Err(TailError::NoReaders(NoReaders));
        }
        let head = self.node.head().await.map_err(TailError::Head)?;
        if let Some(Finality::Reported(last)) = &head.finality {
            self.writer.settle(last.clone(), Settled::Reported);
        }

        let live = self.writer.live();
        let (newest, target) = (live.newest(), head.link.position());
        if target > newest.position() {
            self.catch_up(newest.clone(), target).await?;
        } else if target >= live.anchor.position() && !live.contains(&head.link) {
            // Below the anchor there is nothing to compare with: the node is behind.
            // The head was a look at the chain. This is another, so it may find a known block.
            if let Some(block) = self.read(target).await?
                && !live.contains(&block.link)
            {
                self.descend(block).await?;
            }
        }

        if let Some(Finality::Assumed(up_to)) = head.finality {
            let live = self.writer.live();
            // A position says nothing of the branch. Unless the ring reached the head, what it has
            // there can be a block that the chain replaced.
            let reached = live.contains(&head.link);
            let mut old = live.revisable.into_iter();
            if reached && let Some(link) = old.find(|link| link.position() <= up_to) {
                self.writer.settle(link, Settled::Assumed);
            }
        }
        Ok(self)
    }

    /// Appends the blocks above `newest`, up to one that is on another branch.
    async fn catch_up(
        &mut self,
        mut newest: N::Link,
        target: BlockNum,
    ) -> Result<(), TailError<Identity<N>>> {
        for position in newest.position().get() + 1..=target.get() {
            let Some(block) = self.read(BlockNum::new(position)).await? else {
                continue;
            };
            if !block.link.follows(&newest) {
                return self.descend(block).await;
            }
            newest = block.link.clone();
            let stored = self.writer.append(block.link, block.rows).await;
            stored.map_err(|err| match err {
                AppendError::NoReaders(err) => TailError::NoReaders(err),
                err => TailError::Append(err),
            })?;
        }
        Ok(())
    }

    /// Reads the branch of `block` downward to a block that the ring has, and replaces what comes
    /// after that one.
    async fn descend(&mut self, block: Block<N::Link>) -> Result<(), TailError<Identity<N>>> {
        let anchor = self.writer.live().anchor.position();
        let mut lowest = block.link.clone();
        let mut branch = vec![(block.link, block.rows)];
        loop {
            let found = self.writer.find(&lowest).await;
            if let Some(parent) = found.map_err(TailError::NoReaders)? {
                self.unlinked = None;
                if parent.is_newest() {
                    // Nothing was replaced: an earlier read missed a block, and the next tick
                    // reads it.
                    return Ok(());
                }
                branch.reverse();
                return match parent.replace(branch).await {
                    Err(ReplaceError::Refused(ReplaceRefused::OutOfReach)) => {
                        Err(self.beyond_ring(&lowest))
                    }
                    Err(ReplaceError::NoReaders(err)) => Err(TailError::NoReaders(err)),
                    Err(err) => Err(TailError::Replace(err)),
                    Ok(()) => Ok(()),
                };
            }

            let position = lowest.position();
            let below = self.node.block_below(position, anchor).await;
            let Some(below) = below.map_err(TailError::Block)? else {
                return Err(self.beyond_ring(&lowest));
            };
            let found = below.link.position();
            if found >= position || found <= anchor {
                let pointer = ForkPointer::to(&below.link);
                return Err(TailError::InvalidBlock { pointer });
            }
            if !lowest.follows(&below.link) {
                // The chain moved between the two reads, or the block is wrong. The next tick
                // starts over, and the same block failing again is not the chain moving.
                if self.unlinked.as_ref() == Some(&lowest) {
                    let pointer = ForkPointer::to(&lowest);
                    return Err(TailError::InvalidBlock { pointer });
                }
                self.unlinked = Some(lowest);
                return Ok(());
            }
            lowest = below.link.clone();
            branch.push((below.link, below.rows));
        }
    }

    async fn read(&self, at: BlockNum) -> Result<Option<Block<N::Link>>, TailError<Identity<N>>> {
        let block = self.node.block(at).await.map_err(TailError::Block)?;
        match block {
            Some(block) if block.link.position() != at => Err(TailError::InvalidBlock {
                pointer: ForkPointer::to(&block.link),
            }),
            block => Ok(block),
        }
    }

    fn beyond_ring(&self, deepest: &N::Link) -> TailError<Identity<N>> {
        TailError::ForkBeyondRing {
            length: self.length.get(),
            pointer: ForkPointer::to(deepest),
        }
    }
}

/// Why a [`Tail`] ended.
#[derive(Debug, thiserror::Error)]
pub enum TailError<I: std::fmt::Debug> {
    /// The node did not say what its newest block is
    #[error("failed to read the head of the chain")]
    Head(#[source] NodeError),

    /// The node did not serve a block
    #[error("failed to read a block")]
    Block(#[source] NodeError),

    /// The chain replaced more than the ring can take back
    ///
    /// The new branch meets the old one at or below the last block that was let go, or it orphans
    /// so many blocks that its first one has no slot. A block whose parent does not exist looks the
    /// same. The consumer has to go back to a block below the pointer.
    #[error(
        "the chain replaced more blocks than a ring of {length} slots can take back: {pointer}"
    )]
    ForkBeyondRing {
        /// The number of slots of the ring.
        length: usize,
        /// The deepest block that was read on the new branch.
        pointer: ForkPointer<I>,
    },

    /// The node served a block that cannot be where it is
    ///
    /// Either it is at another position than the one asked for, or it did not follow the block
    /// below it in two descents.
    #[error("the node served a block that is not linked to the chain: {pointer}")]
    InvalidBlock {
        /// The block.
        pointer: ForkPointer<I>,
    },

    /// The ring did not store a block
    #[error("failed to append a block")]
    Append(#[source] AppendError),

    /// The ring did not store a replacement, for another reason than its depth
    #[error("failed to replace blocks")]
    Replace(#[source] ReplaceError),

    /// Nobody reads the stream any more
    #[error("the tail has no reader")]
    NoReaders(#[source] NoReaders),
}

/// Names a block on the branch that the tail could not follow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForkPointer<I> {
    /// Where the block is.
    pub position: BlockNum,
    /// Which block it is.
    pub identity: I,
}

impl<I> ForkPointer<I> {
    fn to<L: BlockLink<Identity = I>>(link: &L) -> Self {
        Self {
            position: link.position(),
            identity: link.identity(),
        }
    }
}

impl<I: std::fmt::Debug> std::fmt::Display for ForkPointer<I> {
    /// Formats the pointer as its position and identity.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "block {} ({:?})", self.position, self.identity)
    }
}
