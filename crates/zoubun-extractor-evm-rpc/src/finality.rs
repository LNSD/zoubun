//! Whom the extractor believes that a block stays.

/// What makes a block final.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FinalitySource {
    /// The node says so, with its `finalized` block.
    #[default]
    Reported,
    /// It has this many blocks above it. That is an assumption, for networks without finality: no
    /// commit is ever settled, so a start can take back the whole table, and never fails for a fork.
    Depth(u64),
}
