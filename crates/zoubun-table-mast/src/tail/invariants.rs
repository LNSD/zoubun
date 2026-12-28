//! What must hold of every read, however the chain changes under it.
//!
//! Written once, over plain values: the model check, the tests and the replay of the specification
//! judge a read with the same predicate.

use super::chain::{
    BlockId,
    BlockNumber,
};

/// What a read that started at `from` holds at a boundary is the content of the chain between
/// `from` and the boundary: every block of it, in order, and no block of another fork.
///
/// `held` is what was delivered and not retracted, and `canonical` the chain, both oldest first.
pub fn content_is_canonical(
    held: &[BlockId],
    canonical: &[BlockId],
    from: BlockNumber,
    boundary: BlockNumber,
) -> bool {
    let positions = from.get()..boundary.get();
    let content = canonical
        .iter()
        .filter(|block| positions.contains(&block.number.get()));
    held.iter().eq(content) && held.len() as u64 == boundary.get() - from.get()
}
