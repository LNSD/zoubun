//! What the ring asks of a source.

/// Names one entry of a source and what it comes after.
///
/// Two entries are the same one exactly if their links are equal. Both answers must be computed from
/// the two links alone and never change, because a retraction is found by asking them again.
pub trait Link: Clone + Eq + std::fmt::Debug {
    /// Whether this entry comes directly after `parent`.
    fn follows(&self, parent: &Self) -> bool;

    /// Whether both entries come directly after the same one, which may be unknown.
    fn same_parent(&self, other: &Self) -> bool;
}
