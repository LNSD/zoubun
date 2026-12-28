//! What a slot of the ring holds.

/// The place of an entry in write order, counted from the start entry. It never repeats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Seq(u64);

impl Seq {
    /// The place of the start entry.
    pub const START: Self = Self(0);

    /// The place as a number.
    pub const fn get(self) -> u64 {
        self.0
    }

    pub(crate) const fn next(self) -> Self {
        Self(self.0 + 1)
    }

    pub(crate) const fn before(self) -> Option<Self> {
        match self.0.checked_sub(1) {
            Some(before) => Some(Self(before)),
            None => None,
        }
    }
}

/// How often the source has replaced a suffix. Only a `replace` moves it, by one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Generation(u64);

impl Generation {
    /// The generation before anything was replaced.
    pub const FIRST: Self = Self(0);

    /// The generation as a number.
    pub const fn get(self) -> u64 {
        self.0
    }

    pub(crate) const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// One delivered unit of the source. Nothing can change it once it is stored.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Entry<L, R> {
    seq: Seq,
    link: L,
    generation: Generation,
    rows: Option<R>,
}

impl<L, R> Entry<L, R> {
    pub(crate) const fn new(seq: Seq, link: L, generation: Generation, rows: Option<R>) -> Self {
        Self {
            seq,
            link,
            generation,
            rows,
        }
    }

    /// Its place in write order.
    pub const fn seq(&self) -> Seq {
        self.seq
    }

    /// What the source calls it.
    pub const fn link(&self) -> &L {
        &self.link
    }

    /// The generation it was written under.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// Its rows at weight +1, or `None` for an entry without rows.
    pub const fn rows(&self) -> Option<&R> {
        self.rows.as_ref()
    }
}

/// Why an entry counts as one that is never replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Settled {
    /// The source said so.
    Reported,
    /// Nobody said so. A depth, a timer or the length of the ring let it go, and a later
    /// replacement below it ends the stream.
    Assumed,
}

/// An entry that was let go as final.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Released<L> {
    /// The entry.
    pub link: L,
    /// On whose word.
    pub kind: Settled,
}
