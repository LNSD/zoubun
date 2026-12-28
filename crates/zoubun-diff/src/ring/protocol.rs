//! The rules of the ring: every decision, and no waiting, locking or Arrow.
//!
//! [`Ring`] is plain data, so a checker can try each order of calls. The writer and the readers of
//! [`ring`](crate::ring) are the way to use one: they add the ownership that this type leaves to its
//! caller.
//!
//! An entry is **live** until a `replace` below it orphans it, and an orphan never becomes live
//! again. A branch that returns is written as new entries.

use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    sync::Arc,
};

use super::{
    entry::{
        Entry,
        Generation,
        Released,
        Seq,
        Settled,
    },
    link::Link,
};

/// The state of one ring: its slots, the writer's cursors and each reader's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Ring<L, R> {
    /// The entry at `seq` is in slot `seq % length`.
    slots: Vec<Option<Slot<L, R>>>,
    /// The place that the next entry gets.
    write: Seq,
    /// The place of the oldest entry that finality has not passed.
    finality: Seq,
    /// The current generation, one higher after each replacement.
    generation: Generation,
    /// The last live entry that finality passed.
    anchor: Mark<L>,
    /// The anchors, the current one included, that a reader has still to deliver. Oldest first.
    undelivered: VecDeque<Mark<L>>,
    /// The newest call of [`settle`](Self::settle), until it takes effect.
    held: Option<Released<L>>,
    /// The entries of a replacement that are still to be stored, oldest first.
    left: VecDeque<(L, Option<R>)>,
    /// The cursor of each reader, `None` for one that was cancelled.
    readers: Vec<Option<Cursor<L>>>,
}

/// Where a ring starts. The start entry is final, so it is the first anchor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Start<L, R> {
    /// Deliver the entry.
    Fresh {
        /// The entry.
        released: Released<L>,
        /// Its rows.
        rows: Option<R>,
    },
    /// The consumer has the entry already: deliver only what follows it.
    Resumed(Released<L>),
}

impl<L: Link, R: Clone> Ring<L, R> {
    /// A ring of `length` slots with `readers` readers, numbered from 0.
    pub fn new(length: Length, start: Start<L, R>, readers: NonZeroUsize) -> Self {
        let mut slots = std::iter::repeat_with(|| None)
            .take(length.get())
            .collect::<Vec<_>>();
        let after = Seq::START.next();
        let (released, next) = match start {
            Start::Fresh { released, rows } => {
                let link = released.link.clone();
                slots[0] = Some(Slot {
                    entry: Arc::new(Entry::new(Seq::START, link, Generation::FIRST, rows)),
                    orphaned_by: None,
                });
                (released, Seq::START)
            }
            Start::Resumed(released) => (released, after),
        };
        let anchor = Mark {
            seq: Seq::START,
            released,
        };
        let reader = Cursor {
            next,
            generation: Generation::FIRST,
            released: anchor.clone(),
        };
        Self {
            slots,
            write: after,
            finality: after,
            generation: Generation::FIRST,
            anchor,
            undelivered: VecDeque::new(),
            held: None,
            left: VecDeque::new(),
            readers: vec![Some(reader); readers.get()],
        }
    }

    /// The live entry or the anchor that `link` follows.
    pub fn find(&self, link: &L) -> Option<Seq> {
        let live = self.revisable().find(|entry| link.follows(entry.link()));
        live.map(Entry::seq).or_else(|| {
            let anchor = link.follows(&self.anchor.released.link);
            anchor.then_some(self.anchor.seq)
        })
    }

    /// Stores an entry after the newest one.
    ///
    /// # Errors
    ///
    /// A refused entry is not stored, and nothing has changed.
    pub fn append(&mut self, link: &L, rows: &Option<R>) -> Result<(), AppendRefused> {
        if !self.left.is_empty() {
            return Err(AppendRefused::ReplaceUnfinished);
        }
        if !link.follows(self.newest()) {
            return Err(AppendRefused::NotNext);
        }
        if !self.has_room() {
            return Err(AppendRefused::NoRoom);
        }
        self.store(link.clone(), rows.clone());
        Ok(())
    }

    /// Stores an entry that is final from the start, without asking what it follows.
    ///
    /// The caller never replaces anything on such a ring. Returns whether there was room.
    pub fn append_final(&mut self, released: &Released<L>, rows: &Option<R>) -> bool {
        let room = self.has_room();
        if room {
            self.store(released.link.clone(), rows.clone());
            self.settle(released.clone());
        }
        room
    }

    /// Orphans every live entry above `parent`, and takes the entries that replace them.
    ///
    /// [`write_left`](Self::write_left) stores them, one with each call.
    ///
    /// # Errors
    ///
    /// A refused replacement orphans nothing, so no reader ever sees it.
    pub fn replace(
        &mut self,
        parent: Seq,
        entries: Vec<(L, Option<R>)>,
    ) -> Result<(), ReplaceRefused> {
        if !self.left.is_empty() {
            return Err(ReplaceRefused::Unfinished);
        }
        if self.newest_seq() == parent {
            return Err(ReplaceRefused::NothingReplaced);
        }
        if entries.is_empty() {
            return Err(ReplaceRefused::NotLinked);
        }
        let parent_link = if parent == self.anchor.seq {
            Some(&self.anchor.released.link)
        } else {
            let entry = self.revisable().find(|entry| entry.seq() == parent);
            entry.map(Entry::link)
        };
        let links = entries.iter().map(|(link, _)| link);
        let Some(parent_link) = parent_link else {
            return Err(ReplaceRefused::NotLinked);
        };
        let mut pairs = links.clone().zip(std::iter::once(parent_link).chain(links));
        if !pairs.all(|(link, before)| link.follows(before)) {
            return Err(ReplaceRefused::NotLinked);
        }
        if let Some(slot) = &self.slots[self.index(self.write)]
            && slot.orphaned_by.is_none()
            && slot.entry.seq() > parent
        {
            return Err(ReplaceRefused::OutOfReach);
        }

        self.generation = self.generation.next();
        for slot in self.slots.iter_mut().flatten() {
            if slot.entry.seq() > parent && slot.orphaned_by.is_none() {
                slot.orphaned_by = Some(self.generation);
            }
        }
        self.left = entries.into();
        Ok(())
    }

    /// Stores the next entry of a replacement. Returns whether there was one, and room for it.
    pub fn write_left(&mut self) -> bool {
        if self.has_room()
            && let Some((link, rows)) = self.left.pop_front()
        {
            self.store(link, rows);
            return true;
        }
        false
    }

    /// Notes that an entry, and all it comes after, is never replaced.
    ///
    /// It takes effect once the entry is stored live and no replacement is under way. Until then
    /// only the newest call is remembered. Finality never moves back.
    pub fn settle(&mut self, released: Released<L>) {
        self.held = Some(released);
        self.apply_held();
    }

    /// Everything `reader` gets from its next entry, or `None` when it has read all.
    ///
    /// # Errors
    ///
    /// Fails when the links do not lead from what the reader has to the new entry. The reader has
    /// moved nowhere then, and a second call fails too.
    pub fn drain(&mut self, reader: usize) -> Result<Option<Vec<Emission<L, R>>>, BrokenLinks> {
        let Some(cursor) = self.cursor(reader) else {
            return Ok(None);
        };
        let Some(entry) = self.stored(cursor.next) else {
            return Ok(None);
        };
        let entry = Arc::clone(entry);
        let mut emissions = Vec::new();
        if entry.generation() != cursor.generation {
            let orphans = self.walk_back(cursor.next, entry.link())?;
            emissions.extend(orphans.into_iter().map(Emission::Retract));
        }
        let mut undelivered = self.undelivered.iter();
        let released = undelivered.find(|mark| mark.seq == entry.seq());
        let released = released.unwrap_or(&cursor.released).clone();
        let next = Cursor {
            next: cursor.next.next(),
            generation: entry.generation(),
            released: released.clone(),
        };
        self.readers[reader] = Some(next);
        self.let_go();
        emissions.push(Emission::Insert(Arc::clone(&entry)));
        emissions.push(Emission::Boundary {
            closed: entry,
            released,
        });
        Ok(Some(emissions))
    }

    /// Stops counting `reader`: nothing is kept for it any more.
    pub fn cancel(&mut self, reader: usize) {
        if let Some(cursor) = self.readers.get_mut(reader) {
            *cursor = None;
        }
        self.let_go();
    }

    /// Whether the next entry can be stored now.
    pub fn has_room(&self) -> bool {
        let slot = self.slots[self.index(self.write)].as_ref();
        slot.is_none_or(|slot| !self.is_needed(slot))
    }

    /// What the newest live entry is called, or the anchor if there is none.
    pub fn newest(&self) -> &L {
        let newest = self.revisable().next();
        newest.map_or(&self.anchor.released.link, Entry::link)
    }

    /// The place of [`newest`](Self::newest).
    pub fn newest_seq(&self) -> Seq {
        self.revisable().next().map_or(self.anchor.seq, Entry::seq)
    }

    /// The live entries that can still be replaced, newest first.
    pub fn revisable(&self) -> impl Iterator<Item = &Entry<L, R>> {
        let length = self.slots.len();
        let from = self.index(self.write);
        // The slots before the write cursor, going back around the end of the array.
        let back = (1..=length).map(move |back| (from + length - back) % length);
        back.filter_map(|index| self.slots[index].as_ref())
            .filter(|slot| slot.orphaned_by.is_none() && slot.entry.seq() >= self.finality)
            .map(|slot| &*slot.entry)
    }

    /// The last live entry that finality passed.
    pub fn anchor(&self) -> &Mark<L> {
        &self.anchor
    }

    /// The anchors, the current one included, that a reader has still to deliver. Oldest first.
    pub fn undelivered(&self) -> impl Iterator<Item = &Mark<L>> {
        self.undelivered.iter()
    }

    /// The slots in the order of the array.
    pub fn slots(&self) -> &[Option<Slot<L, R>>] {
        &self.slots
    }

    /// The place that the next entry gets.
    pub fn write(&self) -> Seq {
        self.write
    }

    /// The place of the oldest entry that finality has not passed.
    pub fn finality(&self) -> Seq {
        self.finality
    }

    /// The current generation.
    pub fn generation(&self) -> Generation {
        self.generation
    }

    /// The call of [`settle`](Self::settle) that waits.
    pub fn held(&self) -> Option<&Released<L>> {
        self.held.as_ref()
    }

    /// The entries of a replacement that are not stored yet, oldest first.
    pub fn left(&self) -> impl ExactSizeIterator<Item = &L> {
        self.left.iter().map(|(link, _)| link)
    }

    /// The cursors of the readers, `None` for one that was cancelled.
    pub fn readers(&self) -> &[Option<Cursor<L>>] {
        &self.readers
    }

    fn cursor(&self, reader: usize) -> Option<&Cursor<L>> {
        self.readers.get(reader)?.as_ref()
    }

    fn index(&self, seq: Seq) -> usize {
        // The remainder is below the length, which is a `usize`, so the cast loses nothing.
        (seq.get() % self.slots.len() as u64) as usize
    }

    fn stored(&self, seq: Seq) -> Option<&Arc<Entry<L, R>>> {
        let slot = self.slots[self.index(seq)].as_ref();
        slot.map(|slot| &slot.entry)
            .filter(|entry| entry.seq() == seq)
    }

    /// The one rule for keeping an entry: a reader has not read it, or has it and has not yet met
    /// the generation that takes it back.
    fn is_needed(&self, slot: &Slot<L, R>) -> bool {
        self.readers.iter().flatten().any(|reader| {
            reader.next <= slot.entry.seq()
                || slot
                    .orphaned_by
                    .is_some_and(|generation| reader.generation < generation)
        })
    }

    /// Frees each slot that finality passed and no reader needs.
    fn let_go(&mut self) {
        for index in 0..self.slots.len() {
            let done = self.slots[index]
                .as_ref()
                .is_some_and(|slot| slot.entry.seq() < self.finality && !self.is_needed(slot));
            if done {
                self.slots[index] = None;
            }
        }
        let oldest = self.readers.iter().flatten().map(|reader| reader.next);
        if let Some(oldest) = oldest.min() {
            self.undelivered.retain(|mark| mark.seq >= oldest);
        }
    }

    /// Writes into the slot at the write cursor, which the caller found to have room.
    fn store(&mut self, link: L, rows: Option<R>) {
        let index = self.index(self.write);
        if let Some(oldest) = self.slots[index].take() {
            // Nobody needs it and it was not let go, so finality has not passed it: slide.
            self.finality = oldest.entry.seq().next();
            if oldest.orphaned_by.is_none() {
                self.pass(Mark {
                    seq: oldest.entry.seq(),
                    released: Released {
                        link: oldest.entry.link().clone(),
                        kind: Settled::Assumed,
                    },
                });
            }
        }
        self.slots[index] = Some(Slot {
            entry: Arc::new(Entry::new(self.write, link, self.generation, rows)),
            orphaned_by: None,
        });
        self.write = self.write.next();
        self.apply_held();
    }

    fn apply_held(&mut self) {
        if !self.left.is_empty() {
            return;
        }
        let Some(held) = &self.held else {
            return;
        };
        let found = self.revisable().find(|entry| *entry.link() == held.link);
        let Some(seq) = found.map(Entry::seq) else {
            return;
        };
        let released = held.clone();
        self.held = None;
        self.finality = seq.next();
        self.pass(Mark { seq, released });
        self.let_go();
    }

    /// Makes a live entry the anchor.
    fn pass(&mut self, anchor: Mark<L>) {
        self.anchor = anchor;
        let mut delivered = true;
        for reader in self.readers.iter_mut().flatten() {
            if reader.next > self.anchor.seq {
                reader.released = self.anchor.clone();
            } else {
                delivered = false;
            }
        }
        if !delivered {
            self.undelivered.push_back(self.anchor.clone());
        }
    }

    /// What a reader at `next` has to take back before an entry that replaces it, newest first.
    fn walk_back(&self, next: Seq, to: &L) -> Result<Vec<Arc<Entry<L, R>>>, BrokenLinks> {
        let last = next.before().and_then(|last| self.stored(last));
        let mut last = last.ok_or(BrokenLinks)?;
        let mut orphans = vec![Arc::clone(last)];
        while !last.link().same_parent(to) {
            let entries = self.slots.iter().flatten().map(|slot| &slot.entry);
            let earlier = entries.filter(|entry| entry.seq() < last.seq());
            // The nearest one: the same entry can be there twice, when its branch had returned.
            let parent = earlier
                .filter(|entry| last.link().follows(entry.link()))
                .max_by_key(|entry| entry.seq());
            last = parent.ok_or(BrokenLinks)?;
            orphans.push(Arc::clone(last));
        }
        Ok(orphans)
    }
}

/// Why [`Ring::append`] stored nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AppendRefused {
    /// The entry does not follow the newest one
    ///
    /// The source has replaced something, or the caller skipped an entry.
    #[error("the entry does not follow the newest one")]
    NotNext,

    /// The slot that the entry needs is still needed by a reader
    ///
    /// The same call succeeds once the readers have read on.
    #[error("no slot is free")]
    NoRoom,

    /// Entries of a replacement are left to write
    #[error("a replacement is not written to its end")]
    ReplaceUnfinished,
}

/// Why [`Ring::replace`] replaced nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ReplaceRefused {
    /// The parent is the newest entry, so the entries would replace nothing
    #[error("nothing comes after the parent, so nothing would be replaced")]
    NothingReplaced,

    /// The entries do not follow the parent one after the other
    ///
    /// Occurs too when there are none, and when the parent is not an entry that can be replaced
    /// after.
    #[error("the entries are not a sequence that follows the parent")]
    NotLinked,

    /// The first entry needs the slot of an entry that it orphans
    ///
    /// The readers have to retract that entry and learn of it only from the first one.
    #[error("the replacement is deeper than the ring can take back")]
    OutOfReach,

    /// Entries of an earlier replacement are left to write
    #[error("an earlier replacement is not written to its end")]
    Unfinished,
}

/// The links do not lead from the entries a reader has to the entry that replaces them
///
/// The two answers of a [`Link`] contradict each other. Nothing was retracted, because a guess
/// could not be told from a right answer downstream.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the links do not connect a replacement to the entries it replaces")]
pub struct BrokenLinks;

/// How many slots a ring has.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Length(usize);

impl Length {
    /// The number of slots.
    pub const fn get(self) -> usize {
        self.0
    }
}

impl TryFrom<usize> for Length {
    type Error = LengthError;

    /// Accepts 2 and more. A replacement needs a slot besides those of the entries it orphans, so a
    /// shorter ring could never retract anything.
    fn try_from(slots: usize) -> Result<Self, LengthError> {
        if slots < 2 {
            return Err(LengthError { slots });
        }
        Ok(Self(slots))
    }
}

/// The length is below 2
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a ring of {slots} slots is too short, the least is 2")]
pub struct LengthError {
    /// The length that was asked for.
    pub slots: usize,
}

/// A stored entry, and what became of it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Slot<L, R> {
    entry: Arc<Entry<L, R>>,
    orphaned_by: Option<Generation>,
}

impl<L, R> Slot<L, R> {
    /// The entry.
    pub fn entry(&self) -> &Entry<L, R> {
        &self.entry
    }

    /// The generation that replaced the entry, or `None` while it is live.
    pub const fn orphaned_by(&self) -> Option<Generation> {
        self.orphaned_by
    }
}

/// An entry that is or was the anchor.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Mark<L> {
    /// Its place in write order.
    pub seq: Seq,
    /// What a reader is told of it.
    pub released: Released<L>,
}

/// How far a reader is.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Cursor<L> {
    next: Seq,
    generation: Generation,
    released: Mark<L>,
}

impl<L> Cursor<L> {
    /// The entry it reads next. The one before is the last it read.
    pub const fn next(&self) -> Seq {
        self.next
    }

    /// The generation of the last entry it read.
    pub const fn generation(&self) -> Generation {
        self.generation
    }

    /// The newest anchor among the entries it read.
    pub const fn released(&self) -> &Mark<L> {
        &self.released
    }
}

/// One thing a reader is given.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Emission<L, R> {
    /// The entry it was given before is no longer part of the source.
    Retract(Arc<Entry<L, R>>),
    /// The entry is new to it.
    Insert(Arc<Entry<L, R>>),
    /// All it was given up to here is the source up to `closed`.
    Boundary {
        /// The entry just inserted.
        closed: Arc<Entry<L, R>>,
        /// The newest anchor among the entries it was given.
        released: Mark<L>,
    },
}
