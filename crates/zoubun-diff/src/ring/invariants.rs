//! What must hold of every ring, in whatever order its writer and readers take their steps.
//!
//! Written once: the model check and the model test call the same predicates. A predicate judges a
//! [`Ring`] together with a [`Witness`], because the ring forgets what these are about.
//!
//! [`boundary_is_branch`] and [`retract_after_insert`] are what a reader is promised. Most of the
//! others are about slots, generations and finality, which are how the ring keeps that promise.

use std::collections::BTreeSet;

use super::{
    entry::{
        Generation,
        Seq,
    },
    link::Link,
    protocol::{
        Emission,
        Mark,
        Ring,
    },
};

/// Every invariant, with its name.
pub fn all<L: Link, R: Clone>() -> [(&'static str, Predicate<L, R>); 12] {
    [
        ("weight_in_range", weight_in_range),
        ("retract_after_insert", retract_after_insert),
        ("boundary_is_branch", boundary_is_branch),
        ("rewind_order", rewind_order),
        ("never_overwrite_needed", never_overwrite_needed),
        ("one_live_per_identity", one_live_per_identity),
        ("anchor_monotone", anchor_monotone),
        ("settle_waits", settle_waits),
        ("no_partial_withdrawal", no_partial_withdrawal),
        ("released_is_delivered", released_is_delivered),
        ("writer_is_never_stuck", writer_is_never_stuck),
        ("waits_only_if_needed", waits_only_if_needed),
    ]
}

/// Whether a ring and what it did so far are as they must be.
pub type Predicate<L, R> = fn(&Ring<L, R>, &Witness<L>) -> bool;

/// A reader's net weight for any entry is 0 or 1.
pub fn weight_in_range<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let mut weights = witness.nets.iter().flatten();
    weights.all(|weight| (0..=1).contains(weight))
}

/// A retraction is emitted only for an entry whose net is 1 at that reader.
pub fn retract_after_insert<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let Some(last) = &witness.last else {
        return true;
    };
    let mut net = last.net_before.clone();
    last.emitted.iter().all(|emitted| match *emitted {
        Emitted::Retract(seq) => {
            let held = net.get(at(seq)) == Some(&1);
            if held {
                net[at(seq)] = 0;
            }
            held
        }
        Emitted::Insert(_) | Emitted::Boundary { .. } => true,
    })
}

/// Right after a boundary, the reader's net is the branch that ends at the closed entry.
pub fn boundary_is_branch<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let Some(last) = &witness.last else {
        return true;
    };
    let Some(Emitted::Boundary { closed, .. }) = last.emitted.last() else {
        return true;
    };
    let net = &witness.nets[last.reader];
    let held = (0..net.len()).filter(|seq| net[*seq] != 0);
    let held = held.collect::<Vec<_>>();
    // From the start entry, each follows the one before, and the last one is the closed entry.
    let links = held.iter().map(|seq| &witness.written[*seq].link);
    held.first() == Some(&at(Seq::START))
        && held.last() == Some(&at(*closed))
        && links
            .clone()
            .skip(1)
            .zip(links)
            .all(|(link, before)| link.follows(before))
}

/// A reader gets retractions newest first, then one insert, then one boundary that closes it.
pub fn rewind_order<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let Some(last) = &witness.last else {
        return true;
    };
    let [retracted @ .., insert, boundary] = last.emitted.as_slice() else {
        return false;
    };
    let retracted = retracted.iter().map(|emitted| match emitted {
        Emitted::Retract(seq) => Some(*seq),
        Emitted::Insert(_) | Emitted::Boundary { .. } => None,
    });
    let Some(retracted) = retracted.collect::<Option<Vec<_>>>() else {
        return false;
    };
    retracted.is_sorted_by(|newer, older| newer > older)
        && matches!(
            (insert, boundary),
            (Emitted::Insert(inserted), Emitted::Boundary { closed, .. }) if inserted == closed
        )
}

/// No slot is let go while a reader has not read it, or has not met the generation that orphaned it.
pub fn never_overwrite_needed<L: Link, R: Clone>(ring: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let kept = ring.slots().iter().flatten().map(|slot| slot.entry().seq());
    let kept = kept.map(at).collect::<BTreeSet<_>>();
    let written = witness.written.iter().enumerate();
    let mut let_go = written.filter(|(seq, _)| !kept.contains(seq));
    let_go.all(|(seq, written)| {
        // The start entry of a resumed ring was never in a slot.
        ring.readers().iter().flatten().all(|reader| {
            at(reader.next()) > seq
                && written
                    .orphaned_by
                    .is_none_or(|generation| reader.generation() >= generation)
        })
    })
}

/// Of the entries with one identity, only the newest can be live.
pub fn one_live_per_identity<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let written = &witness.written;
    written.iter().enumerate().all(|(seq, entry)| {
        let again = written[seq + 1..].iter().any(|new| new.link == entry.link);
        !again || entry.orphaned_by.is_some()
    })
}

/// The finality cursor never moves back, and nothing at or below the anchor on the live branch is
/// retracted.
pub fn anchor_monotone<L: Link, R: Clone>(ring: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let anchor = &witness.written[at(ring.anchor().seq)];
    let mut retracted = witness.retracted();
    ring.finality() == witness.furthest
        && anchor.orphaned_by.is_none()
        && retracted.all(|seq| witness.written[at(seq)].orphaned_by.is_some())
}

/// `settle` applies only to a stored live entry, with no replacement in progress.
pub fn settle_waits<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    witness.settled.is_none_or(|settled| {
        settled.left == 0 && witness.written[at(settled.seq)].orphaned_by.is_none()
    })
}

/// Entries are only ever orphaned, and retracted, by a replacement that was taken: a refused one
/// leaves no trace.
pub fn no_partial_withdrawal<L: Link, R: Clone>(ring: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let taken = |generation| {
        let mut written = witness.written.iter();
        written.any(|written| written.generation == generation)
            || (ring.generation() == generation && ring.left().len() > 0)
    };
    let inserted = witness.last.iter().flat_map(|last| &last.emitted);
    let inserted = inserted.rev().find_map(|emitted| match emitted {
        Emitted::Insert(seq) => Some(witness.written[at(*seq)].generation),
        Emitted::Retract(_) | Emitted::Boundary { .. } => None,
    });
    let mut orphaned_by = witness.written.iter().flat_map(|w| w.orphaned_by);
    orphaned_by.all(taken)
        && witness
            .retracted()
            .all(|seq| witness.written[at(seq)].orphaned_by == inserted)
}

/// An entry that a boundary calls released has net 1 at that reader.
pub fn released_is_delivered<L: Link, R: Clone>(_: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let Some(last) = &witness.last else {
        return true;
    };
    last.emitted.iter().all(|emitted| match emitted {
        Emitted::Boundary { released, .. } => {
            let written = &witness.written[at(released.seq)];
            witness.nets[last.reader][at(released.seq)] == 1
                && written.link == released.released.link
        }
        Emitted::Retract(_) | Emitted::Insert(_) => true,
    })
}

/// Once the readers have read all there is, the next entry has room. So a writer that waits always
/// waits for a reader that can go on.
pub fn writer_is_never_stuck<L: Link, R: Clone>(ring: &Ring<L, R>, _: &Witness<L>) -> bool {
    let mut readers = ring.readers().iter().flatten();
    readers.any(|reader| reader.next() < ring.write()) || ring.has_room()
}

/// The next entry has room exactly if every reader has read the entry whose slot it takes, and does
/// not have to give that entry back any more.
pub fn waits_only_if_needed<L: Link, R: Clone>(ring: &Ring<L, R>, witness: &Witness<L>) -> bool {
    let Some(old) = witness.written.len().checked_sub(ring.slots().len()) else {
        return ring.has_room();
    };
    let is_orphan = witness.written[old].orphaned_by.is_some();
    let mut readers = ring.readers().iter().zip(&witness.nets);
    let is_free = readers.all(|(reader, net)| {
        reader.as_ref().is_none_or(|reader| {
            let is_owed = is_orphan && net[old] == 1;
            at(reader.next()) > old && !is_owed
        })
    });
    ring.has_room() == is_free
}

/// All that a ring did, which the ring itself forgets. It grows with every entry.
///
/// Call [`observe`](Self::observe) after each step of the writer, and [`record`](Self::record) after
/// each step of a reader.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Witness<L> {
    /// By place in write order.
    written: Vec<Written<L>>,
    /// The net weight of each entry at each reader, by place in write order.
    nets: Vec<Vec<i64>>,
    /// The furthest that the finality cursor ever was.
    furthest: Seq,
    anchor: Seq,
    held: bool,
    /// What the last step settled.
    settled: Option<SettledStep>,
    /// What the last step gave to a reader.
    last: Option<Drained<L>>,
}

impl<L: Link> Witness<L> {
    /// Starts beside a ring that has done nothing yet.
    pub fn new<R: Clone>(ring: &Ring<L, R>) -> Self {
        let start = Written {
            link: ring.anchor().released.link.clone(),
            generation: Generation::FIRST,
            orphaned_by: None,
        };
        let readers = ring.readers().iter().flatten();
        // A reader that resumes has the start entry already.
        let nets = readers.map(|reader| vec![i64::from(reader.next() > Seq::START)]);
        Self {
            written: vec![start],
            nets: nets.collect(),
            furthest: ring.finality(),
            anchor: ring.anchor().seq,
            held: false,
            settled: None,
            last: None,
        }
    }

    /// Notes what a step of the writer did.
    pub fn observe<R: Clone>(&mut self, ring: &Ring<L, R>) {
        let wrote = ring.write().get() > self.written.len() as u64;
        let slots = ring.slots().iter().flatten();
        let mut stored = slots.collect::<Vec<_>>();
        stored.sort_by_key(|slot| slot.entry().seq());
        for slot in stored {
            let written = Written {
                link: slot.entry().link().clone(),
                generation: slot.entry().generation(),
                orphaned_by: slot.orphaned_by(),
            };
            match self.written.get_mut(at(slot.entry().seq())) {
                Some(known) => *known = written,
                None => self.written.push(written),
            }
        }
        for net in &mut self.nets {
            net.resize(self.written.len(), 0);
        }
        self.furthest = self.furthest.max(ring.finality());

        // A slide moves the anchor too, but only to write, and it leaves what is held.
        let applied = !wrote || (self.held && ring.held().is_none());
        let moved = ring.anchor().seq != self.anchor;
        self.settled = (moved && applied).then(|| SettledStep {
            seq: ring.anchor().seq,
            left: ring.left().len(),
        });
        self.anchor = ring.anchor().seq;
        self.held = ring.held().is_some();
        self.last = None;
    }

    /// Notes what a step of `reader` gave it.
    pub fn record<R>(&mut self, reader: usize, emissions: &[Emission<L, R>]) {
        let net_before = self.nets[reader].clone();
        let emitted = emissions.iter().map(|emission| match emission {
            Emission::Retract(entry) => {
                self.nets[reader][at(entry.seq())] -= 1;
                Emitted::Retract(entry.seq())
            }
            Emission::Insert(entry) => {
                self.nets[reader][at(entry.seq())] += 1;
                Emitted::Insert(entry.seq())
            }
            Emission::Boundary { closed, released } => Emitted::Boundary {
                closed: closed.seq(),
                released: released.clone(),
            },
        });
        self.last = Some(Drained {
            reader,
            emitted: emitted.collect(),
            net_before,
        });
        self.settled = None;
    }

    /// Forgets the last step, so that states that differ in nothing else are one.
    pub fn forget_last(&mut self) {
        self.last = None;
        self.settled = None;
    }

    /// Every entry there ever was, in write order.
    pub fn written(&self) -> &[Written<L>] {
        &self.written
    }

    /// The net weight of each entry at `reader`, in write order.
    pub fn net(&self, reader: usize) -> &[i64] {
        &self.nets[reader]
    }

    /// What the last step gave to a reader, if it was a reader's.
    pub fn emitted(&self) -> &[Emitted<L>] {
        self.last.as_ref().map_or(&[], |last| &last.emitted)
    }

    /// Which entry the last step settled, and how many entries of a replacement were left then.
    pub fn settled(&self) -> Option<(Seq, usize)> {
        self.settled.map(|settled| (settled.seq, settled.left))
    }

    /// The furthest that the finality cursor ever was.
    pub const fn furthest(&self) -> Seq {
        self.furthest
    }

    fn retracted(&self) -> impl Iterator<Item = Seq> {
        self.emitted().iter().filter_map(|emitted| match emitted {
            Emitted::Retract(seq) => Some(*seq),
            Emitted::Insert(_) | Emitted::Boundary { .. } => None,
        })
    }
}

/// An entry as it was written, and what became of it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Written<L> {
    /// What the source calls it.
    pub link: L,
    /// The generation it was written under.
    pub generation: Generation,
    /// The generation that replaced it, if one did.
    pub orphaned_by: Option<Generation>,
}

/// An [`Emission`] without its rows.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Emitted<L> {
    /// See [`Emission::Retract`].
    Retract(Seq),
    /// See [`Emission::Insert`].
    Insert(Seq),
    /// See [`Emission::Boundary`].
    Boundary {
        /// The entry just inserted.
        closed: Seq,
        /// The newest anchor that the reader was given.
        released: Mark<L>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Drained<L> {
    reader: usize,
    emitted: Vec<Emitted<L>>,
    net_before: Vec<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct SettledStep {
    seq: Seq,
    /// How many entries of a replacement were left to write.
    left: usize,
}

fn at(seq: Seq) -> usize {
    // A witness holds an entry per place in memory, so no place is above a `usize`.
    seq.get() as usize
}
