//! The guarantees of the filesystem, each written once.
//!
//! A predicate gets the filesystem as it is now and the [`History`] that led to it, and says what
//! contradicts it. It assumes that every write offers a content of its own, which is what makes a
//! misplaced one visible.
//!
//! `crates/zoubun-file-store/specs/file_store.qnt` states those that depend on the order of events,
//! under the same names in camel case.

use std::collections::BTreeSet;

use bytes::Bytes;
use zoubun_file_store::{
    GroupId,
    model::Namespace,
};

use crate::{
    calls::{
        Object,
        Op,
        Outcome,
        entries,
        files,
    },
    history::{
        Call,
        History,
        Time,
    },
    snapshot::{
        ForeignName,
        Segment,
        Snapshot,
    },
};

/// Finds what contradicts one guarantee.
pub type Invariant = fn(&Namespace, &History) -> Result<(), String>;

/// Every guarantee, with the name of its predicate.
pub const INVARIANTS: [(&str, Invariant); 11] = [
    ("create_is_exclusive", create_is_exclusive),
    ("content_is_whole", content_is_whole),
    ("files_never_change", files_never_change),
    ("writes_stay_visible", writes_stay_visible),
    ("deleted_files_are_gone", deleted_files_are_gone),
    ("listings_are_exact", listings_are_exact),
    ("handles_stay_in_their_group", handles_stay_in_their_group),
    ("publish_is_exclusive", publish_is_exclusive),
    ("entries_never_change", entries_never_change),
    ("meta_is_never_cached", meta_is_never_cached),
    ("vfs_holds_no_state", vfs_holds_no_state),
];

/// Checks every guarantee.
///
/// # Errors
///
/// All that are broken, because one fault can break several.
pub fn check(namespace: &Namespace, history: &History) -> Result<(), Violations> {
    let broken = INVARIANTS.iter().filter_map(|(name, invariant)| {
        let reason = invariant(namespace, history).err()?;
        Some(format!("{name}: {reason}"))
    });
    let broken = broken.collect::<Vec<_>>();
    if broken.is_empty() {
        Ok(())
    } else {
        Err(Violations(broken))
    }
}

/// The guarantees that [`check`] found broken.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("broken invariants:\n  {}", .0.join("\n  "))]
pub struct Violations(pub Vec<String>);

/// G-1. For one file, at most one `create` returns `Ok` until the file is deleted.
pub fn create_is_exclusive(_: &Namespace, history: &History) -> Result<(), String> {
    writes_are_exclusive(history, is_file)
}

/// G-2. What is stored, and what a read returns, is the content that one writer offered for that
/// object, or the asked range of it.
pub fn content_is_whole(namespace: &Namespace, history: &History) -> Result<(), String> {
    for object in history.written() {
        if let Some(content) = stored(namespace, object) {
            let whole = history.offered(object).any(|offered| *offered == content);
            ensure(whole, || format!("{object:?} holds {content:?}"))?;
        }
    }
    each_return(history, |call, _, outcome| {
        let (Some(object), Outcome::Content(content)) = (reads(call), outcome) else {
            return Ok(());
        };
        let whole = history.offered(object).any(|offered| match &call.op {
            Op::ReadRange(_, _, _, range) => slice(offered, range) == *content,
            _ => offered == content,
        });
        ensure(whole, || format!("{call:?} got what nobody wrote there"))
    })
}

/// G-3. A file keeps the content it was created with.
pub fn files_never_change(namespace: &Namespace, history: &History) -> Result<(), String> {
    contents_never_change(namespace, history, is_file)
}

/// G-4. After a write returns `Ok`, every later read and listing sees the object until it is
/// removed.
pub fn writes_stay_visible(namespace: &Namespace, history: &History) -> Result<(), String> {
    for object in history.written() {
        let lost = history.surely_exists(object, history.now() + 1, history.now())
            && stored(namespace, object).is_none();
        ensure(!lost, || {
            format!("{object:?} is gone and nobody removed it")
        })?;
    }
    each_return(history, |call, ended, outcome| {
        let missed = match outcome {
            Outcome::NotFound => reads(call).filter(|object| {
                // A read is of the file as it was opened.
                let since = opened_at(call, history).unwrap_or(call.began);
                history.surely_exists(*object, since, ended)
            }),
            _ => listed(call, outcome).and_then(|found| {
                let sure = history.written().into_iter().filter(|object| {
                    asks_for(&call.op, *object) && history.surely_exists(*object, call.began, ended)
                });
                sure.into_iter().find(|object| !found.has(*object))
            }),
        };
        ensure(missed.is_none(), || format!("{call:?} missed {missed:?}"))
    })
}

/// G-5. After `delete` returns `Ok`, later opens are `NotFound`, and so are reads of a file opened
/// before. A `delete` that the backend answered is `Ok`, whether or not there was a file.
pub fn deleted_files_are_gone(namespace: &Namespace, history: &History) -> Result<(), String> {
    let now = history.now();
    let deletes = history.calls().iter().filter_map(|call| {
        let file = call.removes().filter(|object| is_file(*object))?;
        Some((call, file))
    });
    for (delete, file) in deletes {
        let refused = delete.answered() && delete.returned.is_some() && delete.done().is_none();
        ensure(!refused, || format!("{delete:?} should be Ok"))?;
        let Some(done) = delete.done() else {
            continue;
        };
        let back =
            stored(namespace, file).is_some() && !history.may_create(file, delete.began, now);
        ensure(!back, || format!("{file:?} is there after {delete:?}"))?;
        each_return(history, |call, ended, outcome| {
            if reads(call) != Some(file) || call.began <= done {
                return Ok(());
            }
            let again = history.may_create(file, delete.began, ended);
            let seen = match (outcome, opened_by(call, history)) {
                (Outcome::Size(_), _) => !again,
                // What was opened before the delete stays gone, also when the ID is used again. An
                // `open` that overlaps the delete may be of the file that was created after it.
                (Outcome::Content(_), Some(opened)) => opened < delete.began || !again,
                _ => false,
            };
            ensure(!seen, || format!("{call:?} saw the file after {delete:?}"))
        })?;
    }
    Ok(())
}

/// G-6. A listing that ends cleanly has every object that existed for the whole call, and none that
/// existed at no point of it. An object with a foreign name counts: the listing cannot return it, so
/// it cannot end cleanly.
pub fn listings_are_exact(_: &Namespace, history: &History) -> Result<(), String> {
    each_return(history, |call, ended, outcome| {
        let Some(found) = listed(call, outcome) else {
            return Ok(());
        };
        for object in history.written() {
            if !asks_for(&call.op, object) {
                continue;
            }
            let missed = !found.has(object) && history.surely_exists(object, call.began, ended);
            ensure(!missed, || format!("{call:?} misses {object:?}"))?;
            let invented = found.has_named(object) && !history.may_exist(object, call.began, ended);
            ensure(!invented, || format!("{call:?} invents {object:?}"))?;
        }
        let foreign = history.foreign_throughout(call.began, ended);
        let skipped = foreign.iter().find(|name| meets(&call.op, name));
        ensure(skipped.is_none(), || {
            format!("{call:?} ended cleanly past {skipped:?}")
        })
    })
}

/// G-7. A handle reads, lists and changes its own group only.
pub fn handles_stay_in_their_group(_: &Namespace, history: &History) -> Result<(), String> {
    each_return(history, |call, ended, outcome| {
        let Some(group) = call.op.group() else {
            return Ok(());
        };
        let own = |object: Object| object.group() == group;
        let stays = match outcome {
            Outcome::Content(content) if !matches!(call.op, Op::ReadRange(..)) => {
                let mut writes = history.calls().iter().filter_map(Call::writes);
                writes.any(|(object, offered)| offered == content && own(object))
            }
            Outcome::Seqs(seqs) => seqs
                .iter()
                .all(|seq| history.written().contains(&Object::Entry(group, *seq))),
            Outcome::Files(found) => found
                .iter()
                .all(|entry| history.written().contains(&Object::File(group, entry.file))),
            // A name of another group or segment reads as foreign to this one.
            Outcome::Foreign(name) => history.states_within(call.began, ended).any(|state| {
                let mut foreign = state.foreign.iter();
                foreign.any(|placed| placed.name == *name && meets(&call.op, placed))
            }),
            _ => true,
        };
        ensure(stays, || format!("{call:?} left its group"))
    })
}

/// G-8. An outcome is one that the backend alone gives, in some state it had during the call. Only a
/// backend that fails makes a call fail.
pub fn vfs_holds_no_state(_: &Namespace, history: &History) -> Result<(), String> {
    each_return(history, |call, ended, outcome| {
        ensure(
            comes_from_the_backend(history, call, ended, outcome),
            || format!("{call:?} does not follow from the backend"),
        )
    })
}

/// L-1. For one sequence number, at most one `publish` returns `Ok` until the entry is retired.
pub fn publish_is_exclusive(_: &Namespace, history: &History) -> Result<(), String> {
    writes_are_exclusive(history, |object| !is_file(object))
}

/// L-2. An entry keeps the content it was published with, until it is retired.
pub fn entries_never_change(namespace: &Namespace, history: &History) -> Result<(), String> {
    contents_never_change(namespace, history, |object| !is_file(object))
}

/// L-3. Every `meta` call asks the backend, and answers with what it held during the call.
pub fn meta_is_never_cached(_: &Namespace, history: &History) -> Result<(), String> {
    each_return(history, |call, ended, outcome| {
        let meta = match call.op {
            Op::Write(object, _) | Op::Remove(object) => !is_file(object),
            Op::Entry(..) | Op::Seqs(_) | Op::SeqsAfter(..) | Op::List(_) | Op::Groups => true,
            Op::Open(..) | Op::Read(..) | Op::ReadRange(..) => false,
        };
        let fresh = !call.fates.is_empty() && comes_from_the_backend(history, call, ended, outcome);
        ensure(!meta || fresh, || format!("{call:?} is not fresh"))
    })
}

fn writes_are_exclusive(history: &History, kind: fn(Object) -> bool) -> Result<(), String> {
    let winners = history.calls().iter().filter_map(|call| {
        let (object, _) = call.writes().filter(|(object, _)| kind(*object))?;
        Some((call, object, call.done()?))
    });
    let winners = winners.collect::<Vec<_>>();
    for (index, (one, object, one_done)) in winners.iter().enumerate() {
        for (other, same, other_done) in &winners[index + 1..] {
            let (from, to) = (one.began.min(other.began), *one_done.max(other_done));
            let both = object == same && !history.may_remove(*object, from, to);
            ensure(!both, || format!("both {one:?} and {other:?} won"))?;
        }
    }
    Ok(())
}

fn contents_never_change(
    namespace: &Namespace,
    history: &History,
    kind: fn(Object) -> bool,
) -> Result<(), String> {
    each_return(history, |call, _, outcome| {
        let known = match (&call.op, outcome) {
            (Op::Write(object, content), Outcome::Done) => Some((*object, content)),
            (Op::Entry(group, seq), Outcome::Content(content)) => {
                Some((Object::Entry(*group, *seq), content))
            }
            (Op::Read(group, file, _), Outcome::Content(content)) => {
                Some((Object::File(*group, *file), content))
            }
            _ => None,
        };
        let Some((object, content)) = known.filter(|(object, _)| kind(*object)) else {
            return Ok(());
        };
        let now = stored(namespace, object);
        let changed = now.as_ref().is_some_and(|now| now != content)
            && !history.may_remove(object, call.began, history.now());
        ensure(!changed, || {
            format!("{now:?} replaced the content of {call:?}")
        })
    })
}

fn comes_from_the_backend(history: &History, call: &Call, ended: Time, outcome: &Outcome) -> bool {
    let states = || history.states_within(call.began, ended);
    let content = |state: &Snapshot, object| stored(&state.namespace, object);
    match (&call.op, outcome) {
        (_, Outcome::Indeterminate | Outcome::Failed | Outcome::Broken(_)) => !call.answered(),
        (Op::Write(object, offered), Outcome::Done) => {
            states().any(|state| content(state, *object).as_ref() == Some(offered))
        }
        (Op::Write(object, _), Outcome::Exists) => {
            states().any(|state| content(state, *object).is_some())
        }
        (Op::Remove(object), Outcome::Done) => {
            states().any(|state| content(state, *object).is_none())
        }
        (Op::Open(group, file), Outcome::Size(size)) => {
            let file = Object::File(*group, *file);
            states().any(|state| {
                content(state, file).is_some_and(|content| content.len() as u64 == *size)
            })
        }
        (Op::Entry(..) | Op::Open(..), Outcome::NotFound) => {
            let object = reads(call).expect("both read an object");
            states().any(|state| content(state, object).is_none())
        }
        (Op::Read(..) | Op::ReadRange(..), Outcome::NotFound) => {
            let object = reads(call).expect("both read an object");
            let opened = opened_at(call, history).expect("both are of an opened file");
            history.may_remove(object, opened, ended)
        }
        (_, Outcome::Content(read)) => {
            let object = reads(call).expect("only a read returns content");
            states().any(|state| {
                content(state, object).is_some_and(|content| match &call.op {
                    Op::ReadRange(_, _, _, range) => slice(&content, range) == *read,
                    _ => content == *read,
                })
            })
        }
        (_, Outcome::Seqs(_) | Outcome::Files(_) | Outcome::Groups(_)) => {
            let found = listed(call, outcome).expect("the outcome is a listing");
            let asked = history.written();
            let asked = asked.iter().filter(|object| asks_for(&call.op, **object));
            let mut asked = asked.copied();
            asked.all(|object| {
                let (mut present, mut absent) = (false, false);
                for state in states() {
                    let is_there = content(state, object).is_some();
                    present |= is_there;
                    absent |= !is_there;
                }
                // A group is listed when any object is there, a foreign one too.
                if matches!(found, Found::Groups(_)) {
                    absent || found.has(object)
                } else if found.has(object) {
                    present
                } else {
                    absent
                }
            })
        }
        (_, Outcome::Foreign(name)) => states().any(|state| {
            let mut foreign = state.foreign.iter();
            foreign.any(|placed| placed.name == *name && meets(&call.op, placed))
        }),
        _ => false,
    }
}

/// The objects in a listing that ended cleanly.
enum Found<'a> {
    Seqs(GroupId, &'a BTreeSet<zoubun_file_store::meta::Seq>),
    Files(GroupId, BTreeSet<zoubun_file_store::FileId>),
    Groups(&'a BTreeSet<GroupId>),
}

impl Found<'_> {
    /// The listing shows that `object` was there. One of groups shows its group.
    fn has(&self, object: Object) -> bool {
        match (self, object) {
            (Self::Groups(groups), object) => groups.contains(&object.group()),
            _ => self.has_named(object),
        }
    }

    /// The listing has the very name of `object`, which one of groups never does.
    fn has_named(&self, object: Object) -> bool {
        match (self, object) {
            (Self::Seqs(group, seqs), Object::Entry(of, seq)) => {
                *group == of && seqs.contains(&seq)
            }
            (Self::Files(group, files), Object::File(of, file)) => {
                *group == of && files.contains(&file)
            }
            _ => false,
        }
    }
}

fn listed<'a>(call: &Call, outcome: &'a Outcome) -> Option<Found<'a>> {
    match (&call.op, outcome) {
        (Op::Seqs(group) | Op::SeqsAfter(group, _), Outcome::Seqs(seqs)) => {
            Some(Found::Seqs(*group, seqs))
        }
        (Op::List(group), Outcome::Files(found)) => {
            let files = found.iter().map(|entry| entry.file).collect();
            Some(Found::Files(*group, files))
        }
        (Op::Groups, Outcome::Groups(groups)) => Some(Found::Groups(groups)),
        _ => None,
    }
}

/// `object` is in the range that a listing asks for.
fn asks_for(op: &Op, object: Object) -> bool {
    match (op, object) {
        (Op::Seqs(group), Object::Entry(of, _)) => *group == of,
        (Op::SeqsAfter(group, after), Object::Entry(of, seq)) => *group == of && seq > *after,
        (Op::List(group), Object::File(of, _)) => *group == of,
        (Op::Groups, _) => true,
        _ => false,
    }
}

/// A listing comes across the foreign object `name`.
fn meets(op: &Op, name: &ForeignName) -> bool {
    match op {
        Op::Seqs(group) => *group == name.group && name.segment == Segment::Meta,
        Op::SeqsAfter(group, after) => {
            *group == name.group
                && name.segment == Segment::Meta
                && name.name > format!("{after:020}.{}", entries())
        }
        Op::List(group) => *group == name.group && name.segment == Segment::Data,
        _ => false,
    }
}

/// The object a call reads.
fn reads(call: &Call) -> Option<Object> {
    match call.op {
        Op::Entry(group, seq) => Some(Object::Entry(group, seq)),
        Op::Open(group, file) | Op::Read(group, file, _) | Op::ReadRange(group, file, ..) => {
            Some(Object::File(group, file))
        }
        _ => None,
    }
}

/// The file that a read is of was opened no earlier: the start of that call.
fn opened_at(call: &Call, history: &History) -> Option<Time> {
    match call.op {
        Op::Read(_, _, opened) | Op::ReadRange(_, _, opened, _) => {
            Some(history.calls()[opened].began)
        }
        _ => None,
    }
}

/// The file that a read is of was opened no later: the return of that call.
fn opened_by(call: &Call, history: &History) -> Option<Time> {
    match call.op {
        Op::Read(_, _, opened) | Op::ReadRange(_, _, opened, _) => {
            let returned = history.calls()[opened].returned.as_ref();
            returned.map(|(time, _)| *time)
        }
        _ => None,
    }
}

fn is_file(object: Object) -> bool {
    matches!(object, Object::File(..))
}

/// The content of `object`, or `None` when it does not exist.
fn stored(namespace: &Namespace, object: Object) -> Option<Bytes> {
    // `NotFound` is the only error the model has for either.
    match object {
        Object::Entry(group, seq) => namespace.entry(group, &entries(), seq).ok(),
        Object::File(group, file) => namespace.read(group, &files(), file).ok(),
    }
}

/// The part of `content` that a range read returns.
fn slice(content: &Bytes, range: &std::ops::Range<u64>) -> Bytes {
    let len = content.len();
    // A bound that does not fit is past the end like any other.
    let clip = |bound: u64| usize::try_from(bound).map_or(len, |bound| bound.min(len));
    let (start, end) = (clip(range.start), clip(range.end));
    content.slice(start..end.max(start))
}

fn each_return(
    history: &History,
    mut check: impl FnMut(&Call, Time, &Outcome) -> Result<(), String>,
) -> Result<(), String> {
    history.calls().iter().try_for_each(|call| {
        let Some((ended, outcome)) = &call.returned else {
            return Ok(());
        };
        check(call, *ended, outcome)
    })
}

fn ensure(holds: bool, reason: impl FnOnce() -> String) -> Result<(), String> {
    if holds { Ok(()) } else { Err(reason()) }
}
