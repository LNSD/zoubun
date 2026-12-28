//! What must hold of every table, however its writers are interrupted.
//!
//! Written once, over plain values. The writer asserts what it can know before it publishes, opening
//! a table refuses a log that breaks them, and tests and checkers judge whole histories with the
//! same predicates.

use std::collections::{
    BTreeMap,
    BTreeSet,
};

use zoubun_file_store::{
    FileId,
    meta::Seq,
};

use crate::entry::{
    Commit,
    Entry,
    Tip,
};

/// Z-1. The first entry is the creation, and every commit starts where the entry before it ends.
pub fn is_chain(entries: &[Entry]) -> bool {
    let Some((Entry::Create(creation), rest)) = entries.split_first() else {
        return false;
    };
    let mut tip = Tip::of_creation(creation);
    rest.iter().all(|entry| {
        let Entry::Append(commit) = entry else {
            return false;
        };
        let follows = continues(&tip, commit);
        tip = tip.after(commit);
        follows
    })
}

/// Z-1, for one commit after `tip`.
pub fn continues(tip: &Tip, commit: &Commit) -> bool {
    commit.start == tip.end
}

/// Z-2. Every file that a commit names exists.
pub fn named_files_exist<'a>(
    commits: impl IntoIterator<Item = &'a Commit>,
    stored: &BTreeSet<FileId>,
) -> bool {
    named(commits).all(|file| stored.contains(&file))
}

/// Z-3. No file is named twice, by two commits or by one.
pub fn no_file_named_twice<'a>(commits: impl IntoIterator<Item = &'a Commit>) -> bool {
    let mut seen = BTreeSet::new();
    named(commits).all(|file| seen.insert(file))
}

/// Z-4. The entries are numbered from 1 to the head, without a gap.
pub fn is_dense(seqs: &BTreeSet<Seq>) -> bool {
    (1..).zip(seqs).all(|(number, seq)| seq.get() == number)
}

/// Z-5. `settled` does not decrease, and does not exceed the number of its commit.
pub fn settled_advances(tip: &Tip, commit: &Commit) -> bool {
    (tip.settled..=tip.next()).contains(&commit.settled)
}

/// Z-6. An undo commit negates nothing that was settled before it.
pub fn undo_spares_settled(tip: &Tip, commit: &Commit) -> bool {
    commit.undoes.is_none_or(|undone| undone.from > tip.settled)
}

/// Z-7. The weights of the stored rows sum to the reference, which leaves out rows that sum to 0.
pub fn sums_agree<R: Ord>(
    stored: impl IntoIterator<Item = (R, i64)>,
    reference: &BTreeMap<R, i64>,
) -> bool {
    let mut sums = BTreeMap::new();
    for (row, weight) in stored {
        *sums.entry(row).or_insert(0) += weight;
    }
    sums.retain(|_, weight| *weight != 0);
    sums == *reference
}

/// Z-8. The commit `seq` directly follows every head that its writer knew when it created one of the
/// files that the commit names.
pub fn follows_known_heads(seq: Seq, known: impl IntoIterator<Item = Seq>) -> bool {
    known.into_iter().all(|head| head.get() + 1 == seq.get())
}

/// Z-9. The commit `seq` was the highest entry when its writer listed `seqs`.
pub fn is_highest(seq: Seq, seqs: &[Seq]) -> bool {
    seqs.iter().all(|other| *other <= seq)
}

fn named<'a>(commits: impl IntoIterator<Item = &'a Commit>) -> impl Iterator<Item = FileId> {
    commits
        .into_iter()
        .flat_map(|commit| &commit.files)
        .map(|record| record.file)
}
