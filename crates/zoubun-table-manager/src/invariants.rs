//! What must hold of the registry, however its claimants are interrupted.
//!
//! Written once, over plain values. A claimant asserts them before it publishes, reading the
//! registry refuses a log that breaks them, and tests and checkers judge with the same predicates.

use std::collections::BTreeSet;

use zoubun_file_store::meta::Seq;

use crate::entry::{
    REGISTRY,
    Registration,
};

/// R-1. No name is registered twice.
pub fn names_are_unique<'a>(tables: impl IntoIterator<Item = &'a Registration>) -> bool {
    let mut seen = BTreeSet::new();
    tables.into_iter().all(|table| seen.insert(&table.name))
}

/// R-2. No group is registered twice, and none is the registry's own.
pub fn groups_are_unique<'a>(tables: impl IntoIterator<Item = &'a Registration>) -> bool {
    let mut seen = BTreeSet::from([REGISTRY]);
    tables.into_iter().all(|table| seen.insert(table.group))
}

/// R-3. The entries are numbered from 1 to the head, without a gap.
pub fn is_dense(seqs: &BTreeSet<Seq>) -> bool {
    (1..).zip(seqs).all(|(number, seq)| seq.get() == number)
}

/// R-4. What a claimant was told is what the registry says.
///
/// With R-1, all who were told a group for one name were told the same one.
pub fn told_is_registered<'a>(
    told: &Registration,
    tables: impl IntoIterator<Item = &'a Registration>,
) -> bool {
    tables.into_iter().any(|table| table == told)
}

/// The tables `read` from the log hold every one that a claimant was told of before the read began.
///
/// It needs a store whose listing shows every entry. The other rules do not: a claimant that misses
/// an entry is refused its number, but a reader that misses one takes the table for unregistered.
pub fn log_has_told<'a>(
    told: impl IntoIterator<Item = &'a Registration>,
    read: &[Registration],
) -> bool {
    let mut told = told.into_iter();
    told.all(|told| told_is_registered(told, read))
}
