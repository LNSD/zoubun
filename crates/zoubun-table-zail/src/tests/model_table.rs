//! A table against a reference Z-set, over random histories of one writer at a time.
//!
//! The reference is the list of all changes that were asked for, summed anew for each comparison. An
//! undo is recomputed from that list and not from what the table stored.
//!
//! The input must reach a row that is there twice, a sum that returns to 0, a commit without rows, a
//! commit of several files, a resume at the head, one before it, one that undoes an undo, and a
//! second creation.

use std::{
    cell::RefCell,
    collections::BTreeSet,
    sync::Arc,
};

use object_store::{
    ObjectStore,
    memory::InMemory,
};
use proptest::{
    prelude::*,
    test_runner::{
        RngSeed,
        TestError,
        TestRunner,
    },
};
use zoubun_file_store::meta::Seq;

use super::shared::{
    Key,
    Row,
    appender,
    at,
    batch,
    create_as,
    entries,
    keyed,
    open_as,
    raw,
    reference,
    seq,
    stored_files,
    table,
};
use crate::{
    Appender,
    Batch,
    Settled,
    entry::{
        Boundary,
        Commit,
        Entry,
        Tip,
    },
    invariants,
};

const SITUATIONS: [&str; 8] = [
    "a commit of several files",
    "a commit without rows",
    "a resume at the head",
    "a resume before the head",
    "a row that is there twice",
    "a second creation",
    "a sum that returns to 0",
    "an undo that is undone",
];

#[derive(Debug, Clone)]
enum Op {
    /// The rows of each file, and which commits are reported settled.
    Append(Vec<Vec<Row>>, Settle),
    /// The writer is lost, and another one resumes at this one of the candidates.
    Restart(prop::sample::Index),
    /// The same, through a second creation, at the head.
    CreateAgain,
}

#[derive(Debug, Clone, Copy)]
enum Settle {
    Keep,
    This,
    Through(prop::sample::Index),
}

/// What the table should be. Entry `n` is at the index `n - 1`.
struct Reference {
    changes: Vec<Vec<(Key, i64)>>,
    ends: Vec<Boundary>,
    cuts: Vec<Option<u64>>,
    undoes: Vec<bool>,
    settled: u64,
}

impl Reference {
    fn head(&self) -> u64 {
        self.changes.len() as u64
    }

    fn undo_to(&mut self, target: u64) {
        let undone = &self.changes[target as usize..];
        let negated = undone.iter().rev().flatten();
        let negated = negated
            .map(|(key, weight)| (key.clone(), -weight))
            .collect();
        self.changes.push(negated);
        self.ends.push(self.ends[target as usize - 1].clone());
        self.cuts.push(None);
        self.undoes.push(true);
    }
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    // Two blocks, two receivers, one amount and small weights of both signs, so that rows meet.
    let row = (
        0..2_u64,
        prop::sample::select(vec!["alice", "bob"]),
        Just(1_i64),
        prop::sample::select(vec![-2_i64, -1, 1, 1, 2]),
    );
    let files = prop::collection::vec(prop::collection::vec(row, 1..4), 0..3);
    let settle = prop_oneof![
        6 => Just(Settle::Keep),
        1 => Just(Settle::This),
        1 => any::<prop::sample::Index>().prop_map(Settle::Through),
    ];
    let op = prop_oneof![
        6 => (files, settle).prop_map(|(files, settle)| Op::Append(files, settle)),
        3 => any::<prop::sample::Index>().prop_map(Op::Restart),
        1 => Just(Op::CreateAgain),
    ];
    prop::collection::vec(op, 1..14)
}

#[test]
fn table_with_random_histories_matches_the_reference() {
    //* Given
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 128,
        rng_seed: RngSeed::Fixed(29),
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let reached = RefCell::new(BTreeSet::new());

    //* When
    let result = runner.run(&ops(), |ops| {
        futures::executor::block_on(run(&ops, &reached))
    });

    //* Then
    if let Err(TestError::Fail(reason, input)) = result {
        panic!("{reason}\nminimal failing input: {input:#?}");
    }
    let every = BTreeSet::from(SITUATIONS);
    assert_eq!(reached.into_inner(), every, "every situation is needed");
}

async fn run(ops: &[Op], reached: &RefCell<BTreeSet<&'static str>>) -> Result<(), TestCaseError> {
    let backend: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut writer = appender(&backend, 0).await;
    let mut expected = Reference {
        changes: vec![Vec::new()],
        ends: vec![at(0)],
        cuts: vec![None],
        undoes: vec![false],
        settled: 1,
    };
    let mut position = 0;
    for (number, op) in (1..).zip(ops) {
        match op {
            Op::Append(files, settle) => {
                position += 1;
                append(&mut writer, &mut expected, files, *settle, position).await;
                reached.borrow_mut().extend(match files.len() {
                    0 => Some("a commit without rows"),
                    1 => None,
                    _ => Some("a commit of several files"),
                });
            }
            Op::Restart(choice) => {
                let opened = open_as(&backend, number).await;
                let candidates = opened.candidates().to_vec();
                let first = expected.settled;
                prop_assert_eq!(candidates.len() as u64, expected.head() - first + 1);
                for (candidate, number) in candidates.iter().zip(first..) {
                    prop_assert_eq!(candidate.0, seq(number));
                    prop_assert_eq!(&candidate.1, &expected.ends[number as usize - 1]);
                    prop_assert_eq!(candidate.2, expected.cuts[number as usize - 1]);
                }
                let target = choice.get(&candidates).0;
                let resumed = opened.resume_at(target).await;
                writer = resumed.expect("a candidate should be a resume point");
                let target = target.get();
                reached.borrow_mut().insert(if target == expected.head() {
                    "a resume at the head"
                } else {
                    "a resume before the head"
                });
                if target < expected.head() {
                    if expected.undoes[target as usize..].contains(&true) {
                        reached.borrow_mut().insert("an undo that is undone");
                    }
                    expected.undo_to(target);
                }
            }
            Op::CreateAgain => {
                let opened = create_as(&backend, number).await;
                let head = opened.head();
                let resumed = opened.resume_at(head).await;
                writer = resumed.expect("the head should be a resume point");
                reached.borrow_mut().insert("a second creation");
            }
        }
        prop_assert_eq!(writer.end(), &expected.ends[expected.ends.len() - 1]);
        compare(&backend, &expected, reached).await?;
    }
    Ok(())
}

async fn append(
    writer: &mut Appender,
    expected: &mut Reference,
    files: &[Vec<Row>],
    settle: Settle,
    position: u64,
) {
    let next = expected.head() + 1;
    let settled = match settle {
        Settle::Keep => Settled::Keep,
        Settle::This => {
            expected.settled = next;
            Settled::ThisCommit
        }
        Settle::Through(choice) => {
            let choices = expected.head() - expected.settled + 1;
            expected.settled += choice.index(choices as usize) as u64;
            Settled::Through(seq(expected.settled))
        }
    };
    let committed = writer
        .append(Batch {
            start: writer.end().clone(),
            end: at(position),
            cut: Some(position),
            rows: files.iter().map(|rows| batch(rows)).collect(),
            settled,
        })
        .await
        .expect("the only writer should succeed");
    assert_eq!(committed.seq, seq(next));
    expected.changes.push(keyed(&files.concat()));
    expected.ends.push(at(position));
    expected.cuts.push(Some(position));
    expected.undoes.push(false);
}

/// Compares every version with the reference, and judges the log with every invariant.
async fn compare(
    backend: &Arc<dyn ObjectStore>,
    expected: &Reference,
    reached: &RefCell<BTreeSet<&'static str>>,
) -> Result<(), TestCaseError> {
    let table = table(backend).await;
    prop_assert_eq!(table.head(), seq(expected.head()));
    prop_assert_eq!(table.settled(), seq(expected.settled));
    let mut stored = Vec::new();
    let mut asked = Vec::new();
    for (number, changes) in (1..).zip(&expected.changes) {
        let before = reference(&asked);
        if number > 1 {
            stored.extend(raw(&table, number - 1, number).await);
        }
        asked.extend(changes.iter().cloned());
        prop_assert_eq!(&stored, &asked, "the rows of version {}", number);
        let sums = reference(&asked);
        prop_assert!(
            invariants::sums_agree(stored.iter().cloned(), &sums),
            "Z-7 at version {number}"
        );
        if sums.values().any(|sum| *sum == 2) {
            reached.borrow_mut().insert("a row that is there twice");
        }
        if before.keys().any(|key| !sums.contains_key(key)) {
            reached.borrow_mut().insert("a sum that returns to 0");
        }
    }

    let log = entries(backend).await;
    let seqs: BTreeSet<Seq> = log.keys().copied().collect();
    let log: Vec<Entry> = log.into_values().collect();
    let Some(Entry::Create(creation)) = log.first() else {
        return Err(TestCaseError::fail("entry 1 should be the creation"));
    };
    let commits: Vec<&Commit> = log
        .iter()
        .filter_map(|entry| match entry {
            Entry::Append(commit) => Some(commit),
            Entry::Create(_) => None,
        })
        .collect();
    prop_assert!(invariants::is_chain(&log), "Z-1");
    let files = stored_files(backend).await;
    prop_assert!(
        invariants::named_files_exist(commits.iter().copied(), &files),
        "Z-2"
    );
    prop_assert!(
        invariants::no_file_named_twice(commits.iter().copied()),
        "Z-3"
    );
    prop_assert!(invariants::is_dense(&seqs), "Z-4");
    let mut tip = Tip::of_creation(creation);
    for commit in commits {
        prop_assert!(invariants::settled_advances(&tip, commit), "Z-5");
        prop_assert!(invariants::undo_spares_settled(&tip, commit), "Z-6");
        tip = tip.after(commit);
    }
    Ok(())
}
