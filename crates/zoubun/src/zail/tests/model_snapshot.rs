//! Both providers against a reference Z-set, at every version of random tables.
//!
//! The reference is the list of all changes that were asked for, summed anew for each version. An
//! undo is recomputed from that list and not from what the table stored.
//!
//! The input must reach a row that is there twice, a sum that returns to 0, a negative sum, both
//! zeros in one version, a commit without rows, a commit of several files, an undo, and an undo that
//! is undone.

use std::{
    cell::RefCell,
    collections::{
        BTreeMap,
        BTreeSet,
    },
    sync::Arc,
};

use datafusion::arrow::{
    array::{
        Array as _,
        ArrayRef,
        Float64Array,
        Int64Array,
        RecordBatch,
        StringArray,
        UInt64Array,
        cast::AsArray as _,
    },
    datatypes::{
        DataType,
        Field,
        Float64Type,
        Int64Type,
        UInt64Type,
    },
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
use zoubun_table_zail::{
    TableDeclaration,
    entry::FIRST,
    open as open_to_write,
};

use super::shared::{
    Recording,
    append,
    appender,
    open,
    parallel,
    query,
    setup,
    source,
    storage,
    weighted,
};
use crate::zail::{
    Changes,
    Snapshot,
    Version,
};

/// A row without its weight: block, receiver, and the bits of the price.
type Key = (u64, Option<String>, Option<u64>);
type Change = (Key, i64);

const SITUATIONS: [&str; 8] = [
    "a commit of several files",
    "a commit without rows",
    "a negative sum",
    "a row that is there twice",
    "a sum that returns to 0",
    "an undo",
    "an undo that is undone",
    "both zeros in one version",
];

#[derive(Debug, Clone)]
enum Op {
    /// The rows of each file.
    Append(Vec<Vec<Change>>),
    /// The writer is lost, and another one resumes at this one of the versions.
    Restart(prop::sample::Index),
}

fn ops() -> impl Strategy<Value = Vec<Op>> {
    // Few values, so that rows meet. The prices are those that a coarser equality would merge.
    let price = prop::sample::select(vec![
        None,
        Some(0.0),
        Some(-0.0),
        Some(f64::NAN),
        Some(f64::from_bits(f64::NAN.to_bits() + 1)),
    ]);
    let key = (
        0..2_u64,
        prop::sample::select(vec![None, Some("bob".to_owned())]),
        price.prop_map(|price| price.map(f64::to_bits)),
    );
    let change = (key, prop::sample::select(vec![-2_i64, -1, 1, 1, 2]));
    let files = prop::collection::vec(prop::collection::vec(change, 1..6), 0..3);
    let op = prop_oneof![
        3 => files.prop_map(Op::Append),
        1 => any::<prop::sample::Index>().prop_map(Op::Restart),
    ];
    prop::collection::vec(op, 1..8)
}

#[test]
fn scan_with_random_histories_matches_the_reference_at_every_version() {
    //* Given
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 64,
        rng_seed: RngSeed::Fixed(31),
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .expect("the runtime should start");
    let reached = RefCell::new(BTreeSet::new());

    //* When
    let result = runner.run(&ops(), |ops| runtime.block_on(run(&ops, &reached)));

    //* Then
    if let Err(TestError::Fail(reason, input)) = result {
        panic!("{reason}\nminimal failing input: {input:#?}");
    }
    let every = BTreeSet::from(SITUATIONS);
    assert_eq!(reached.into_inner(), every, "every situation is needed");
}

async fn run(ops: &[Op], reached: &RefCell<BTreeSet<&'static str>>) -> Result<(), TestCaseError> {
    let backend = Arc::new(Recording::default());
    let declared = declaration();
    let mut writer = appender(&backend, declared.clone()).await;
    // The changes of entry `n` are at the index `n - 1`. Entry 1 has none.
    let mut commits: Vec<Vec<Change>> = vec![Vec::new()];
    let mut undoes = vec![false];
    for (number, op) in (1..).zip(ops) {
        match op {
            Op::Append(files) => {
                let batches = files.iter().map(|changes| columns(changes)).collect();
                append(&mut writer, &declared.schema, batches).await;
                commits.push(files.concat());
                undoes.push(false);
                reached.borrow_mut().extend(match files.len() {
                    0 => Some("a commit without rows"),
                    1 => None,
                    _ => Some("a commit of several files"),
                });
            }
            Op::Restart(choice) => {
                let target = choice.index(commits.len());
                let opened =
                    open_to_write(storage(&backend), setup(number), &declared, &source()).await;
                let opened = opened.expect("the table should open");
                let resumed = opened.resume_at(Seq::new(target as u64 + 1)).await;
                writer = resumed.expect("nothing is settled, so every version is a resume point");
                if target + 1 < commits.len() {
                    reached.borrow_mut().insert("an undo");
                    if undoes[target + 1..].contains(&true) {
                        reached.borrow_mut().insert("an undo that is undone");
                    }
                    let undone = commits[target + 1..].iter().rev().flatten();
                    let negated = undone.map(|(key, weight)| (key.clone(), -weight));
                    commits.push(negated.collect());
                    undoes.push(true);
                }
            }
        }
    }

    let table = open(&backend).await;
    prop_assert_eq!(table.head().get(), commits.len() as u64);
    let mut before = BTreeMap::new();
    for version in 1..=commits.len() {
        let asked = commits[..version].concat();
        let expected = sums(&asked);
        note(&before, &expected, reached);
        let version = Version::At(Seq::new(version as u64));

        let snapshot = Snapshot::try_new(&table, version).expect("the version should exist");
        let snapshot = query(snapshot, parallel(), "SELECT * FROM t").await;
        let mut snapshot = changes(&snapshot.expect("the snapshot should be readable"));
        snapshot.sort();
        let once: Vec<Change> = expected.clone().into_iter().collect();
        prop_assert_eq!(snapshot, once, "the snapshot at {:?}", version);

        // Only a `NaN` is above 0 here, and the bounds that Parquet stores do not count it.
        let filtered = Snapshot::try_new(&table, version).expect("the version should exist");
        let filtered = query(filtered, parallel(), "SELECT * FROM t WHERE price > 0.0").await;
        let mut filtered = changes(&filtered.expect("the snapshot should be readable"));
        filtered.sort();
        let mut above: Vec<Change> = expected.clone().into_iter().collect();
        above.retain(|((_, _, price), _)| price.is_some_and(|bits| f64::from_bits(bits).is_nan()));
        prop_assert_eq!(filtered, above, "the filtered snapshot at {:?}", version);

        let stored = Changes::try_new(&table, FIRST, version).expect("the version should exist");
        let stored = query(stored, parallel(), "SELECT * FROM t").await;
        let stored = changes(&stored.expect("the changes should be readable"));
        prop_assert_eq!(sums(&stored), expected.clone(), "the sum at {:?}", version);
        prop_assert_eq!(stored, asked, "the changes up to {:?}", version);
        before = expected;
    }
    Ok(())
}

fn note(
    before: &BTreeMap<Key, i64>,
    now: &BTreeMap<Key, i64>,
    reached: &RefCell<BTreeSet<&'static str>>,
) {
    let mut reached = reached.borrow_mut();
    if now.values().any(|sum| *sum == 2) {
        reached.insert("a row that is there twice");
    }
    if now.values().any(|sum| *sum < 0) {
        reached.insert("a negative sum");
    }
    if before.keys().any(|key| !now.contains_key(key)) {
        reached.insert("a sum that returns to 0");
    }
    let zeros = [0.0_f64, -0.0].map(f64::to_bits);
    let has_twin = |(block, to, price): &Key| {
        *price == Some(zeros[0]) && now.contains_key(&(*block, to.clone(), Some(zeros[1])))
    };
    if now.keys().any(has_twin) {
        reached.insert("both zeros in one version");
    }
}

/// The reference Z-set.
fn sums(changes: &[Change]) -> BTreeMap<Key, i64> {
    let mut sums = BTreeMap::new();
    for (key, weight) in changes {
        *sums.entry(key.clone()).or_insert(0) += weight;
    }
    sums.retain(|_, sum| *sum != 0);
    sums
}

fn declaration() -> TableDeclaration {
    TableDeclaration {
        name: "prices".to_owned(),
        schema: weighted(vec![
            Field::new("block", DataType::UInt64, false),
            Field::new("to", DataType::Utf8, true),
            Field::new("price", DataType::Float64, true),
        ]),
        stats_columns: vec!["block".to_owned()],
    }
}

fn columns(changes: &[Change]) -> Vec<ArrayRef> {
    let keys = || changes.iter().map(|(key, _)| key);
    let weights = changes.iter().map(|(_, weight)| *weight);
    vec![
        Arc::new(UInt64Array::from_iter_values(keys().map(|key| key.0))),
        Arc::new(StringArray::from_iter(keys().map(|key| key.1.as_deref()))),
        Arc::new(Float64Array::from_iter(
            keys().map(|key| key.2.map(f64::from_bits)),
        )),
        Arc::new(Int64Array::from_iter_values(weights)),
    ]
}

fn changes(batches: &[RecordBatch]) -> Vec<Change> {
    let changes = batches.iter().flat_map(|batch| {
        let blocks = batch.column(0).as_primitive::<UInt64Type>();
        let receivers = batch.column(1).as_string::<i32>();
        let prices = batch.column(2).as_primitive::<Float64Type>();
        let weights = batch.column(3).as_primitive::<Int64Type>();
        (0..batch.num_rows()).map(|row| {
            let to = receivers
                .is_valid(row)
                .then(|| receivers.value(row).to_owned());
            let price = prices.is_valid(row).then(|| prices.value(row).to_bits());
            ((blocks.value(row), to, price), weights.value(row))
        })
    });
    changes.collect()
}
