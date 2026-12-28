//! Model test: random steps on a ring, against a tree of entries that forgets nothing.
//!
//! The input must reach a reader that lags over two replacements, a replacement of entries with
//! equal rows, one that is written in parts, one that is refused, and a branch that returns.

use std::{
    cell::RefCell,
    collections::{
        BTreeMap,
        BTreeSet,
    },
    num::NonZeroUsize,
};

use proptest::{
    prelude::*,
    test_runner::{
        RngSeed,
        TestRunner,
    },
};

use crate::ring::{
    Length,
    Link,
    Released,
    ReplaceRefused,
    Settled,
    Start,
    invariants::{
        self,
        Witness,
    },
    protocol::{
        Emission,
        Ring,
    },
};

const SITUATIONS: [&str; 6] = [
    "a branch returns",
    "a reader lags over two replacements",
    "a replacement is refused",
    "a replacement is written in parts",
    "a reported entry waits to be stored",
    "equal rows are replaced",
];

/// A block as a chain has it: its own number and that of its parent.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Node {
    id: u16,
    parent: u16,
}

impl Link for Node {
    fn follows(&self, parent: &Self) -> bool {
        self.parent == parent.id
    }

    fn same_parent(&self, other: &Self) -> bool {
        self.parent == other.parent
    }
}

/// Every node there ever was, with its parent and its rows. The rows take few values, so that
/// different nodes often have the same.
#[derive(Debug, Default)]
struct Tree {
    nodes: BTreeMap<u16, (u16, Option<u8>)>,
}

impl Tree {
    /// The sum of the rows from the start up to `id`, without the start.
    fn sum(&self, mut id: u16) -> BTreeMap<u8, i64> {
        let mut sum = BTreeMap::new();
        while let Some((parent, rows)) = self.nodes.get(&id) {
            if let Some(rows) = rows {
                *sum.entry(*rows).or_default() += 1;
            }
            id = *parent;
        }
        sum
    }

    fn depth(&self, mut id: u16) -> usize {
        let mut depth = 0;
        while let Some((parent, _)) = self.nodes.get(&id) {
            depth += 1;
            id = *parent;
        }
        depth
    }

    /// The last `count` nodes up to `id`, oldest first.
    fn path(&self, mut id: u16, count: usize) -> Vec<(Node, Option<u8>)> {
        let mut path = Vec::new();
        while path.len() < count
            && let Some((parent, rows)) = self.nodes.get(&id)
        {
            let parent = *parent;
            path.push((Node { id, parent }, *rows));
            id = parent;
        }
        path.reverse();
        path
    }

    fn grow(&mut self, parent: u16, rows: Option<u8>) -> u16 {
        // The start is 0, which is not in the map.
        let id = u16::try_from(self.nodes.len() + 1).expect("the tree should stay small");
        self.nodes.insert(id, (parent, rows));
        id
    }
}

#[derive(Debug, Clone)]
enum Step {
    Append(Option<u8>),
    /// Goes back by some entries and forward on new ones.
    Fork(usize, Vec<Option<u8>>),
    /// Goes to a branch there was before.
    Return(prop::sample::Index),
    WriteLeft,
    Settle(prop::sample::Index, Settled),
    Drain(usize),
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let rows = || prop::option::weighted(0.8, 0..2_u8);
    let kind = prop_oneof![Just(Settled::Reported), Just(Settled::Assumed)];
    let step = prop_oneof![
        4 => rows().prop_map(Step::Append),
        2 => (1..4_usize, prop::collection::vec(rows(), 1..4))
            .prop_map(|(back, new)| Step::Fork(back, new)),
        1 => any::<prop::sample::Index>().prop_map(Step::Return),
        4 => Just(Step::WriteLeft),
        1 => (any::<prop::sample::Index>(), kind).prop_map(|(node, kind)| Step::Settle(node, kind)),
        8 => (0..3_usize).prop_map(Step::Drain),
    ];
    prop::collection::vec(step, 1..60)
}

#[test]
fn ring_with_random_steps_matches_the_tree() {
    //* Given
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 2_000,
        rng_seed: RngSeed::Fixed(23),
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let reached = RefCell::new(BTreeSet::new());

    //* When
    let result = runner.run(
        &(2..7_usize, 1..4_usize, steps()),
        |(length, readers, steps)| {
            run(length, readers, &steps, &mut reached.borrow_mut());
            Ok(())
        },
    );

    //* Then
    result.expect("the ring should match the tree");
    let reached = reached.into_inner();
    assert_eq!(reached, BTreeSet::from(SITUATIONS));
}

fn run(length: usize, readers: usize, steps: &[Step], reached: &mut BTreeSet<&'static str>) {
    let start = Released {
        link: Node { id: 0, parent: 0 },
        kind: Settled::Reported,
    };
    let mut ring = Ring::<Node, u8>::new(
        Length::try_from(length).expect("the length should be 2 or more"),
        Start::Resumed(start),
        NonZeroUsize::new(readers).expect("there should be a reader"),
    );
    let mut witness = Witness::new(&ring);
    let mut tree = Tree::default();
    // The end of the branch that the source has now, which the ring may still have to write.
    let mut tip = 0;
    let mut sums = vec![BTreeMap::<u8, i64>::new(); readers];
    let mut stored = BTreeSet::new();

    for step in steps {
        let drained = match step {
            Step::Drain(reader) if *reader < readers => {
                let before = ring.readers()[*reader].clone();
                let emissions = ring.drain(*reader).expect("the links should be sound");
                let behind = before
                    .is_some_and(|cursor| ring.generation().get() > cursor.generation().get() + 1);
                emissions.map(|emissions| (*reader, emissions, behind))
            }
            Step::Drain(_) => None,
            Step::Append(rows) if ring.left().len() == 0 && ring.has_room() => {
                let parent = tip;
                tip = tree.grow(parent, *rows);
                let link = Node { id: tip, parent };
                ring.append(&link, rows).expect("it should be next");
                None
            }
            Step::Append(_) => None,
            Step::Fork(back, new) => {
                let mut parent = tip;
                for _ in 0..*back {
                    parent = tree.nodes.get(&parent).map_or(0, |(parent, _)| *parent);
                }
                let count = new.len();
                let mut end = parent;
                for rows in new {
                    end = tree.grow(end, *rows);
                }
                if replace(&mut ring, tree.path(end, count), reached) {
                    tip = end;
                }
                None
            }
            Step::Return(node) if !tree.nodes.is_empty() => {
                let end = node.index(tree.nodes.len()) + 1;
                let end = u16::try_from(end).expect("the tree should stay small");
                // The shortest part of its branch that leaves what is live.
                let forks = (1..=tree.depth(end)).map(|count| tree.path(end, count));
                let entries = forks
                    .take_while(|path| ring.newest() != &path[0].0)
                    .find(|path| ring.find(&path[0].0).is_some());
                if let Some(entries) = entries
                    && replace(&mut ring, entries, reached)
                {
                    tip = end;
                }
                None
            }
            Step::Return(_) => None,
            Step::WriteLeft => {
                let wrote = ring.write_left();
                if wrote && ring.left().len() > 0 && !ring.has_room() {
                    reached.insert("a replacement is written in parts");
                }
                None
            }
            Step::Settle(node, kind) if !tree.nodes.is_empty() => {
                let id = u16::try_from(node.index(tree.nodes.len()) + 1);
                let id = id.expect("the tree should stay small");
                let link = tree.path(id, 1)[0].0.clone();
                // A chain never replaces what it reported, so report only what stays.
                let on_branch = tree.path(tip, usize::MAX).iter().any(|(l, _)| *l == link);
                if on_branch {
                    ring.settle(Released { link, kind: *kind });
                    if ring.held().is_some() {
                        reached.insert("a reported entry waits to be stored");
                    }
                }
                None
            }
            Step::Settle(..) => None,
        };

        if let Some((reader, emissions, behind)) = drained {
            let closed = apply(&mut sums[reader], &emissions, reached);
            assert_eq!(
                sums[reader],
                tree.sum(closed),
                "at the boundary of {closed}"
            );
            if behind && matches!(emissions[0], Emission::Retract(_)) {
                reached.insert("a reader lags over two replacements");
            }
            witness.record(reader, &emissions);
        } else {
            witness.observe(&ring);
            let last = witness.written().last();
            if let Some(last) = last
                && !stored.insert((witness.written().len(), last.link.id))
            {
                // The same entry as after the step before: nothing was written.
            } else if let Some(last) = last
                && stored.iter().filter(|(_, id)| *id == last.link.id).count() > 1
            {
                reached.insert("a branch returns");
            }
        }
        for (name, holds) in invariants::all() {
            assert!(holds(&ring, &witness), "{name} should hold: {ring:?}");
        }
    }
}

fn replace(
    ring: &mut Ring<Node, u8>,
    entries: Vec<(Node, Option<u8>)>,
    reached: &mut BTreeSet<&'static str>,
) -> bool {
    let Some(parent) = ring.find(&entries[0].0) else {
        return false;
    };
    let before = ring.clone();
    match ring.replace(parent, entries) {
        Ok(()) => true,
        Err(refused) => {
            assert_eq!(*ring, before, "a refusal should change nothing");
            if refused == ReplaceRefused::OutOfReach {
                reached.insert("a replacement is refused");
            }
            false
        }
    }
}

/// Adds what a reader was given to what it had. Returns the node that was closed.
fn apply(
    sum: &mut BTreeMap<u8, i64>,
    emissions: &[Emission<Node, u8>],
    reached: &mut BTreeSet<&'static str>,
) -> u16 {
    let mut retracted = Vec::new();
    for emission in emissions {
        let (entry, weight) = match emission {
            Emission::Retract(entry) => (entry, -1),
            Emission::Insert(entry) => (entry, 1),
            Emission::Boundary { closed, .. } => {
                if retracted.windows(2).any(|pair| pair[0] == pair[1]) {
                    reached.insert("equal rows are replaced");
                }
                return closed.link().id;
            }
        };
        if let Some(rows) = entry.rows() {
            let count = sum.entry(*rows).or_default();
            *count += weight;
            assert!(*count >= 0, "{rows} should not be taken back twice");
            if *count == 0 {
                sum.remove(rows);
            }
            if weight < 0 {
                retracted.push(*rows);
            }
        }
    }
    panic!("a drain should end in a boundary: {emissions:?}")
}
