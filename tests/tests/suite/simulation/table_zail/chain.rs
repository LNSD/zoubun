//! The producer: a chain of blocks whose newest ones can be replaced, read from any boundary.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    sync::{
        Arc,
        LazyLock,
    },
};

use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_table_zail::entry::Boundary;

/// A row without its weight: block, receiver, amount.
pub type Row = (u64, Arc<str>, i64);

/// A Z-set: the sum of the weights per row, without those that are 0.
pub type ZSet = BTreeMap<Row, i64>;

type Hash = u64;

/// A receiver that does not fit in one part of an upload, even compressed.
static LARGE: LazyLock<Arc<str>> = LazyLock::new(|| {
    let mut rng = ChaCha8Rng::seed_from_u64(0);
    // 7 random bits in each of 10 Mi characters: more than a part of 8 MiB.
    let text: String = (0..10 * 1024 * 1024 / 8)
        .flat_map(|_| {
            let bits: u64 = rng.random();
            (0..8).map(move |place| char::from((bits >> (8 * place)) as u8 % 128))
        })
        .collect();
    text.into()
});

#[derive(Debug, Clone)]
struct Block {
    parent: Option<Hash>,
    rows: Vec<(Row, i64)>,
}

/// Changes from one boundary to another.
#[derive(Debug, Clone)]
pub struct Changes {
    pub start: Boundary,
    pub end: Boundary,
    pub rows: Vec<(Row, i64)>,
}

/// Every block there ever was, and which of them are canonical.
#[derive(Debug, Default)]
pub struct Chain {
    blocks: BTreeMap<Hash, Block>,
    canonical: Vec<Hash>,
    finalized: usize,
    /// Blocks that were replaced while no process ran.
    replaced_unseen: BTreeSet<Hash>,
}

impl Chain {
    /// Adds a block of up to three rows, or one with a single large row.
    pub fn mine(&mut self, rng: &mut ChaCha8Rng, large: bool) {
        let number = self.canonical.len() as u64;
        // Few names, so that a block and the one that replaces it often have a row in common.
        let small = |rng: &mut ChaCha8Rng| {
            let receiver = ["alice", "bob"][rng.random_range(0..2)];
            let row = (number, receiver.into(), rng.random_range(1..3));
            (row, rng.random_range(1..3))
        };
        let rows = if large {
            let row = (number, Arc::clone(&LARGE), rng.random_range(1..3));
            vec![(row, 1)]
        } else {
            (0..rng.random_range(0..4)).map(|_| small(rng)).collect()
        };
        let hash = rng.random();
        let parent = self.canonical.last().copied();
        self.blocks.insert(hash, Block { parent, rows });
        self.canonical.push(hash);
    }

    /// Replaces the last blocks, down to one that is not final. Returns how many.
    pub fn fork(&mut self, rng: &mut ChaCha8Rng, unseen: bool) -> usize {
        let revisable = self.canonical.len() - self.finalized;
        if revisable == 0 {
            return 0;
        }
        let depth = rng.random_range(1..=revisable);
        let replaced = self.canonical.split_off(self.canonical.len() - depth);
        if unseen {
            self.replaced_unseen.extend(replaced);
        }
        for _ in 0..depth {
            self.mine(rng, false);
        }
        depth
    }

    /// Finalizes some of the blocks that are not final.
    pub fn finalize(&mut self, rng: &mut ChaCha8Rng) {
        self.finalized = rng.random_range(self.finalized..=self.canonical.len());
    }

    /// The boundary after the newest block.
    pub fn tip(&self) -> Boundary {
        self.boundary(self.canonical.len())
    }

    /// The boundary before the first block.
    pub fn origin() -> Boundary {
        Boundary {
            position: 0,
            token: None,
        }
    }

    fn boundary(&self, length: usize) -> Boundary {
        let last = length.checked_sub(1).map(|index| self.canonical[index]);
        Boundary {
            position: length as u64,
            token: last.map(|hash| hash.to_be_bytes().to_vec().into()),
        }
    }

    /// The blocks up to `boundary`, oldest first, canonical or not.
    fn path(&self, boundary: &Boundary) -> Vec<Hash> {
        let mut next = boundary.token.as_ref().map(|token| {
            let bytes = token.as_ref().try_into();
            Hash::from_be_bytes(bytes.expect("the token should be a hash"))
        });
        let mut path = Vec::new();
        while let Some(hash) = next {
            path.push(hash);
            next = self.blocks[&hash].parent;
        }
        path.reverse();
        assert_eq!(path.len() as u64, boundary.position, "a block has a number");
        path
    }

    /// Whether what was delivered up to `boundary` can no longer change.
    pub fn is_settled(&self, boundary: &Boundary) -> bool {
        let path = self.path(boundary);
        path.len() <= self.finalized && self.canonical.starts_with(&path)
    }

    /// Whether a block before `boundary` was replaced while no process ran.
    pub fn was_replaced_unseen(&self, boundary: &Boundary) -> bool {
        let mut path = self.path(boundary).into_iter();
        path.any(|hash| self.replaced_unseen.contains(&hash))
    }

    /// The rows of a stream that is read up to `boundary`.
    pub fn content(&self, boundary: &Boundary) -> ZSet {
        let path = self.path(boundary);
        sum(path.iter().flat_map(|hash| self.blocks[hash].rows.clone()))
    }

    /// The changes after `start`: the blocks to withdraw, newest first, and up to `blocks` new ones.
    ///
    /// `resumed` is where the reader began. It does not know the blocks before.
    pub fn changes(&self, start: &Boundary, resumed: &Boundary, blocks: usize) -> Option<Changes> {
        let path = self.path(start);
        let common = path.iter().zip(&self.canonical);
        let common = common.take_while(|(one, other)| one == other).count();
        assert!(
            common as u64 >= resumed.position,
            "a reader should resume at a settled boundary"
        );
        let end = (common + blocks).min(self.canonical.len());
        if common == path.len() && end == common {
            return None;
        }
        let withdrawn = path[common..].iter().rev().flat_map(|hash| {
            let rows = self.blocks[hash].rows.iter().rev();
            rows.map(|(row, weight)| (row.clone(), -weight))
        });
        let added = self.canonical[common..end].iter();
        let added = added.flat_map(|hash| self.blocks[hash].rows.clone());
        Some(Changes {
            start: start.clone(),
            end: self.boundary(end),
            rows: withdrawn.chain(added).collect(),
        })
    }
}

/// The Z-set of `rows`.
pub fn sum(rows: impl IntoIterator<Item = (Row, i64)>) -> ZSet {
    let mut sums = ZSet::new();
    for (row, weight) in rows {
        *sums.entry(row).or_insert(0) += weight;
    }
    sums.retain(|_, weight| *weight != 0);
    sums
}
