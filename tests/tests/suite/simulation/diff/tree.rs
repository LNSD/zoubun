//! Every block there ever was, without bounds, and the rows of each.

use std::{
    collections::BTreeMap,
    sync::Arc,
};

use arrow_array::{
    Array as _,
    BooleanArray,
    RecordBatch,
    StringArray,
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
    SchemaRef,
};
use rand::{
    RngExt as _,
    rngs::ChaCha8Rng,
};
use zoubun_diff::{
    chain::BlockLink,
    ring::Link,
};
use zoubun_schema::block::BlockNum;

/// The place of a block in the tree.
pub type Id = usize;

/// The block that every branch starts from.
pub const ROOT: Id = 0;

/// Rows and how often each is there.
pub type Rows = BTreeMap<(String, Option<bool>), i64>;

/// A block of a chain that skips slots, and says which block it follows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotLink {
    pub id: Id,
    pub slot: u64,
    parent: Option<Id>,
}

impl Link for SlotLink {
    fn follows(&self, parent: &Self) -> bool {
        self.parent == Some(parent.id)
    }

    fn same_parent(&self, other: &Self) -> bool {
        self.parent == other.parent
    }
}

impl BlockLink for SlotLink {
    type Identity = Id;

    fn position(&self) -> BlockNum {
        BlockNum::new(self.slot)
    }

    fn identity(&self) -> Id {
        self.id
    }
}

/// The blocks of all branches. None is ever removed.
pub struct Tree(Vec<(SlotLink, Option<RecordBatch>)>);

impl Tree {
    pub fn new(rng: &mut ChaCha8Rng) -> Self {
        let root = SlotLink {
            id: ROOT,
            slot: 100,
            parent: None,
        };
        Self(vec![(root, random_rows(rng))])
    }

    /// Adds a block after `parent`, some slots further.
    pub fn grow(&mut self, parent: Id, rng: &mut ChaCha8Rng) -> Id {
        let id = self.0.len();
        let skipped = if rng.random_ratio(1, 4) {
            rng.random_range(1..3)
        } else {
            0
        };
        let link = SlotLink {
            id,
            slot: self.link(parent).slot + 1 + skipped,
            parent: Some(parent),
        };
        self.0.push((link, random_rows(rng)));
        id
    }

    pub fn link(&self, id: Id) -> &SlotLink {
        &self.0[id].0
    }

    pub fn rows(&self, id: Id) -> Option<&RecordBatch> {
        self.0[id].1.as_ref()
    }

    pub fn parent(&self, id: Id) -> Option<Id> {
        self.link(id).parent
    }

    /// The highest slot of any branch.
    pub fn highest_slot(&self) -> u64 {
        let slots = self.0.iter().map(|(link, _)| link.slot);
        slots.max().expect("the tree should have a root")
    }

    pub fn children(&self, id: Id) -> Vec<Id> {
        let children = self.0.iter().filter(|(link, _)| link.parent == Some(id));
        children.map(|(link, _)| link.id).collect()
    }

    /// The block and all before it, oldest first.
    pub fn branch(&self, id: Id) -> Vec<Id> {
        let back = std::iter::successors(Some(id), |id| self.parent(*id));
        let mut branch = back.collect::<Vec<_>>();
        branch.reverse();
        branch
    }

    /// The newest block that both branches have.
    pub fn fork_point(&self, one: Id, other: Id) -> Id {
        let (one, other) = (self.branch(one), self.branch(other));
        let shared = one.iter().zip(&other).take_while(|(a, b)| a == b);
        let shared = shared.last().expect("every branch should have the root");
        *shared.0
    }

    /// What a batch query over the branch of `id` finds.
    pub fn batch(&self, id: Id, with_root: bool) -> Rows {
        let mut rows = Rows::new();
        for id in self.branch(id) {
            if (id != ROOT || with_root)
                && let Some(batch) = self.rows(id)
            {
                add(&mut rows, batch, 1);
            }
        }
        rows
    }
}

/// A table of votes, which has nothing of an EVM chain.
pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("voter", DataType::Utf8, false),
        Field::new("approves", DataType::Boolean, true),
    ]))
}

/// Adds each row of `batch` with `weight`, and forgets a row that is there no more.
pub fn add(rows: &mut Rows, batch: &RecordBatch, weight: i64) {
    let column = |index: usize| batch.column(index).as_any();
    let voters = column(0).downcast_ref::<StringArray>();
    let voters = voters.expect("the voter should be text");
    let approves = column(1).downcast_ref::<BooleanArray>();
    let approves = approves.expect("the vote should be a flag");
    for row in 0..batch.num_rows() {
        let vote = approves.is_valid(row).then(|| approves.value(row));
        let key = (voters.value(row).to_owned(), vote);
        let sum = rows.entry(key.clone()).or_default();
        *sum += weight;
        if *sum == 0 {
            rows.remove(&key);
        }
    }
}

/// Few different rows, so that rival blocks often have the same. Some blocks have none.
fn random_rows(rng: &mut ChaCha8Rng) -> Option<RecordBatch> {
    let count = rng.random_range(0..4);
    if count == 0 {
        return None;
    }
    let voters = (0..count).map(|_| Some(format!("voter-{}", rng.random_range(0..5))));
    let voters = voters.collect::<StringArray>();
    let votes = (0..count).map(|_| [None, Some(false), Some(true)][rng.random_range(0..3)]);
    let votes = votes.collect::<BooleanArray>();
    let columns = vec![Arc::new(voters) as _, Arc::new(votes) as _];
    Some(RecordBatch::try_new(schema(), columns).expect("the columns should fit the schema"))
}
