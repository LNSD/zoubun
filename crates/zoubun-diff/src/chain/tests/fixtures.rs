//! A scripted node of a chain with skipped slots, whose table is about votes.

use std::{
    collections::VecDeque,
    num::NonZeroUsize,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
    },
};

use arrow_array::{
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
use futures::FutureExt as _;
use zoubun_schema::block::BlockNum;

use crate::{
    chain::{
        Block,
        BlockLink,
        Finality,
        Head,
        Node,
        NodeError,
        OpenError,
        StartAt,
        Tail,
        TailError,
        open,
    },
    ring::{
        Change,
        Item,
        Length,
        Link,
        Options,
        Reader,
        Settled,
    },
};

/// A block of a chain that names the slot of its parent, because slots are skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotLink {
    pub slot: u64,
    pub name: &'static str,
    parent_slot: u64,
    parent: &'static str,
}

impl Link for SlotLink {
    fn follows(&self, parent: &Self) -> bool {
        self.parent == parent.name && self.parent_slot == parent.slot
    }

    fn same_parent(&self, other: &Self) -> bool {
        self.parent == other.parent && self.parent_slot == other.parent_slot
    }
}

impl BlockLink for SlotLink {
    type Identity = &'static str;

    fn position(&self) -> BlockNum {
        BlockNum::new(self.slot)
    }

    fn identity(&self) -> &'static str {
        self.name
    }
}

/// A chain as `(slot, name)`, oldest first. Each block follows the one before.
pub type Chain = &'static [(u64, &'static str)];

/// What the node serves now, and what it serves later.
#[derive(Debug, Default)]
pub struct Script {
    chain: Vec<SlotLink>,
    pub finality: Option<Finality<SlotLink>>,
    /// The chain moves to the next of these after so many more reads of a block.
    pub moves: VecDeque<(usize, Chain)>,
    /// Slots whose block is not found when asked for by slot.
    pub missing: Vec<u64>,
    pub fails: bool,
    /// The slots that blocks were read from.
    pub reads: Vec<u64>,
}

impl Script {
    pub fn serve(&mut self, chain: Chain) {
        let mut parent = (0, "none");
        self.chain.clear();
        for (slot, name) in chain {
            self.chain.push(SlotLink {
                slot: *slot,
                name,
                parent_slot: parent.0,
                parent: parent.1,
            });
            parent = (*slot, name);
        }
    }

    pub fn link(&self, name: &str) -> SlotLink {
        let link = self.chain.iter().find(|link| link.name == name);
        link.expect("the chain should have the block").clone()
    }

    fn read(&mut self, block: Option<SlotLink>) -> Result<Option<Block<SlotLink>>, NodeError> {
        self.reads.extend(block.iter().map(|link| link.slot));
        if let Some((reads, chain)) = self.moves.front_mut() {
            *reads -= 1;
            if *reads == 0 {
                let chain = *chain;
                self.moves.pop_front();
                self.serve(chain);
            }
        }
        if self.fails {
            return Err(NodeError::new(std::io::Error::other("the node is down")));
        }
        Ok(block.map(|link| Block {
            rows: rows_of(link.name),
            link,
        }))
    }
}

/// The table of votes, which has nothing of an EVM chain.
pub fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("voter", DataType::Utf8, false),
        Field::new("approves", DataType::Boolean, true),
    ]))
}

/// Two votes in each block, and none in one whose name starts with `empty`.
fn rows_of(name: &str) -> Option<RecordBatch> {
    if name.starts_with("empty") {
        return None;
    }
    let voters = StringArray::from(vec![format!("{name}-x"), format!("{name}-y")]);
    let approves = BooleanArray::from(vec![Some(true), None]);
    let columns = vec![Arc::new(voters) as _, Arc::new(approves) as _];
    Some(RecordBatch::try_new(schema(), columns).expect("the columns should fit the schema"))
}

#[derive(Debug, Clone, Default)]
pub struct FakeNode(Arc<Mutex<Script>>);

impl FakeNode {
    pub fn serving(chain: Chain) -> Self {
        let node = Self::default();
        node.script().serve(chain);
        node
    }

    pub fn script(&self) -> MutexGuard<'_, Script> {
        self.0.lock().expect("no test should panic with the script")
    }
}

impl Node for FakeNode {
    type Link = SlotLink;

    async fn head(&self) -> Result<Head<SlotLink>, NodeError> {
        let script = self.script();
        let link = script.chain.last().expect("the chain should have a block");
        Ok(Head {
            link: link.clone(),
            finality: script.finality.clone(),
        })
    }

    async fn block(&self, at: BlockNum) -> Result<Option<Block<SlotLink>>, NodeError> {
        let mut script = self.script();
        let found = script.chain.iter().find(|link| link.slot == at.get());
        let found = found.filter(|link| !script.missing.contains(&link.slot));
        let found = found.cloned();
        script.read(found)
    }

    async fn block_below(
        &self,
        below: BlockNum,
        above: BlockNum,
    ) -> Result<Option<Block<SlotLink>>, NodeError> {
        let mut script = self.script();
        let between = above.get() + 1..below.get();
        let mut found = script.chain.iter().rev();
        let found = found.find(|link| between.contains(&link.slot)).cloned();
        script.read(found)
    }
}

pub type Opened = Result<(Tail<FakeNode>, Reader<SlotLink>), OpenError<&'static str>>;

pub fn open_at(node: &FakeNode, length: usize, start: StartAt<&'static str>) -> Opened {
    let options = Options {
        length: Length::try_from(length).expect("the length should be 2 or more"),
        schema: schema(),
        readers: NonZeroUsize::MIN,
    };
    let opened = open(node.clone(), &options, start).now_or_never();
    let (tail, mut readers) = opened.expect("the fake node should not wait")?;
    Ok((tail, readers.pop().expect("there should be a reader")))
}

/// Opens a tail above a block that the consumer has.
pub fn resume(
    node: &FakeNode,
    length: usize,
    slot: u64,
    name: &'static str,
) -> (Tail<FakeNode>, Reader<SlotLink>) {
    let start = StartAt::Resumed {
        position: BlockNum::new(slot),
        identity: name,
    };
    open_at(node, length, start).expect("the start block should be on the chain")
}

/// One tick, for which the ring must have room.
pub fn tick(tail: Tail<FakeNode>) -> Result<Tail<FakeNode>, TailError<&'static str>> {
    let ticked = tail.tick().now_or_never();
    ticked.expect("the ring should have room")
}

/// Everything there is to read: `+A` and `-A` for the rows of `A`, `+A()` without rows, `|A<S` for
/// the boundary that closes `A` with `S` released, and `<S?` if that is only assumed.
pub fn read(reader: &mut Reader<SlotLink>) -> String {
    let mut output = Vec::new();
    while let Some(item) = reader.next().now_or_never() {
        let Some(item) = item.expect("the links should be sound") else {
            output.push("end".to_owned());
            break;
        };
        output.push(match item {
            Item::Delta(delta) => {
                let name = delta.link().name;
                let sign = match delta.change() {
                    Change::Insert => '+',
                    Change::Retract => '-',
                };
                let payload = delta.rows().map(|rows| {
                    let payload = rows.project(&[0, 1]);
                    payload.expect("the payload should come first")
                });
                assert_eq!(payload, rows_of(name), "the rows should be those of {name}");
                let empty = if payload.is_none() { "()" } else { "" };
                format!("{sign}{name}{empty}")
            }
            Item::Boundary(boundary) => {
                let released = boundary.released;
                let assumed = match released.kind {
                    Settled::Reported => "",
                    Settled::Assumed => "?",
                };
                let closed = boundary.closed.name;
                format!("|{closed}<{}{assumed}", released.link.name)
            }
        });
    }
    output.join(" ")
}
