//! A consumer that knows the whole tree, and accepts only what the ring promises.

use arrow_array::{
    Int64Array,
    RecordBatch,
};
use zoubun_diff::ring::{
    Boundary,
    Change,
    Delta,
    Item,
};

use super::tree::{
    Id,
    ROOT,
    Rows,
    SlotLink,
    Tree,
    add,
};

/// What one reader was given so far.
pub struct Follower {
    /// Whether the root is delivered, or was there before.
    with_root: bool,
    /// The newest block whose rows are there. `None` before the root is delivered.
    tip: Option<Id>,
    /// The blocks that are there, oldest first, each as it was given.
    given: Vec<(Id, Option<RecordBatch>)>,
    sum: Rows,
    /// The last block taken back since the last boundary.
    taken_back: Option<Id>,
    /// The block whose boundary has to come next.
    open: Option<Id>,
    released: Id,
    /// The blocks in the order they were inserted.
    pub log: Vec<Id>,
}

impl Follower {
    pub fn new(with_root: bool) -> Self {
        Self {
            with_root,
            tip: (!with_root).then_some(ROOT),
            given: Vec::new(),
            sum: Rows::new(),
            taken_back: None,
            open: None,
            released: ROOT,
            log: Vec::new(),
        }
    }

    /// The newest block whose rows are there.
    pub fn tip(&self) -> Id {
        self.tip.unwrap_or(ROOT)
    }

    /// Takes one item, and returns a short name of it.
    ///
    /// # Panics
    ///
    /// When the ring does not allow the item here.
    pub fn take(&mut self, item: &Item<SlotLink>, tree: &Tree) -> String {
        match item {
            Item::Delta(delta) => {
                assert_eq!(self.open, None, "a boundary should follow an insertion");
                match delta.change() {
                    Change::Insert => self.insert(delta, tree),
                    Change::Retract => self.retract(delta, tree),
                }
            }
            Item::Boundary(boundary) => self.close(boundary, tree),
        }
    }

    /// Checks that the stream can end here.
    pub fn end(&self) {
        assert_eq!(self.open, None, "the stream should end at a boundary");
        assert_eq!(self.taken_back, None, "the stream should end at a boundary");
    }

    fn insert(&mut self, delta: &Delta<SlotLink>, tree: &Tree) -> String {
        let id = delta.link().id;
        assert_eq!(tree.parent(id), self.tip, "{id} should follow the tip");
        assert_ne!(
            self.taken_back,
            Some(id),
            "{id} should not have been taken back"
        );
        let payload = split(delta.rows(), 1);
        assert_eq!(payload.as_ref(), tree.rows(id), "{id} should have its rows");
        if let Some(rows) = &payload {
            add(&mut self.sum, rows, 1);
        }
        self.given.push((id, payload));
        self.log.push(id);
        self.tip = Some(id);
        self.taken_back = None;
        self.open = Some(id);
        format!("+{id}")
    }

    fn retract(&mut self, delta: &Delta<SlotLink>, tree: &Tree) -> String {
        let id = delta.link().id;
        let (newest, rows) = self.given.pop().expect("a retraction should have a row");
        assert_eq!(id, newest, "the newest block should be taken back first");
        assert_ne!(id, self.released, "a released block should stay");
        assert_eq!(
            split(delta.rows(), -1),
            rows,
            "{id} should be as it was given"
        );
        if let Some(rows) = &rows {
            add(&mut self.sum, rows, -1);
        }
        self.tip = tree.parent(id);
        self.taken_back = Some(id);
        format!("-{id}")
    }

    fn close(&mut self, boundary: &Boundary<SlotLink>, tree: &Tree) -> String {
        let (closed, released) = (boundary.closed.id, boundary.released.link.id);
        assert_eq!(
            self.open.take(),
            Some(closed),
            "a boundary should close its block"
        );
        assert_eq!(self.sum, tree.batch(closed, self.with_root), "at {closed}");
        let branch = tree.branch(closed);
        let place = |id| branch.iter().position(|block| *block == id);
        let before = place(self.released).expect("a released block should stay on the branch");
        let now = place(released).expect("the released block should have been given");
        assert!(
            before <= now,
            "what is released should never be fewer blocks"
        );
        self.released = released;
        format!("|{closed}<{released}")
    }
}

/// Takes the weights off, which must all be `weight`.
fn split(rows: Option<&RecordBatch>, weight: i64) -> Option<RecordBatch> {
    let rows = rows?;
    let last = rows.num_columns() - 1;
    let weights = rows.column(last).as_any().downcast_ref::<Int64Array>();
    let weights = weights.expect("the last column should be the weight");
    assert!(weights.iter().all(|found| found == Some(weight)));
    let payload = (0..last).collect::<Vec<_>>();
    Some(
        rows.project(&payload)
            .expect("the payload should come first"),
    )
}
