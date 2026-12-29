//! Which blocks a pipeline asks for next, and when it passes a reply on, as a state machine without
//! I/O.
//!
//! [`Window`] has two budgets. One is for the requests that wait for the node, or for the decode of
//! their reply. The other is for blocks that are done before a lower one. A late block uses up the
//! second and leaves the first free. The rule that carries the order: only the lowest request that was
//! not passed on is ever passed on.

use std::{
    collections::BTreeSet,
    ops::Range,
};

/// The state of one stretch of blocks. A request is named by its first block.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Window {
    limits: Limits,
    /// The block after the last one.
    end: u64,
    /// The first block that was not passed on.
    due: u64,
    /// The first block that was not asked for.
    next: u64,
    /// The requests that are not done.
    in_flight: BTreeSet<u64>,
    /// Whether the next stage takes a reply.
    has_room: bool,
}

/// How far ahead of the block that is due a pipeline may go.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Limits {
    /// The most requests that wait for an answer, or for its decode. At least 1.
    pub requests: usize,
    /// How many blocks one request asks for. At least 1.
    pub request_blocks: u64,
    /// The most blocks that are done and wait for a lower one.
    pub reorder_blocks: u64,
}

/// What happened.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Event {
    /// The pipeline begins.
    Start,
    /// The request that begins with this block is done: its reply is decoded, or it failed.
    Done(u64),
    /// The next stage takes one reply.
    Room,
}

/// What to do now, in this order.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Action {
    /// Ask for these blocks, in one request.
    Ask(Range<u64>),
    /// Pass on the reply that begins with this block. It uses up the room.
    Pass(u64),
    /// Everything was passed on.
    Finish,
}

impl Window {
    /// A window over `blocks`, of which none was asked for.
    pub const fn new(blocks: Range<u64>, limits: Limits) -> Self {
        Self {
            limits,
            end: blocks.end,
            due: blocks.start,
            next: blocks.start,
            in_flight: BTreeSet::new(),
            has_room: false,
        }
    }

    /// Notes what happened, and says what follows from it.
    pub fn step(&mut self, event: Event) -> Vec<Action> {
        match event {
            Event::Start => {}
            Event::Done(first) => {
                self.in_flight.remove(&first);
            }
            Event::Room => self.has_room = true,
        }
        let mut actions = Vec::new();
        if self.has_room && self.due < self.next && !self.in_flight.contains(&self.due) {
            actions.push(Action::Pass(self.due));
            self.has_room = false;
            self.due = self.after(self.due);
        }
        while self.may_ask() {
            let asked = self.next..self.after(self.next);
            self.in_flight.insert(asked.start);
            self.next = asked.end;
            actions.push(Action::Ask(asked));
        }
        if self.due == self.end {
            actions.push(Action::Finish);
        }
        debug_assert!(self.is_within_limits(), "{self:?} should keep its limits");
        actions
    }

    /// Every block that was asked for behind the lowest request may have to wait for it. So a place
    /// is kept for each from the start, and an answer never comes too many.
    fn may_ask(&self) -> bool {
        let behind = self.after(self.next).saturating_sub(self.after(self.due));
        self.next < self.end
            && self.in_flight.len() < self.limits.requests
            && (self.next == self.due || behind <= self.limits.reorder_blocks)
    }

    /// The first block of the request after the one that begins with `first`.
    fn after(&self, first: u64) -> u64 {
        let after = first.saturating_add(self.limits.request_blocks);
        after.min(self.end)
    }

    /// The blocks that are done and wait for a lower one.
    pub fn waiting(&self) -> u64 {
        let mut waiting = 0;
        let mut first = self.after(self.due);
        while first < self.next {
            if !self.in_flight.contains(&first) {
                waiting += self.after(first) - first;
            }
            first = self.after(first);
        }
        waiting
    }

    /// The requests that are not done.
    #[cfg(test)]
    pub const fn in_flight(&self) -> &BTreeSet<u64> {
        &self.in_flight
    }

    /// Whether neither budget is exceeded.
    pub fn is_within_limits(&self) -> bool {
        self.in_flight.len() <= self.limits.requests && self.waiting() <= self.limits.reorder_blocks
    }
}
