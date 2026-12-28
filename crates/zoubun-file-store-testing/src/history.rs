//! What callers asked and were told, in order.

use std::collections::BTreeSet;

use bytes::Bytes;

use crate::{
    calls::{
        Object,
        Op,
        Outcome,
    },
    faults::Fate,
    snapshot::{
        ForeignName,
        Snapshot,
    },
};

/// A point in a run. A later event has a later time, and one step of a run has one time.
pub type Time = usize;

/// The time of an effect that may still come.
const FOREVER: Time = Time::MAX;

/// One call of one client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Call {
    /// The client that made it
    pub client: usize,
    /// What it asked
    pub op: Op,
    /// When it was made
    pub began: Time,
    /// When it returned and with what. `None` while it runs, and for good if its client crashed
    pub returned: Option<(Time, Outcome)>,
    /// The fates of the backend requests it made
    pub fates: Vec<Fate>,
}

impl Call {
    /// The outcome, if the call returned.
    pub fn outcome(&self) -> Option<&Outcome> {
        self.returned.as_ref().map(|(_, outcome)| outcome)
    }

    /// When the call returned `Ok` to a write or a removal.
    pub fn done(&self) -> Option<Time> {
        match &self.returned {
            Some((time, Outcome::Done)) => Some(*time),
            _ => None,
        }
    }

    /// The backend answered every request of the call.
    pub fn answered(&self) -> bool {
        self.fates.iter().all(|fate| *fate == Fate::Answer)
    }

    /// The object it writes and with what, whether or not it did.
    pub fn writes(&self) -> Option<(Object, &Bytes)> {
        match &self.op {
            Op::Write(object, content) => Some((*object, content)),
            _ => None,
        }
    }

    /// The object it removes, whether or not it did.
    pub fn removes(&self) -> Option<Object> {
        match self.op {
            Op::Remove(object) => Some(object),
            _ => None,
        }
    }

    /// The last time at which the call can still change the backend.
    ///
    /// `None` when it changed nothing and never will. Only a call that has not returned, or one of
    /// whose requests is late, can still change something.
    fn effective_until(&self) -> Option<Time> {
        let Some((time, outcome)) = &self.returned else {
            return Some(FOREVER);
        };
        if self.fates.contains(&Fate::Late) {
            return Some(FOREVER);
        }
        let refused = matches!(outcome, Outcome::Exists | Outcome::Unsupported);
        let never_applied = self.fates.iter().all(|fate| *fate == Fate::FailBefore);
        (!refused && !never_applied).then_some(*time)
    }

    /// The call may change the backend at some point from `from` to `to`.
    fn effective_within(&self, from: Time, to: Time) -> bool {
        self.began <= to && self.effective_until().is_some_and(|until| until >= from)
    }
}

/// The calls of a run and the states of its backend.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct History {
    now: Time,
    calls: Vec<Call>,
    /// Each state of the backend and when it began.
    states: Vec<(Time, Snapshot)>,
}

impl History {
    /// Starts the next step.
    pub fn tick(&mut self) {
        self.now += 1;
    }

    /// The time of the current step.
    pub fn now(&self) -> Time {
        self.now
    }

    /// Records a call, and returns its number.
    pub fn begin(&mut self, client: usize, op: Op) -> usize {
        self.calls.push(Call {
            client,
            op,
            began: self.now,
            returned: None,
            fates: Vec::new(),
        });
        self.calls.len() - 1
    }

    /// Records that `call` made backend requests with these fates.
    pub fn requested(&mut self, call: usize, fates: &[Fate]) {
        self.calls[call].fates.extend(fates);
    }

    /// Records what `call` returned.
    pub fn end(&mut self, call: usize, outcome: Outcome) {
        self.calls[call].returned = Some((self.now, outcome));
    }

    /// Records the state of the backend, if it changed.
    pub fn observe(&mut self, snapshot: &Snapshot) {
        if self.states.last().is_none_or(|(_, last)| last != snapshot) {
            self.states.push((self.now, snapshot.clone()));
        }
    }

    /// Every call, by its number.
    pub fn calls(&self) -> &[Call] {
        &self.calls
    }

    /// The states the backend was in at some point from `from` to `to`, in order.
    pub fn states_within(&self, from: Time, to: Time) -> impl Iterator<Item = &Snapshot> {
        // The state before the first change within the range counts too.
        let first = self.states.partition_point(|(time, _)| *time < from);
        self.states[first.saturating_sub(1)..]
            .iter()
            .take_while(move |(time, _)| *time <= to)
            .map(|(_, state)| state)
    }

    /// Something may have removed `object` at some point from `from` to `to`.
    pub fn may_remove(&self, object: Object, from: Time, to: Time) -> bool {
        let mut removals = self.calls.iter();
        removals.any(|call| call.removes() == Some(object) && call.effective_within(from, to))
    }

    /// Something may have created `object` at some point from `from` to `to`.
    pub fn may_create(&self, object: Object, from: Time, to: Time) -> bool {
        let mut writes = self.calls.iter();
        writes.any(|call| {
            call.writes().is_some_and(|(written, _)| written == object)
                && call.effective_within(from, to)
        })
    }

    /// `object` was there from the return of a write that is confirmed before `from`, up to `to`.
    pub fn surely_exists(&self, object: Object, from: Time, to: Time) -> bool {
        self.calls.iter().any(|call| {
            call.writes().is_some_and(|(written, _)| written == object)
                && call.done().is_some_and(|done| done < from)
                && !self.may_remove(object, call.began, to)
        })
    }

    /// `object` can have been there at some point from `from` to `to`.
    pub fn may_exist(&self, object: Object, from: Time, to: Time) -> bool {
        let removed_before = self
            .calls
            .iter()
            .filter(|call| call.removes() == Some(object))
            .filter(|call| call.done().is_some_and(|done| done < from))
            .map(|call| call.began)
            .max();
        self.may_create(object, removed_before.unwrap_or(0), to)
    }

    /// Every object that some call wrote or tried to.
    pub fn written(&self) -> BTreeSet<Object> {
        let writes = self.calls.iter().filter_map(Call::writes);
        writes.map(|(object, _)| object).collect()
    }

    /// The contents that calls offered for `object`.
    pub fn offered(&self, object: Object) -> impl Iterator<Item = &Bytes> {
        let writes = self.calls.iter().filter_map(Call::writes);
        writes
            .filter(move |(written, _)| *written == object)
            .map(|(_, content)| content)
    }

    /// The foreign objects that were there from `from` to `to` without a break.
    pub fn foreign_throughout(&self, from: Time, to: Time) -> BTreeSet<ForeignName> {
        let mut states = self.states_within(from, to);
        let first = states.next().map(|state| state.foreign.clone());
        states.fold(first.unwrap_or_default(), |common, state| {
            &common & &state.foreign
        })
    }
}
