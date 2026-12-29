//! The claim of a name, as a state machine that asks for one thing at a time.
//!
//! [`Claimant`] decides which group a name stands for. It does no I/O: the caller performs each
//! action and reports what came of it as an event.
//!
//! Two rules carry the safety. A claimant publishes only the number after a log in which it did not
//! find the name, so of all that want one name, one is registered and the others find it. And after
//! a publish whose result is unknown, the entry is read before it is written again, so a claimant
//! never takes its own entry for another's.

use bytes::Bytes;
use zoubun_file_store::{
    GroupId,
    meta::Seq,
};

use crate::{
    entry::{
        Registration,
        TableFormat,
    },
    invariants,
    registry::Registry,
};

/// How often one request is repeated after its first failure.
pub const MAX_RETRIES: u32 = 5;

/// The state of one claim. Several can run at the same time.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Claimant {
    /// The entry to register if the name is free.
    wanted: Registration,
    phase: Phase,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Phase {
    Idle,
    /// Waits for the whole log.
    ReadingLog,
    /// Waits for the outcome of a publish.
    Publishing(Attempt),
    /// Waits for the content of the entry, after a publish that did not succeed for certain.
    ReadingBack(Attempt),
    Ended,
}

/// An entry whose number and content are fixed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Attempt {
    seq: Seq,
    content: Bytes,
    /// Publishes that turned out to have written nothing.
    lost: u32,
    /// Failed reads since the last one that was answered.
    unanswered: u32,
}

/// What happened: the caller wants the name, or an action was performed.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Event {
    /// Claim the name.
    Claim,
    /// The whole log, as it was at one moment after it was asked for.
    Log(Registry),
    /// The entry was written.
    Published,
    /// The entry was there before, or may or may not have been written.
    PublishUnclear,
    /// The store has no conditional writes.
    Unsupported,
    /// The content of the entry, or `None` if there is none.
    ReadBack(Option<Bytes>),
    /// The read of the entry failed.
    Unanswered,
}

/// What the claimant wants next. The last three end the claim.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Action {
    /// Read the whole log.
    ReadLog,
    /// Claim `seq` with `content`.
    Publish {
        /// The number of the entry
        seq: Seq,
        /// Its content
        content: Bytes,
    },
    /// Read the entry with this number.
    ReadBack(Seq),
    /// The name is registered, with this group.
    Done(GroupId),
    /// The name is registered with this other format. Nothing was written.
    Refuse(TableFormat),
    /// The name was not registered, or it is not known whether it was.
    Fail(Failure),
}

/// Why a claim ended without a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Failure {
    /// The store has no conditional writes.
    Unsupported,
    /// The group that was to be registered is that of another table, or of the registry.
    GroupInUse,
    /// The entry with this number may have been written, or may still appear.
    Unresolved(Seq),
    /// The claim had ended before, or got an answer to a question it had not asked.
    Ended,
}

impl Claimant {
    /// A claim that registers `wanted`, unless its name is registered already.
    ///
    /// The group of `wanted` must be new.
    pub fn new(wanted: Registration) -> Self {
        Self {
            wanted,
            phase: Phase::Idle,
        }
    }

    /// Takes one event and says what the claimant wants next.
    pub fn step(&mut self, event: Event) -> Action {
        // The claim has ended from here on, unless a branch says how it goes on.
        match (std::mem::replace(&mut self.phase, Phase::Ended), event) {
            (Phase::Idle, Event::Claim) => self.read_log(),
            (Phase::ReadingLog, Event::Log(registry)) => self.follow(&registry),
            (Phase::Publishing(_), Event::Published) => Action::Done(self.wanted.group),
            (Phase::Publishing(attempt), Event::PublishUnclear) => self.read_back(attempt),
            (Phase::Publishing(_), Event::Unsupported) => Action::Fail(Failure::Unsupported),
            (Phase::ReadingBack(mut attempt), Event::ReadBack(found)) => match found {
                Some(content) if content == attempt.content => Action::Done(self.wanted.group),
                // Another entry has the number for good, so a publish of this attempt that is still
                // in flight can no longer be applied, and the group can be registered elsewhere.
                Some(_) => self.read_log(),
                None if attempt.lost < MAX_RETRIES => {
                    attempt.lost += 1;
                    attempt.unanswered = 0;
                    self.publish(attempt)
                }
                None => Action::Fail(Failure::Unresolved(attempt.seq)),
            },
            (Phase::ReadingBack(mut attempt), Event::Unanswered) => {
                if attempt.unanswered == MAX_RETRIES {
                    return Action::Fail(Failure::Unresolved(attempt.seq));
                }
                attempt.unanswered += 1;
                self.read_back(attempt)
            }
            // Every event by name, so that a new one does not compile until it is handled above.
            (
                _,
                Event::Claim
                | Event::Log(_)
                | Event::Published
                | Event::PublishUnclear
                | Event::Unsupported
                | Event::ReadBack(_)
                | Event::Unanswered,
            ) => Action::Fail(Failure::Ended),
        }
    }

    /// Takes the group that the name has, or publishes the entry after the head.
    fn follow(&mut self, registry: &Registry) -> Action {
        if let Some(found) = registry.find(&self.wanted.name) {
            return if found.format == self.wanted.format {
                Action::Done(found.group)
            } else {
                Action::Refuse(found.format)
            };
        }
        let after = || registry.tables().iter().chain([&self.wanted]);
        if !invariants::groups_are_unique(after()) {
            return Action::Fail(Failure::GroupInUse);
        }
        debug_assert!(
            invariants::names_are_unique(after()),
            "a name is registered once"
        );
        self.publish(Attempt {
            seq: registry.next(),
            content: self.wanted.encode(),
            lost: 0,
            unanswered: 0,
        })
    }

    fn read_log(&mut self) -> Action {
        self.phase = Phase::ReadingLog;
        Action::ReadLog
    }

    fn publish(&mut self, attempt: Attempt) -> Action {
        let action = Action::Publish {
            seq: attempt.seq,
            content: attempt.content.clone(),
        };
        self.phase = Phase::Publishing(attempt);
        action
    }

    fn read_back(&mut self, attempt: Attempt) -> Action {
        let seq = attempt.seq;
        self.phase = Phase::ReadingBack(attempt);
        Action::ReadBack(seq)
    }
}
