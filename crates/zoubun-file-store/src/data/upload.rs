//! The protocol of one written file, as a pure state machine.
//!
//! [`Upload::step`] takes what happened and answers what to do next. It does no I/O and sees no
//! upstream type, so the model check runs this code through every order of answers, failures and
//! cancelled calls. The [`Writer`](super::Writer) performs the actions.

use std::{
    collections::VecDeque,
    num::NonZeroUsize,
};

use bytes::Bytes;

use super::invariants;

/// Something that happened: a call of the caller, or the answer to an [`Action`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Event {
    Write(Bytes),
    Close,
    Abort,
    /// The upload was opened.
    Opened,
    PartStored,
    /// No part has an answer yet.
    NoPartReady,
    /// The put or the completion was confirmed.
    Stored,
    /// The last action failed, or its result is unknown. Neither is ever repeated.
    Failed,
    /// The abort was answered, in any way.
    Aborted,
}

/// What to do next. Every action but [`StorePart`](Self::StorePart) and [`Answer`](Self::Answer) is
/// answered by one event.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Action {
    /// Create the file from these bytes, if no file is there.
    Put(Vec<Bytes>),
    /// Open an upload.
    Open,
    /// Start storing the next part, and go on without its answer.
    StorePart(Vec<Bytes>),
    /// Wait for the answer of any part.
    AwaitPart,
    /// Take the answer of any part that has one, without waiting.
    PollPart,
    /// Make the stored parts visible as the file.
    Complete,
    /// Give up the parts in flight and the upload.
    Abort,
    /// The caller's call is over.
    Answer(Answer),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Answer {
    Done,
    Failed,
}

/// One file while it is written.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct Upload {
    part_size: NonZeroUsize,
    max_in_flight: NonZeroUsize,
    phase: Phase,
    /// The call that has no answer yet. One that is still here when the next call comes was
    /// cancelled by its caller.
    call: Option<Call>,
    /// The bytes that are in no part yet, in the caller's own buffers.
    buffer: VecDeque<Bytes>,
    in_flight: usize,
    /// The bytes accepted from the caller.
    written: u64,
    /// The bytes given to the store in parts.
    sent: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Phase {
    /// The store was asked nothing.
    Buffering,
    Putting,
    Opening,
    /// The upload is open and every part so far was stored or is in flight.
    Open,
    Completing,
    /// Failed, aborted or completed. The store is asked nothing more, except the abort that the
    /// same step returned.
    Ended,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Call {
    Write,
    Close,
    Abort,
}

impl Upload {
    pub(crate) fn new(part_size: NonZeroUsize, max_in_flight: NonZeroUsize) -> Self {
        Self {
            part_size,
            max_in_flight,
            phase: Phase::Buffering,
            call: None,
            buffer: VecDeque::new(),
            in_flight: 0,
            written: 0,
            sent: 0,
        }
    }

    /// The bytes accepted so far.
    pub(crate) fn written(&self) -> u64 {
        self.written
    }

    /// Moves on by one event. Of the actions returned, the last one is an answer to the caller or
    /// waits for the store, and all others are [`Action::StorePart`].
    pub(crate) fn step(&mut self, event: Event) -> Vec<Action> {
        match (event, self.phase) {
            (Event::Write(chunk), _) => {
                if !self.begin(Call::Write) {
                    return self.fail();
                }
                self.written += chunk.len() as u64;
                self.buffer.push_back(chunk);
                self.advance()
            }
            (Event::Close, _) => {
                if !self.begin(Call::Close) {
                    return self.fail();
                }
                self.advance()
            }
            (Event::Abort, _) => {
                self.call = Some(Call::Abort);
                self.fail()
            }
            (Event::Opened, Phase::Opening) => {
                self.phase = Phase::Open;
                self.advance()
            }
            (Event::PartStored, Phase::Open) if self.in_flight > 0 => {
                self.in_flight -= 1;
                self.advance()
            }
            (Event::NoPartReady, Phase::Open) if self.call == Some(Call::Write) => {
                self.answer(Answer::Done)
            }
            (Event::Stored, Phase::Putting | Phase::Completing) => {
                self.phase = Phase::Ended;
                self.answer(Answer::Done)
            }
            (Event::Aborted, Phase::Ended) => self.answer_ended(),
            // An answer that nothing asked for is treated as a failure: the state no longer says
            // what the store holds, so the file must not be completed.
            (
                Event::Failed
                | Event::Opened
                | Event::PartStored
                | Event::NoPartReady
                | Event::Stored
                | Event::Aborted,
                _,
            ) => self.fail(),
        }
    }

    /// Takes a new call, unless the writer has ended or the call before was cancelled.
    ///
    /// Nobody knows how much of a cancelled call took effect. A caller that repeated its chunk would
    /// store it twice, and one that did not could lose it, so the file is given up.
    fn begin(&mut self, call: Call) -> bool {
        let cancelled = self.call.replace(call).is_some();
        !cancelled && self.phase != Phase::Ended
    }

    /// Goes as far as possible with the bytes at hand.
    fn advance(&mut self) -> Vec<Action> {
        let closing = self.call == Some(Call::Close);
        if self.phase == Phase::Buffering {
            return if self.has_part(false) {
                self.phase = Phase::Opening;
                vec![Action::Open]
            } else if closing {
                self.phase = Phase::Putting;
                vec![Action::Put(self.take_part())]
            } else {
                self.answer(Answer::Done)
            };
        }

        let mut actions = Vec::new();
        while self.has_part(closing) && self.in_flight < self.max_in_flight.get() {
            let part = self.take_part();
            self.sent += part.iter().map(|chunk| chunk.len() as u64).sum::<u64>();
            self.in_flight += 1;
            actions.push(Action::StorePart(part));
        }
        actions.push(
            if self.has_part(closing) || (closing && self.in_flight > 0) {
                Action::AwaitPart
            } else if closing {
                debug_assert!(
                    invariants::all_parts_stored(self.written, self.sent, self.in_flight),
                    "an upload should be completed only with every byte stored: {self:?}"
                );
                self.phase = Phase::Completing;
                Action::Complete
            } else {
                Action::PollPart
            },
        );
        actions
    }

    /// Ends the writer, and gives up the upload if there is one.
    fn fail(&mut self) -> Vec<Action> {
        // A failed completion may have been applied. The abort then finds no upload, and the file
        // stays whole.
        let has_upload = matches!(self.phase, Phase::Open | Phase::Completing);
        self.phase = Phase::Ended;
        self.buffer.clear();
        self.in_flight = 0;
        if has_upload {
            vec![Action::Abort]
        } else {
            self.answer_ended()
        }
    }

    /// The answer of a writer that ended without this call storing the file.
    fn answer_ended(&mut self) -> Vec<Action> {
        self.answer(match self.call {
            Some(Call::Abort) => Answer::Done,
            Some(Call::Write | Call::Close) | None => Answer::Failed,
        })
    }

    fn answer(&mut self, answer: Answer) -> Vec<Action> {
        self.call = None;
        vec![Action::Answer(answer)]
    }

    /// Whether the buffer holds a part to send. Only the last one may be short.
    fn has_part(&self, closing: bool) -> bool {
        // Not summed over the buffer: a caller that writes a few bytes at a time would pay for
        // every buffered chunk on every call.
        let buffered = self.written - self.sent;
        buffered >= self.part_size.get() as u64 || (closing && buffered > 0)
    }

    /// Cuts the next part off the buffer: a whole one, or all that is left.
    fn take_part(&mut self) -> Vec<Bytes> {
        let mut part = Vec::new();
        let mut missing = self.part_size.get();
        while missing > 0
            && let Some(mut chunk) = self.buffer.pop_front()
        {
            if chunk.len() > missing {
                self.buffer.push_front(chunk.split_off(missing));
            }
            missing -= chunk.len();
            part.push(chunk);
        }
        part
    }
}
