//! The state that the writer and the readers of one ring share, and how they wait for each other.

use std::sync::{
    Arc,
    Mutex,
    PoisonError,
};

use arrow_array::RecordBatch;
use tokio::sync::Notify;

use super::protocol::Ring;

/// One ring behind a lock that no one holds while waiting.
#[derive(Debug)]
pub struct Shared<L> {
    state: Mutex<State<L>>,
    changed: Notify,
}

#[derive(Debug)]
pub struct State<L> {
    pub ring: Ring<L, RecordBatch>,
    /// The writer is gone, so nothing more is stored.
    pub ended: bool,
}

impl<L> Shared<L> {
    pub fn new(ring: Ring<L, RecordBatch>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State { ring, ended: false }),
            changed: Notify::new(),
        })
    }

    /// Reads the state.
    pub fn read<T>(&self, read: impl FnOnce(&State<L>) -> T) -> T {
        // Only a panic in a `Link` of the source poisons the lock. The ring asks its links before
        // it changes anything, so the state is whole.
        read(&self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    /// Changes the state, and wakes everyone who waits for a change.
    pub fn change<T>(&self, change: impl FnOnce(&mut State<L>) -> T) -> T {
        // As in `read`.
        let result = change(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner));
        self.changed.notify_waiters();
        result
    }

    /// Tries a change until it gives a result, once now and once after each change by another.
    pub async fn change_when<T>(&self, mut attempt: impl FnMut(&mut State<L>) -> Option<T>) -> T {
        loop {
            // Before the attempt: a change between the attempt and the wait then ends the wait.
            let changed = self.changed.notified();
            let result = attempt(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner));
            if let Some(result) = result {
                self.changed.notify_waiters();
                return result;
            }
            changed.await;
        }
    }
}
