//! What happened in a test, for whoever reads its failure.

use std::sync::{
    Arc,
    Mutex,
    PoisonError,
};

/// Lines in the order of the events. Clones share them.
#[derive(Debug, Clone, Default)]
pub struct Journal(Arc<Mutex<Vec<String>>>);

impl Journal {
    /// Adds a line, unless the last one is the same.
    pub fn note(&self, event: impl std::fmt::Display) {
        // A panic elsewhere is the failure to report, not this one.
        let mut events = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let event = event.to_string();
        if events.last() != Some(&event) {
            events.push(event);
        }
    }
}

impl std::fmt::Display for Journal {
    /// Formats one event per line.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let events = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        events.iter().try_for_each(|event| writeln!(f, "  {event}"))
    }
}
