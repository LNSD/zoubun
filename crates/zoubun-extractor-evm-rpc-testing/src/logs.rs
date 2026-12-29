//! Everything that is logged during a test, at every level, by this workspace and by its libraries.

use std::sync::{
    Arc,
    Mutex,
    MutexGuard,
    PoisonError,
};

use tracing::{
    Event,
    Metadata,
    Subscriber,
    field::{
        Field,
        Visit,
    },
    span,
    subscriber::DefaultGuard,
};

/// The lines so far. Every clone has the same.
#[derive(Debug, Clone, Default)]
pub struct Logs(Arc<Mutex<Vec<String>>>);

impl Logs {
    /// Records what this thread logs with `tracing`, until the guard is dropped, and what the process
    /// logs with `log`.
    ///
    /// # Panics
    ///
    /// When it is called twice in a process.
    pub fn record() -> (Self, DefaultGuard) {
        let logs = Self::default();
        log::set_boxed_logger(Box::new(logs.clone())).expect("a process should record once");
        log::set_max_level(log::LevelFilter::Trace);
        let guard = tracing::subscriber::set_default(logs.clone());
        (logs, guard)
    }

    /// The lines that contain `text`. Each begins with its level and its target.
    pub fn with(&self, text: &str) -> Vec<String> {
        let lines = self.lines();
        let found = lines.iter().filter(|line| line.contains(text));
        found.cloned().collect()
    }

    fn lines(&self) -> MutexGuard<'_, Vec<String>> {
        // A panic elsewhere is the failure to report, not this one.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A line that is being put together.
struct Line(String);

impl Line {
    fn new(metadata: &Metadata<'_>) -> Self {
        Self(format!("{} {}", metadata.level(), metadata.target()))
    }
}

impl Visit for Line {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.0.push_str(&format!(" {field}={value:?}"));
    }
}

impl Subscriber for Logs {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, attributes: &span::Attributes<'_>) -> span::Id {
        let mut line = Line::new(attributes.metadata());
        attributes.record(&mut line);
        self.lines().push(line.0);
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, values: &span::Record<'_>) {
        let mut line = Line(String::new());
        values.record(&mut line);
        self.lines().push(line.0);
    }

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut line = Line::new(event.metadata());
        event.record(&mut line);
        self.lines().push(line.0);
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

impl log::Log for Logs {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }

    fn log(&self, record: &log::Record<'_>) {
        let line = format!("{} {} {}", record.level(), record.target(), record.args());
        self.lines().push(line);
    }

    fn flush(&self) {}
}
