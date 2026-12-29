//! The one form in which an error is logged.

use tracing::field::DebugValue;

/// The messages of everything that caused `err`, outermost first.
pub fn error_source(err: &dyn std::error::Error) -> DebugValue<Vec<String>> {
    let causes = std::iter::successors(err.source(), |cause| cause.source());
    tracing::field::debug(causes.map(ToString::to_string).collect())
}
