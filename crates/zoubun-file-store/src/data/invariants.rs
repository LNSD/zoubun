//! What must hold of every upload, whatever fails and in whatever order the store answers.
//!
//! Written once, over plain values: the writer asserts [`all_parts_stored`] before it completes an
//! upload, and the model check and the tests on faulty backends judge what a store saw with the
//! rest.

/// Every byte that was written is in a part, and the store confirmed every part.
pub(crate) fn all_parts_stored(written: u64, sent: u64, in_flight: usize) -> bool {
    sent == written && in_flight == 0
}

/// One thing that happened at the store, in the order it happened.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum StoreEvent {
    PutAsked,
    OpenAsked,
    PartAsked,
    PartFailed,
    CompleteAsked,
    /// The writer was told that the completion succeeded.
    CompleteConfirmed,
    AbortAsked,
}

/// A file is never visible with fewer bytes than were written.
#[cfg(test)]
pub(crate) fn never_visible_short(visible: Option<&[u8]>, written: &[u8]) -> bool {
    visible.is_none_or(|visible| visible.len() >= written.len())
}

/// A completed file is the chunks in the order they were written.
#[cfg(test)]
pub(crate) fn visible_in_order(visible: Option<&[u8]>, written: &[u8]) -> bool {
    visible.is_none_or(|visible| visible == written)
}

/// Nothing is completed after a failed part.
#[cfg(test)]
pub(crate) fn nothing_completed_after_a_failed_part(events: &[StoreEvent]) -> bool {
    let mut after = events
        .iter()
        .skip_while(|event| **event != StoreEvent::PartFailed);
    !after.any(|event| matches!(event, StoreEvent::CompleteAsked | StoreEvent::PutAsked))
}

/// No call follows a completion or an abort.
#[cfg(test)]
pub(crate) fn nothing_asked_after_the_end(events: &[StoreEvent]) -> bool {
    let end = events.iter().position(|event| {
        matches!(
            event,
            StoreEvent::CompleteConfirmed | StoreEvent::AbortAsked
        )
    });
    end.is_none_or(|end| end + 1 == events.len())
}
