//! The differentiator of a source that can replace what it already delivered.
//!
//! In the terms of DBSP, a source is a relation that changes over time, and a consumer wants its
//! changes: rows with a weight, whose sum is the relation. A source that only appends needs nothing
//! for that. One that replaces its newest part has to take back rows, and a row taken back must
//! equal the row that was given, because a consumer that sums cannot see the difference.
//!
//! | Module | For |
//! |---|---|
//! | [`ring`] | Any source: keeps what was delivered for as long as it can be replaced, and hands it back negated |
//! | [`chain`] | A source that is a blockchain node: finds out what was replaced by reading blocks, and drives a ring |

pub mod chain;
pub mod ring;
