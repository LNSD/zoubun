//! Test support for `zoubun-file-store` and for the table formats built on it.
//!
//! [`faults::FaultStore`] is an object store in memory that loses replies, applies writes late and
//! breaks off listings, as a seed or a script tells it. [`invariants`] holds the guarantees of the
//! filesystem as predicates over [`Namespace`](zoubun_file_store::model::Namespace) and a
//! [`history::History`] of what callers observed. A simulation and a trace replay call the same
//! ones.
//!
//! It is a crate of its own, used as a dev-dependency only, so that nothing here ships and the
//! filesystem under test is the one that does.

pub mod calls;
pub mod faults;
pub mod history;
pub mod invariants;
pub mod snapshot;
