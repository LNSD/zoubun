//! **MAST**, the Materialized Aggregate State Table: the state of a streaming aggregate, kept so
//! that a query resumes from its last checkpoint after its worker is lost.
//!
//! A checkpoint is only as good as the input it was computed from. [`tail`] reads the revisable end
//! of a chain and withdraws every block the chain replaced, so the rows a query holds at a boundary
//! are rows the chain has. It is independent of the table and of the operators that use it.

pub mod tail;
