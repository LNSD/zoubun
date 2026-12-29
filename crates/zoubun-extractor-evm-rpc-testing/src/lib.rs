//! Test support for `zoubun-extractor-evm-rpc`.
//!
//! [`node::ScriptedNode`] answers JSON-RPC from a [`chain::Chain`] in memory, whose newest blocks can
//! be replaced, and fails where a test or a seed says so. The rows of a block are made first and its
//! JSON from them, so what a table should hold is known without the decoder under test.
//! [`heads::ScriptedHeads`] tells of new heads, or fails to. [`logs::Logs`] has what was logged.
//! [`zset::ZSet`] is the content of a table, to compare the two.
//!
//! It is a crate of its own, used as a dev-dependency only, so that nothing here ships.

pub mod chain;
pub mod heads;
mod json;
pub mod logs;
pub mod node;
pub mod records;
pub mod tables;
pub mod zset;
