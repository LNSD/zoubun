//! The extractor from a real node to tables on disk: Anvil, JSON-RPC over HTTP, the ring and ZAIL.
//!
//! Each test has a node and a directory of its own. It first brings the tables into the situation that
//! it is about, and asserts that they are in it: a fork counts only if the replaced branch was stored,
//! and a crash only if it hit between the two steps it names. What the tables hold is then read by
//! their names, and compared with rows that are read from the node without the extractor.
//!
//! The chain changes only while the extractor waits between two looks at it, so no run depends on
//! which of the two is faster. Replies that no node gives, and the exact order of racing calls, are
//! left to the scripted node of `simulation::extractor` and of the extractor's own tests.
//!
//! A test that fails prints what was mined, with every hash, and how far each table was.

mod expected;
mod extractor;
mod forks;
mod live;
mod log;
mod restarts;
mod sharing;
mod store;
mod traces;
mod wire;
mod world;
