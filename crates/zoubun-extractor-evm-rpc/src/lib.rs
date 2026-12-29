//! Follows an EVM chain over JSON-RPC, and keeps its blocks, transactions, logs and, if configured,
//! traces in ZAIL tables.
//!
//! The future of [`new`] asks a node for blocks through a [`Client`](rpc::Client) and commits their
//! rows to the configured [tables](Config::tables), which it creates and finds again by name. The sum
//! of the weights of a table is its content on the chain as it now is. When the chain replaces blocks,
//! the rows of the old ones are committed again at -1 before the new ones at +1.
//!
//! # The tables
//!
//! A [`TableConfig`] is a name, a [kind of row](RowKind) and an Arrow schema. Each column of the schema
//! names one of the [fields](#the-fields) below and is filled with it. [`RowKind::schema`] has all of
//! them, and a schema with fewer makes a smaller table. Every schema begins with `block_num`,
//! `block_hash` and `timestamp`, and the order of the other columns is free:
//!
//! ```
//! use zoubun_extractor_evm_rpc::{
//!     RowKind,
//!     TableConfig,
//! };
//!
//! let all = RowKind::Log.schema();
//! let columns = ["block_num", "block_hash", "timestamp", "address", "topic0"];
//! let columns = columns.map(|name| all.index_of(name));
//! let columns = columns.into_iter().collect::<Result<Vec<_>, _>>()?;
//! let events = TableConfig {
//!     name: "events".parse()?,
//!     kind: RowKind::Log,
//!     schema: all.project(&columns)?.into(),
//! };
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! The configuration is turned into one plan at the start, which is logged and does not change. It has
//! the calls to make for a block and the conversions of each table. A call that no table needs is not
//! sent. A schema that names no field, gives it another type or nullability, or begins with other
//! columns stops the start with a [`PlanError`] before anything is sent or stored.
//!
//! What a node sends is checked in the same way whatever the columns are: the parts of a block have to
//! agree with each other. Only a value that no column can hold depends on them. It stops the run if a
//! table names its field.
//!
//! [`numeric`] holds the numbers that Arrow has no unsigned integer for, and [`nested`] the items of
//! the columns that are lists.
#![doc = include_str!("catalog.md")]
//!
//! # What traces need
//!
//! A table of [traces](RowKind::Trace) is optional. It needs a node that serves `trace_block`, which
//! is not a standard method: many nodes and hosted endpoints lack it, or have to be configured for it.
//! The node runs the transactions of a block again to answer it, so it also needs the state from before
//! each block that is read. For history that is an archive node.
//!
//! The start asks for the traces of the newest block, and ends with [`StartError::Traces`] if the node
//! refuses. Then no table is created. That the node has the state of an old block shows only when that
//! block is read, and ends the run if it does not.
//!
//! The rows are what the node says. Nodes differ in whether they report rewards, in the text of an error,
//! and in what they leave of the result of an entry that failed. Only two things are made equal: a
//! `selfdestruct` is stored as `suicide`, and `status` is found from the errors.
//!
//! # From the node to a table
//!
//! What was final when the tables were created is history. It is cut into
//! [ranges](Backfill::partitions), which are read side by side. The newest blocks are the tail. Both
//! are read at the same time, and committed as they come, so the newest blocks are in the tables long
//! before all of the history is.
//!
//! **Each block is asked for once**, with its receipts and traces if a table needs them, and gives the rows of all
//! tables. Each table has its own commits, so one can be ahead of another for a while.
//!
//! - **History** goes straight to the tables, at +1. A pipeline of two tasks reads each range: it
//!   asks for blocks ahead of the one that is due, has several replies decoded at once, and puts
//!   [`commit_blocks`](Backfill::commit_blocks) blocks into one commit. A late block holds back only
//!   those after it, and [`reorder_blocks`](Backfill::reorder_blocks) bounds how many wait for it.
//! - **The tail** goes through a ring for each table. The [chain module](zoubun_diff::chain) of
//!   `zoubun-diff` finds forks and says what to take back. Nothing here decides about a fork. Each
//!   block becomes one commit, also one without rows. The tails look at the chain together, in
//!   rounds, and share what a round reads. The next round reads anew, so a replaced block never comes
//!   out of memory. Between two rounds is the [`poll_interval`](Config::poll_interval), or less if
//!   the node [tells of a new head](#new-heads).
//!
//! Every queue in between is short. When commits are slow, reading waits, and a table that is slower
//! than the others holds them back. No more than [`max_requests`](rpc::Options::max_requests)
//! requests are open at a time, and no more than [`max_decodes`](rpc::Options::max_decodes) replies are
//! decoded, on [threads of their own](rpc#decoding).
//!
//! Every commit stores what is left to read after it: where the tail is, and the ranges that are not
//! finished. The number in a boundary is the lowest block that is missing. Where two ranges meet, and
//! where the history meets the tail, the hashes are compared as soon as both sides are read. If they
//! do not fit, the run ends with a [`SeamError`].
//!
//! # The start
//!
//! The first run creates the tables at [`start_block`](Config::start_block), which must be final:
//! the first block of a tail can never be taken back. A later run needs the same start block.
//!
//! # A restart
//!
//! Each table resumes at its newest commit whose last block of the tail is final and still on the
//! chain. ZAIL takes back what follows, also history that was committed after a block that is not
//! final. Then the table goes on with what that commit left. The replaced blocks are never asked for,
//! and neither is history that a table has. If even the settled commit is not on the chain, the run
//! stops before it writes to any table.
//!
//! # New heads
//!
//! With [`Options::new_heads`](rpc::Options::new_heads) the extractor also subscribes to the new heads
//! of the node. A notification starts the next round at once, and those that come during a round start
//! one more. That is all: the round reads the head and the blocks as every other does, and the poll
//! goes on underneath. A subscription that is silent, wrong or gone costs only the time to the next
//! poll.
//!
//! A subscription that ends is opened again, after waits that grow up to
//! [`max_restart_delay`](Config::max_restart_delay) and begin anew after a notification. Each end is
//! logged as a warning. If the node refuses the very first attempt, that is logged once, and the run
//! only polls. No failure of a subscription ends the run.
//!
//! # When the node is out of reach
//!
//! A request is [repeated](rpc#retries) a few times. If the node still does not answer:
//!
//! - A range of the history begins again after the last block that it handed on. Nothing is taken
//!   back, and all else goes on.
//! - The tail cannot go on alone, because its rings are lost. All tables are opened again, as
//!   after a restart.
//!
//! The first wait is one second, and each one after it is twice as long, up to
//! [`max_restart_delay`](Config::max_restart_delay). It begins anew after a commit. There is no limit
//! on the number: the extractor is still there when the node is back. Each time is logged as a warning
//! with its cause and its number. A node that comes back but does not yet call final what the tables
//! have settled is waited for in the same way, and nothing is written until it does. The tables are opened again as well when another writer has
//! committed to one, or when it is not known whether a commit counts.
//!
//! What waiting does not repair ends the run with a [`RunError`]: a reply that makes no sense, a node
//! that contradicts itself after all retries, a fork below the ring, a seam that does not fit, a
//! settled block that is not on the chain, and a store that fails otherwise. At the start, a node that
//! is out of reach, or behind what the tables have settled, is a [`StartError`].
//!
//! # Finality
//!
//! The default is the `finalized` block of the node. Only that settles a commit for good. A
//! [depth](FinalitySource::Depth), and a full ring, are assumptions: they let go of a block in memory
//! and settle nothing, so a later run can still take it back.
//!
//! # The length of the ring
//!
//! A fork that replaces more blocks than the ring still holds ends the run with
//! [`ForkBeyondRing`](zoubun_diff::chain::TailError::ForkBeyondRing). Nothing is written for it, and
//! the next run repairs the tables, at the price of reading the blocks since the settled commit
//! again. To avoid that, a ring needs:
//!
//! - the blocks between the head and the finalized one, at the most,
//! - plus one,
//! - plus the blocks of each fork that is expected in that time, because a replaced block keeps its
//!   slot for a while.
//!
//! On Ethereum the finalized block is 64 to 96 blocks behind, so 128 leaves room for forks. The ring
//! of each table holds the rows of that many blocks in memory.
//!
//! # Limits
//!
//! - The tables are not committed together. A reader can see a block in one before the others.
//! - Until the history is complete, a table has gaps between its oldest and its newest rows.
//! - After a long time without a run, the tail catches up one block after the other. Only the history
//!   of a new table is read side by side.
//! - Two extractors on the same tables are safe and of no use. They take back each other's commits.
//! - Signatures and roots are not computed again. A node that invents a consistent chain is believed.
//! - A stored table keeps its columns and not its kind of row. When a name is configured again with the
//!   same columns and another kind, rows of both kinds end up in one table.

mod backfill;
mod catalog;
mod decode;
mod extractor;
mod finality;
mod frontier;
mod heads;
mod link;
mod logging;
pub mod nested;
mod node;
pub mod numeric;
mod plan;
mod restarts;
mod resume;
mod round;
pub mod rpc;
mod table;
#[cfg(test)]
mod tests;
mod wire;
mod writer;

pub use self::{
    backfill::{
        Backfill,
        BackfillError,
    },
    extractor::{
        Config,
        PrepareError,
        RunError,
        StartError,
        TableError,
        new,
    },
    finality::FinalitySource,
    frontier::{
        SeamError,
        TokenError,
    },
    link::Link,
    plan::PlanError,
    resume::ResumePointError,
    table::{
        RowKind,
        TableConfig,
    },
};
