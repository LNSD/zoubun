//! The identities and the time of a blockchain, for the payload columns of any chain.
//!
//! Values are checked once, where they are decoded: from text, from raw bytes or from the seconds
//! of a block header. After that the type is the proof. Two identities of one width are two types,
//! so passing one for the other does not compile:
//!
//! ```compile_fail,E0308
//! # use zoubun_schema::block::{BlockHash, TxHash};
//! fn find(block: BlockHash) {}
//!
//! fn run(tx: TxHash) {
//!     find(tx);
//! }
//! ```
//!
//! [`block_num`], [`block_hash`] and [`timestamp`] are columns that every chain has. Each module has
//! the same items: `NAME`, `data_type()` and the shared `FIELD`. They are plain payload, so none is
//! [`reserved`](crate::reserved).

pub mod block_hash;
pub mod block_num;
mod fixed_bytes;
pub mod timestamp;

pub use self::{
    block_hash::BlockHash,
    block_num::BlockNum,
    fixed_bytes::{
        Address,
        Digest,
        FixedBytes,
        ParseFixedBytesError,
        TxHash,
        WidthError,
        Word,
    },
    timestamp::Timestamp,
};
