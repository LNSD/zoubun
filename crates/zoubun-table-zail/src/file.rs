//! One file of weighted rows, written and read as Parquet.
//!
//! Neither side knows of commits. The writer turns batches into a file and the
//! [record](crate::entry::FileRecord) that a commit names it by, and the reader checks a file
//! against such a record.

mod bounds;
mod reader;
mod writer;

pub(crate) use self::writer::{
    WRITE_ROWS,
    check_rows,
};
pub use self::{
    reader::{
        FileReader,
        ReadFileError,
    },
    writer::{
        Closed,
        FileOptions,
        FileWriter,
        RowsError,
        WriteFileError,
    },
};
