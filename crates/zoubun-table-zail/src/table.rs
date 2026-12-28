//! Reading a table: which files a version has, and their rows as they were appended.

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::TryStreamExt as _;
use zoubun_file_store::{
    data::File,
    meta::Seq,
};

use crate::{
    entry::FileRecord,
    file::{
        FileReader,
        ReadFileError,
    },
    log::Log,
    storage::{
        OpenError,
        Storage,
    },
};

/// A table as it was when it was opened or last refreshed. It never writes.
///
/// A version is the number of an entry. Version *N* is the rows of the commits up to *N*, in the
/// order of the commits, of the files in each and of the rows in those.
#[derive(Debug, Clone)]
pub struct Table {
    storage: Storage,
    log: Log,
}

impl Table {
    /// Reads the log of the table. Writes nothing.
    ///
    /// # Errors
    ///
    /// See [`OpenError`].
    pub async fn open(storage: Storage) -> Result<Self, OpenError> {
        let log = storage.read_log().await?;
        Ok(Self { storage, log })
    }

    /// The columns of the table. The last one is `_weight`.
    pub fn schema(&self) -> &SchemaRef {
        &self.log.creation().table.schema
    }

    /// The newest version.
    pub fn head(&self) -> Seq {
        self.log.tip().seq
    }

    /// The newest version that no undo commit will take back.
    pub fn settled(&self) -> Seq {
        self.log.tip().settled
    }

    /// The files that turn version `from` into version `to`, in the order of the log.
    ///
    /// # Errors
    ///
    /// [`Unknown`](ReadError::Unknown) when `to` is above the head, and
    /// [`Reversed`](ReadError::Reversed) when `from` is above `to`.
    pub fn files(&self, from: Seq, to: Seq) -> Result<Vec<FileRef>, ReadError> {
        let head = self.head();
        if to > head {
            return Err(ReadError::Unknown { version: to, head });
        }
        if from > to {
            return Err(ReadError::Reversed { from, to });
        }
        let files = self.log.commits(from, to).flat_map(|(commit, entry)| {
            entry.files.iter().map(move |record| FileRef {
                commit,
                record: record.clone(),
            })
        });
        Ok(files.collect())
    }

    /// A reader of `file`, for whoever decodes Parquet. Does no I/O.
    pub fn reader(&self, file: &FileRef) -> FileReader<File> {
        self.storage
            .reader(&file.record, SchemaRef::clone(self.schema()))
    }

    /// Reads every row of `file`, in the order stored.
    ///
    /// # Errors
    ///
    /// [`File`](ReadError::File) when the file is missing, unreadable, or not as its commit says.
    pub async fn read(&self, file: &FileRef) -> Result<Vec<RecordBatch>, ReadError> {
        let batches = self.reader(file).into_batches();
        batches
            .try_collect()
            .await
            .map_err(|source| ReadError::File {
                commit: file.commit,
                source,
            })
    }

    /// Reads the entries that were added since. The versions known before stay the same.
    ///
    /// # Errors
    ///
    /// See [`OpenError`]. The table is still usable, and can have advanced by some of the entries.
    pub async fn refresh(&mut self) -> Result<(), OpenError> {
        self.storage.extend_log(&mut self.log).await
    }
}

/// Errors returned by [`Table::files`] and [`Table::read`].
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// The version is above the head that is known here
    #[error("Version {version} does not exist: the head is {head}")]
    Unknown {
        /// The version that was asked for
        version: Seq,
        /// The newest version
        head: Seq,
    },

    /// The first version is newer than the second
    #[error("Version {from} is newer than version {to}")]
    Reversed {
        /// The version to start from
        from: Seq,
        /// The version to end at
        to: Seq,
    },

    /// The version existed and was removed
    // Never constructed: nothing removes a version yet. It is declared so that callers handle it
    // before something does.
    #[error("Version {version} is no longer retained")]
    NotRetained {
        /// The version that was asked for
        version: Seq,
    },

    /// A file of a commit cannot be read
    #[error("Failed to read a file of commit {commit}")]
    File {
        /// The commit
        commit: Seq,
        /// What is wrong with the file
        source: ReadFileError,
    },
}

/// A file of a table, and the commit that added it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FileRef {
    /// The number of the commit
    pub commit: Seq,
    /// The ID, rows, bytes and bounds of the file
    pub record: FileRecord,
}
