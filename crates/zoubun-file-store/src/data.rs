//! The bytes of files, which never change once created.
//!
//! Nothing here lists or numbers anything, so a component that is given only [`Files`] cannot
//! publish or retire an entry.

mod create;
pub(crate) mod invariants;
mod reader;
pub(crate) mod upload;
mod writer;

use std::sync::Arc;

use bytes::Bytes;
use object_store::{
    ObjectStore,
    ObjectStoreExt as _,
};

pub use self::{
    create::CreateError,
    reader::{
        File,
        FileRead,
        ReadError,
    },
    writer::{
        FileWrite,
        WriteError,
        Writer,
        WriterOptions,
        Written,
    },
};
use crate::{
    keys,
    names::{
        Extension,
        FileId,
        GroupId,
    },
};

/// The files of one group that share one extension.
#[derive(Debug, Clone)]
pub struct Files {
    backend: Arc<dyn ObjectStore>,
    group: GroupId,
    extension: Extension,
}

impl Files {
    pub(crate) fn new(backend: Arc<dyn ObjectStore>, group: GroupId, extension: Extension) -> Self {
        Self {
            backend,
            group,
            extension,
        }
    }

    /// Stores `content` as the file `file`, in one conditional put.
    ///
    /// The file becomes visible with all of its bytes, or not at all.
    ///
    /// # Errors
    ///
    /// After [`Unsupported`](CreateError::Unsupported) this call wrote nothing. The same holds after
    /// [`AlreadyExists`](CreateError::AlreadyExists), but only on a backend that does not resend a
    /// conditional create; on one that does, the file may be this call's own. After
    /// [`Indeterminate`](CreateError::Indeterminate) the file may exist, or may still appear.
    pub async fn create(&self, file: FileId, content: Bytes) -> Result<(), CreateError> {
        let key = keys::file(self.group, file, &self.extension);
        create::put(self.backend.as_ref(), &key, content.into())
            .await
            .map(|_| ())
            .map_err(CreateError::of_put)
    }

    /// Starts writing `file` in chunks, with the default [`WriterOptions`]. Does no I/O.
    ///
    /// Two writers of one [`FileId`] are not told apart: see [`Writer`].
    pub fn writer(&self, file: FileId) -> Writer {
        self.writer_with(file, WriterOptions::default())
    }

    /// Starts writing `file` in chunks. Does no I/O.
    ///
    /// Two writers of one [`FileId`] are not told apart: see [`Writer`].
    pub fn writer_with(&self, file: FileId, options: WriterOptions) -> Writer {
        let key = keys::file(self.group, file, &self.extension);
        Writer::new(Arc::clone(&self.backend), key, options)
    }

    /// Finds `file` and its size. Reads none of its content.
    ///
    /// # Errors
    ///
    /// [`NotFound`](OpenError::NotFound) when no file has this ID and extension.
    pub async fn open(&self, file: FileId) -> Result<File, OpenError> {
        let key = keys::file(self.group, file, &self.extension);
        match self.backend.head(&key).await {
            Ok(object) => Ok(File::new(
                Arc::clone(&self.backend),
                key,
                object.size,
                object.e_tag,
            )),
            Err(err @ object_store::Error::NotFound { .. }) => Err(OpenError::NotFound(err)),
            Err(err) => Err(OpenError::Failed(err)),
        }
    }

    /// A reader of `file` for a caller that recorded its size. Does no I/O.
    ///
    /// Nothing is checked here. A file that does not exist is
    /// [`NotFound`](ReadError::NotFound) at the first read, and a `size` that is not the file's is
    /// not detected at all: the format that recorded it must check it.
    pub fn file(&self, file: FileId, size: u64) -> File {
        let key = keys::file(self.group, file, &self.extension);
        File::new(Arc::clone(&self.backend), key, size, None)
    }

    /// Removes `file`. A file that does not exist is `Ok`.
    ///
    /// # Errors
    ///
    /// After [`DeleteError`] the file may or may not still exist. Deleting again is safe
    /// unless another writer may have created the ID again since.
    pub async fn delete(&self, file: FileId) -> Result<(), DeleteError> {
        let key = keys::file(self.group, file, &self.extension);
        match self.backend.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(DeleteError::Indeterminate(err)),
        }
    }
}

/// Errors returned by [`Files::open`].
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// No file has this ID and extension
    #[error("The file does not exist")]
    NotFound(#[source] object_store::Error),

    /// The backend could not answer
    ///
    /// Says nothing about whether the file exists. Safe to retry.
    #[error("Failed to open the file")]
    Failed(#[source] object_store::Error),
}

/// Errors returned by [`Files::delete`].
#[derive(Debug, thiserror::Error)]
pub enum DeleteError {
    /// The backend did not confirm the removal
    ///
    /// The file may exist, and may still disappear later.
    #[error("The file may or may not have been deleted")]
    Indeterminate(#[source] object_store::Error),
}
