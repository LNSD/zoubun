//! The bytes of files, which never change once created.
//!
//! Nothing here lists or numbers anything, so a component that is given only [`Files`] cannot
//! publish or retire an entry.

use std::{
    ops::Range,
    sync::Arc,
};

use bytes::Bytes;
use object_store::{
    GetOptions,
    GetRange,
    ObjectStore,
    ObjectStoreExt as _,
    PutMode,
    path::Path,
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
        match self
            .backend
            .put_opts(&key, content.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(()),
            Err(err @ object_store::Error::AlreadyExists { .. }) => {
                Err(CreateError::AlreadyExists(err))
            }
            Err(
                err @ (object_store::Error::NotImplemented { .. }
                | object_store::Error::NotSupported { .. }),
            ) => Err(CreateError::Unsupported(err)),
            Err(err) => Err(CreateError::Indeterminate(err)),
        }
    }

    /// Finds `file` and its size. Reads none of its content.
    ///
    /// # Errors
    ///
    /// [`NotFound`](OpenError::NotFound) when no file has this ID and extension.
    pub async fn open(&self, file: FileId) -> Result<File, OpenError> {
        let key = keys::file(self.group, file, &self.extension);
        match self.backend.head(&key).await {
            Ok(object) => Ok(File {
                backend: Arc::clone(&self.backend),
                key,
                size: object.size,
                e_tag: object.e_tag,
            }),
            Err(err @ object_store::Error::NotFound { .. }) => Err(OpenError::NotFound(err)),
            Err(err) => Err(OpenError::Failed(err)),
        }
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

/// Errors returned by [`Files::create`].
#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    /// A file with this ID and extension exists
    ///
    /// This call wrote nothing, provided the backend does not resend a conditional create. It does
    /// not say who created the file: an earlier attempt of the same writer looks the same as
    /// another writer's.
    ///
    /// On a backend that resends, the file may be this call's own. Read it back and compare the
    /// content before treating the ID as used by another writer.
    #[error("The file already exists")]
    AlreadyExists(#[source] object_store::Error),

    /// The backend answered that it has no conditional create
    ///
    /// Nothing was written. No retry can succeed on this backend as it is configured.
    #[error("The backend has no conditional create")]
    Unsupported(#[source] object_store::Error),

    /// Any other failure of the write
    ///
    /// The file may exist, whole, and may still appear later.
    #[error("The file may or may not have been created")]
    Indeterminate(#[source] object_store::Error),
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

/// A file that was found by [`Files::open`].
///
/// It holds no content and does not keep the file alive: once the file is deleted, reads are
/// [`NotFound`](ReadError::NotFound).
///
/// That also holds when another file was created under the same ID since, but only on a backend that
/// returns ETags. On one that does not, reads return the bytes of the new file.
#[derive(Debug, Clone)]
pub struct File {
    backend: Arc<dyn ObjectStore>,
    key: Path,
    size: u64,
    e_tag: Option<String>,
}

impl File {
    /// The size of the content in bytes.
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Reads the whole content.
    ///
    /// # Errors
    ///
    /// [`NotFound`](ReadError::NotFound) when the file was deleted after it was opened.
    pub async fn read(self) -> Result<Bytes, ReadError> {
        self.get(None).await
    }

    /// Reads the bytes of `range`, cut off at the end of the file.
    ///
    /// # Errors
    ///
    /// [`Failed`](ReadError::Failed) when `range` is empty or starts at or after the end of the
    /// file. [`NotFound`](ReadError::NotFound) when the file was deleted after it was opened.
    pub async fn read_range(&self, range: Range<u64>) -> Result<Bytes, ReadError> {
        self.get(Some(GetRange::Bounded(range))).await
    }

    async fn get(&self, range: Option<GetRange>) -> Result<Bytes, ReadError> {
        // An ID can be created again after a delete. Without the condition, a reader that opened
        // the first file would get the bytes of the second, or some of each over two ranges.
        let options = GetOptions::new()
            .with_range(range)
            .with_if_match(self.e_tag.clone());
        let content = match self.backend.get_opts(&self.key, options).await {
            Ok(object) => object.bytes().await,
            Err(err) => Err(err),
        };
        content.map_err(|err| match err {
            object_store::Error::NotFound { .. } | object_store::Error::Precondition { .. } => {
                ReadError::NotFound(err)
            }
            _ => ReadError::Failed(err),
        })
    }
}

/// Errors returned by [`File::read`] and [`File::read_range`].
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// The file that was opened no longer exists
    #[error("The file was deleted after it was opened")]
    NotFound(#[source] object_store::Error),

    /// The backend could not return the content
    ///
    /// No part of the content is returned. Safe to retry, unless the range itself is not one the
    /// file has.
    #[error("Failed to read the file")]
    Failed(#[source] object_store::Error),
}
