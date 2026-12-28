//! Reading one file, by ranges or whole.
//!
//! Every request goes through one conditional read, so that a reader never mixes the bytes of two
//! files that had the same ID.

use std::{
    ops::Range,
    sync::{
        Arc,
        OnceLock,
    },
};

use bytes::Bytes;
use object_store::{
    GetOptions,
    GetRange,
    OBJECT_STORE_COALESCE_DEFAULT,
    ObjectStore,
    coalesce_ranges,
    path::Path,
};

/// The bytes of one immutable file, wherever they are kept.
///
/// A table format builds its own reader on this trait, and does not see whether a cache or the
/// backend answers.
pub trait FileRead: Send + Sync {
    /// The size of the content in bytes.
    fn size(&self) -> u64;

    /// Reads the bytes of `range`, cut off at the end of the file.
    ///
    /// # Errors
    ///
    /// [`Failed`](ReadError::Failed) when `range` is empty or starts at or after the end of the
    /// file. [`NotFound`](ReadError::NotFound) when the file is gone or was replaced.
    fn read_range(
        &self,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Bytes, ReadError>> + Send;

    /// Reads several ranges, in any order and overlapping or not. The answers are in the order of
    /// `ranges`, and each is what [`read_range`](Self::read_range) returns.
    ///
    /// # Errors
    ///
    /// Those of [`read_range`](Self::read_range), if any one range has one.
    fn read_ranges(
        &self,
        ranges: &[Range<u64>],
    ) -> impl Future<Output = Result<Vec<Bytes>, ReadError>> + Send;
}

/// A file that was found by [`Files::open`](super::Files::open), or that
/// [`Files::file`](super::Files::file) was told about.
///
/// It holds no content and does not keep the file alive: once the file is deleted, reads are
/// [`NotFound`](ReadError::NotFound).
///
/// That also holds when another file was created under the same ID since, but only on a backend that
/// returns ETags. On one that does not, reads return the bytes of the new file. A reader from
/// [`Files::file`](super::Files::file) is bound to the file that answers its first read. Clones
/// share that binding.
#[derive(Debug, Clone)]
pub struct File {
    backend: Arc<dyn ObjectStore>,
    key: Path,
    size: u64,
    /// The ETag every response must have, once one is known.
    e_tag: Arc<OnceLock<String>>,
}

impl File {
    pub(super) fn new(
        backend: Arc<dyn ObjectStore>,
        key: Path,
        size: u64,
        e_tag: Option<String>,
    ) -> Self {
        Self {
            backend,
            key,
            size,
            e_tag: Arc::new(e_tag.map(OnceLock::from).unwrap_or_default()),
        }
    }

    /// The size of the content in bytes, as looked up or as given to
    /// [`Files::file`](super::Files::file).
    pub fn size(&self) -> u64 {
        self.size
    }

    /// Reads the whole content.
    ///
    /// # Errors
    ///
    /// [`NotFound`](ReadError::NotFound) when the file is gone or was replaced.
    pub async fn read(self) -> Result<Bytes, ReadError> {
        self.get(None).await
    }

    /// Reads the bytes of `range`, cut off at the end of the file.
    ///
    /// # Errors
    ///
    /// [`Failed`](ReadError::Failed) when `range` is empty or starts at or after the end of the
    /// file. [`NotFound`](ReadError::NotFound) when the file is gone or was replaced.
    pub async fn read_range(&self, range: Range<u64>) -> Result<Bytes, ReadError> {
        self.get(Some(GetRange::Bounded(range))).await
    }

    /// Reads several ranges, with one request for ranges that are at most 1 MiB apart.
    ///
    /// The answers are in the order of `ranges`, and each is what
    /// [`read_range`](Self::read_range) returns.
    ///
    /// # Errors
    ///
    /// Those of [`read_range`](Self::read_range), if any one range has one.
    pub async fn read_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>, ReadError> {
        if let Some(empty) = ranges.iter().find(|range| range.is_empty()) {
            return Err(no_bytes(empty));
        }
        let fetch = |merged: Range<u64>| async move {
            let content = self.read_range(merged.clone()).await?;
            // `coalesce_ranges` slices the response by the ranges it merged, and panics on one that
            // starts after a response the end of the file cut short.
            let end = merged.start + content.len() as u64;
            let beyond = |range: &&Range<u64>| merged.contains(&range.start) && range.start >= end;
            match ranges.iter().find(beyond) {
                Some(range) => Err(no_bytes(range)),
                None => Ok(content),
            }
        };
        coalesce_ranges(ranges, fetch, OBJECT_STORE_COALESCE_DEFAULT).await
    }

    async fn get(&self, range: Option<GetRange>) -> Result<Bytes, ReadError> {
        // An ID can be created again after a delete. Without the condition, a reader that opened
        // the first file would get the bytes of the second, or some of each over two ranges.
        let options = GetOptions::new()
            .with_range(range)
            .with_if_match(self.e_tag.get().cloned());
        let content = match self.backend.get_opts(&self.key, options).await {
            Ok(object) => match self.pin(object.meta.e_tag.as_deref()) {
                Ok(()) => object.bytes().await,
                Err(err) => Err(err),
            },
            Err(err) => Err(err),
        };
        content.map_err(|err| match err {
            object_store::Error::NotFound { .. } | object_store::Error::Precondition { .. } => {
                ReadError::NotFound(err)
            }
            _ => ReadError::Failed(err),
        })
    }

    /// Binds the reader to the object of its first response, and refuses any other.
    ///
    /// The condition on the request does not cover several first reads at once: all of them are sent
    /// before an ETag is known.
    fn pin(&self, answered: Option<&str>) -> object_store::Result<()> {
        let Some(answered) = answered else {
            return Ok(());
        };
        let pinned = self.e_tag.get_or_init(|| answered.to_owned());
        if pinned == answered {
            return Ok(());
        }
        Err(object_store::Error::Precondition {
            path: self.key.to_string(),
            source: format!("the first response had the ETag {pinned}, this one {answered}").into(),
        })
    }
}

impl FileRead for File {
    fn size(&self) -> u64 {
        self.size()
    }

    async fn read_range(&self, range: Range<u64>) -> Result<Bytes, ReadError> {
        self.read_range(range).await
    }

    async fn read_ranges(&self, ranges: &[Range<u64>]) -> Result<Vec<Bytes>, ReadError> {
        self.read_ranges(ranges).await
    }
}

/// Errors returned by the reads of a [`File`] and of any other [`FileRead`].
#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    /// The file does not exist, or is no longer the one that was opened or first read
    #[error("The file does not exist or was replaced")]
    NotFound(#[source] object_store::Error),

    /// The backend could not return the content
    ///
    /// No part of the content is returned. Safe to retry, unless the range itself is not one the
    /// file has.
    #[error("Failed to read the file")]
    Failed(#[source] object_store::Error),
}

fn no_bytes(range: &Range<u64>) -> ReadError {
    ReadError::Failed(object_store::Error::Generic {
        store: "zoubun-file-store",
        source: format!("{range:?} holds no byte of the file").into(),
    })
}
