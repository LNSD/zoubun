//! What exists: the numbered log of a group and the files it holds.
//!
//! Metadata changes, so nothing here is cached. Every call reaches the backend, and a listing
//! reports a name it cannot read instead of passing over it: a reader that skipped one could take a
//! stale entry for the newest.

use std::sync::Arc;

use bytes::Bytes;
use futures::{
    Stream,
    StreamExt as _,
    TryStreamExt as _,
    stream::BoxStream,
};
use object_store::{
    ObjectMeta,
    ObjectStore,
    ObjectStoreExt as _,
    PutMode,
    path::Path,
};

pub use crate::names::Seq;
use crate::{
    keys,
    names::{
        Extension,
        FileId,
        GroupId,
    },
};

/// The metadata of one group.
#[derive(Debug, Clone)]
pub struct Catalog {
    backend: Arc<dyn ObjectStore>,
    group: GroupId,
    entries: Extension,
}

impl Catalog {
    pub(crate) fn new(backend: Arc<dyn ObjectStore>, group: GroupId, entries: Extension) -> Self {
        Self {
            backend,
            group,
            entries,
        }
    }

    /// Claims `seq` and stores `content` under it, in one conditional put.
    ///
    /// Of all the writers that publish one number, at most one gets `Ok` until the entry is
    /// retired.
    ///
    /// # Errors
    ///
    /// After [`Unsupported`](PublishError::Unsupported) this call wrote nothing. The same holds
    /// after [`Taken`](PublishError::Taken), but only on a backend that does not resend a
    /// conditional create; on one that does, the entry may be this call's own. After
    /// [`Indeterminate`](PublishError::Indeterminate) the entry may exist, or may still appear.
    pub async fn publish(&self, seq: Seq, content: Bytes) -> Result<(), PublishError> {
        let key = keys::entry(self.group, seq, &self.entries);
        match self
            .backend
            .put_opts(&key, content.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => Ok(()),
            Err(err @ object_store::Error::AlreadyExists { .. }) => Err(PublishError::Taken(err)),
            Err(
                err @ (object_store::Error::NotImplemented { .. }
                | object_store::Error::NotSupported { .. }),
            ) => Err(PublishError::Unsupported(err)),
            Err(err) => Err(PublishError::Indeterminate(err)),
        }
    }

    /// Reads the content of the entry `seq`.
    ///
    /// # Errors
    ///
    /// [`NotFound`](EntryError::NotFound) when the number is not published, or was retired.
    pub async fn entry(&self, seq: Seq) -> Result<Bytes, EntryError> {
        let key = keys::entry(self.group, seq, &self.entries);
        let content = match self.backend.get(&key).await {
            Ok(object) => object.bytes().await,
            Err(err) => Err(err),
        };
        content.map_err(|err| match err {
            object_store::Error::NotFound { .. } => EntryError::NotFound(err),
            _ => EntryError::Failed(err),
        })
    }

    /// Lists every entry, in no promised order.
    ///
    /// A caller that needs the highest number folds over the whole stream.
    ///
    /// # Errors
    ///
    /// The stream ends with its first error. A caller must not act on a listing that did not end
    /// cleanly: the entry it is missing may be the newest. See [`ListError`].
    pub fn seqs(&self) -> impl Stream<Item = Result<Seq, ListError>> + Send + use<> {
        let segment = keys::entries(self.group);
        let objects = self.backend.list(Some(&segment));
        self.read_seqs(segment, objects)
    }

    /// Lists the entries above `seq`, in no promised order.
    ///
    /// The backend starts the listing at `seq`, so where it can do that natively the cost follows
    /// the entries above `seq` and not the whole log. A malformed name that sorts below `seq` is
    /// therefore not seen here; [`seqs`](Self::seqs) reports it.
    ///
    /// # Errors
    ///
    /// The stream ends with its first error. A caller must not act on a listing that did not end
    /// cleanly: the entry it is missing may be the newest. See [`ListError`].
    pub fn seqs_after(
        &self,
        seq: Seq,
    ) -> impl Stream<Item = Result<Seq, ListError>> + Send + use<> {
        let segment = keys::entries(self.group);
        let offset = keys::entry(self.group, seq, &self.entries);
        let objects = self.backend.list_with_offset(Some(&segment), &offset);
        self.read_seqs(segment, objects)
    }

    /// Removes the entry `seq`. A number that is not published is `Ok`.
    ///
    /// The number can be published again afterwards.
    ///
    /// # Errors
    ///
    /// After [`RetireError`] the entry may or may not still exist. Retiring again is safe unless
    /// another writer may have published the number since.
    pub async fn retire(&self, seq: Seq) -> Result<(), RetireError> {
        let key = keys::entry(self.group, seq, &self.entries);
        match self.backend.delete(&key).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(err) => Err(RetireError::Indeterminate(err)),
        }
    }

    /// Lists every file of the group, whatever its extension, in no promised order.
    ///
    /// # Errors
    ///
    /// The stream ends with its first error. A caller must not act on a listing that did not end
    /// cleanly: the files before the error are only some of them. See [`ListError`].
    pub fn list(&self) -> impl Stream<Item = Result<FileEntry, ListError>> + Send + use<> {
        let segment = keys::files(self.group);
        let objects = self.backend.list(Some(&segment));
        read_listing(objects, move |object| {
            let name = keys::name_in(&segment, &object.location);
            match keys::parse_file(name) {
                Some((file, extension)) => Ok(FileEntry {
                    file,
                    extension,
                    size: object.size,
                }),
                None => Err(foreign(name)),
            }
        })
    }

    /// Reads a listing of the entries' segment.
    fn read_seqs(
        &self,
        segment: Path,
        objects: BoxStream<'static, object_store::Result<ObjectMeta>>,
    ) -> impl Stream<Item = Result<Seq, ListError>> + Send + use<> {
        let extension = self.entries.clone();
        read_listing(objects, move |object| {
            let name = keys::name_in(&segment, &object.location);
            keys::parse_entry(name, &extension).ok_or_else(|| foreign(name))
        })
    }
}

/// Errors returned by [`Catalog::publish`].
#[derive(Debug, thiserror::Error)]
pub enum PublishError {
    /// The number is already published
    ///
    /// This call wrote nothing, provided the backend does not resend a conditional create. It does
    /// not say who published the entry: an earlier attempt of the same writer looks the same as
    /// another writer's.
    ///
    /// On a backend that resends, the entry may be this call's own. Read the number back and
    /// compare the content before treating it as lost.
    #[error("The sequence number is already published")]
    Taken(#[source] object_store::Error),

    /// The backend answered that it has no conditional create
    ///
    /// Nothing was written. No retry can succeed on this backend as it is configured.
    #[error("The backend has no conditional create")]
    Unsupported(#[source] object_store::Error),

    /// Any other failure of the write
    ///
    /// The entry may exist, and may still appear later. Read the number back and compare the
    /// content to find out who holds it.
    #[error("The entry may or may not have been published")]
    Indeterminate(#[source] object_store::Error),
}

/// Errors returned by [`Catalog::entry`].
#[derive(Debug, thiserror::Error)]
pub enum EntryError {
    /// The number is not published, or was retired
    #[error("No entry has the sequence number")]
    NotFound(#[source] object_store::Error),

    /// The backend could not answer
    ///
    /// Says nothing about whether the entry exists. Safe to retry.
    #[error("Failed to read the entry")]
    Failed(#[source] object_store::Error),
}

/// Errors returned by [`Catalog::retire`].
#[derive(Debug, thiserror::Error)]
pub enum RetireError {
    /// The backend did not confirm the removal
    ///
    /// The entry may exist, and may still disappear later.
    #[error("The entry may or may not have been retired")]
    Indeterminate(#[source] object_store::Error),
}

/// Errors that end the listings of [`Catalog`] and [`Vfs::groups`](crate::Vfs::groups).
///
/// Always the last item of the stream. What came before it is an unknown part of the listing.
#[derive(Debug, thiserror::Error)]
pub enum ListError {
    /// The listing holds a name this crate does not write
    ///
    /// Something else wrote to the backend, or the group's entries were published under another
    /// extension. Skipping the name could hide the newest entry, so the listing stops until the
    /// object is removed.
    #[error("'{name}' is not a name of this filesystem")]
    Foreign {
        /// The name relative to what was listed, or the whole key when upstream cannot represent it
        /// as a path
        name: String,
    },

    /// The backend could not complete the listing
    ///
    /// Safe to retry from the beginning.
    #[error("Failed to list the backend")]
    Failed(#[source] object_store::Error),
}

/// A file that [`Catalog::list`] found.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileEntry {
    /// The file's ID
    pub file: FileId,
    /// The file's extension
    pub extension: Extension,
    /// The size of the content in bytes
    pub size: u64,
}

/// Lists the groups of a backend.
pub(crate) fn groups(
    backend: Arc<dyn ObjectStore>,
) -> impl Stream<Item = Result<GroupId, ListError>> + Send {
    let top_level = async move {
        let listing = backend
            .list_with_delimiter(None)
            .await
            .map_err(listing_failed)?;
        // Every object of this filesystem sits inside a group, so an object at the top is foreign.
        if let Some(object) = listing.objects.first() {
            return Err(foreign(object.location.as_ref()));
        }
        let groups = listing.common_prefixes.into_iter().map(|prefix| {
            let name = prefix.as_ref();
            // The parse error only repeats the name, which `Foreign` carries.
            name.parse().map_err(|_| foreign(name))
        });
        Ok(futures::stream::iter(groups))
    };
    end_at_error(futures::stream::once(top_level).try_flatten())
}

/// Reads each listed object with `read`, and ends at the first failure of either.
fn read_listing<T, F>(
    objects: BoxStream<'static, object_store::Result<ObjectMeta>>,
    mut read: F,
) -> impl Stream<Item = Result<T, ListError>> + Send + use<T, F>
where
    T: Send + 'static,
    F: FnMut(ObjectMeta) -> Result<T, ListError> + Send + 'static,
{
    end_at_error(objects.map(move |object| object.map_err(listing_failed).and_then(&mut read)))
}

/// Ends a stream after its first error, which upstream does not promise.
fn end_at_error<T, S>(stream: S) -> impl Stream<Item = Result<T, ListError>> + Send + use<T, S>
where
    T: Send + 'static,
    S: Stream<Item = Result<T, ListError>> + Send + 'static,
{
    stream.scan(false, |failed, item| {
        let next = (!*failed).then_some(item);
        *failed |= matches!(next, Some(Err(_)));
        futures::future::ready(next)
    })
}

/// Sorts a failure of the listing itself.
///
/// Some stores accept keys that upstream refuses to represent, such as `meta//42.json`. The listing
/// then fails before a name reaches this module, but the cause is the name and no retry helps.
fn listing_failed(err: object_store::Error) -> ListError {
    use object_store::path::Error::{
        BadSegment,
        EmptySegment,
        NonUnicode,
    };

    match err {
        object_store::Error::InvalidPath {
            source: BadSegment { path, .. } | EmptySegment { path } | NonUnicode { path, .. },
        } => ListError::Foreign { name: path },
        err => ListError::Failed(err),
    }
}

fn foreign(name: &str) -> ListError {
    ListError::Foreign {
        name: name.to_owned(),
    }
}
