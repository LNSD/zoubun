//! The conditional put that creates a file: the only put of a file in this crate.

use object_store::{
    ObjectStore,
    PutMode,
    PutPayload,
    PutResult,
    path::Path,
};

/// Stores `content` under `key` unless an object is there.
pub(super) async fn put(
    backend: &dyn ObjectStore,
    key: &Path,
    content: PutPayload,
) -> object_store::Result<PutResult> {
    backend.put_opts(key, content, PutMode::Create.into()).await
}

/// Errors returned by [`Files::create`](super::Files::create) and
/// [`FileWrite::close`](super::FileWrite::close).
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
    ///
    /// A writer also answers this when a part failed, or when it had already ended.
    #[error("The file may or may not have been created")]
    Indeterminate(#[source] object_store::Error),
}

impl CreateError {
    /// What the failure of a [`put`] says about the file.
    ///
    /// For that call only: other requests give the same upstream errors another meaning.
    pub(super) fn of_put(err: object_store::Error) -> Self {
        match err {
            object_store::Error::AlreadyExists { .. } => Self::AlreadyExists(err),
            object_store::Error::NotImplemented { .. }
            | object_store::Error::NotSupported { .. } => Self::Unsupported(err),
            _ => Self::Indeterminate(err),
        }
    }
}
