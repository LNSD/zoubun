//! The entry point: one backend, seen as groups.

use std::sync::Arc;

use futures::Stream;
use object_store::ObjectStore;

use crate::{
    data,
    meta,
    names::{
        Extension,
        GroupId,
    },
};

/// The filesystem on one backend.
///
/// It holds the backend and nothing else, so clones and separate values on one backend are
/// interchangeable.
#[derive(Debug, Clone)]
pub struct Vfs {
    backend: Arc<dyn ObjectStore>,
}

impl Vfs {
    /// Wraps a backend. Does no I/O.
    pub fn new(backend: Arc<dyn ObjectStore>) -> Self {
        Self { backend }
    }

    /// The metadata of `group`: its log of entries, and which files it holds. Does no I/O.
    ///
    /// Every catalog of one group must be given the same extension for its entries.
    pub fn catalog(&self, group: GroupId, entries: Extension) -> meta::Catalog {
        meta::Catalog::new(Arc::clone(&self.backend), group, entries)
    }

    /// The files of `group` with the extension `files`. Does no I/O.
    pub fn files(&self, group: GroupId, files: Extension) -> data::Files {
        data::Files::new(Arc::clone(&self.backend), group, files)
    }

    /// Lists the groups that hold at least one object, in no promised order.
    ///
    /// Asks the backend for the top level only, so the cost follows the number of groups and not
    /// the number of objects. The backend answers with all group names at once, so unlike the
    /// listings of a group this one holds one name per group in memory.
    ///
    /// # Errors
    ///
    /// The stream ends with its first error. A caller must not act on a listing that did not end
    /// cleanly: the groups before the error are only some of them. See [`meta::ListError`].
    pub fn groups(&self) -> impl Stream<Item = Result<GroupId, meta::ListError>> + Send + use<> {
        meta::groups(Arc::clone(&self.backend))
    }
}
