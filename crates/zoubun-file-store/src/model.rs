//! The filesystem as a pure value: what [`Vfs`](crate::Vfs) must do, short enough to check by
//! reading.
//!
//! This crate's tests compare the two operation by operation. A protocol built on the filesystem
//! uses the same value as the store in its own model checks, so it writes no second model of it.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    num::NonZeroUsize,
    ops::{
        Bound,
        Range,
    },
};

use bytes::Bytes;

use crate::{
    data::{
        CreateError,
        DeleteError,
        OpenError,
        ReadError,
        Written,
    },
    meta::{
        EntryError,
        FileEntry,
        ListError,
        PublishError,
        RetireError,
        Seq,
    },
    names::{
        Extension,
        FileId,
        GroupId,
    },
};

/// Every group of one backend that never fails.
///
/// It has the operations and outcomes of [`Catalog`](crate::meta::Catalog),
/// [`Files`](crate::data::Files), [`Writer`](crate::data::Writer) and [`File`](crate::data::File),
/// with the group and the extension of the handle as arguments. A failure that only a real backend has, such as `Indeterminate`, is
/// never returned: a model check that needs one adds it as an event of its own world.
///
/// A listing is the collected stream, or the error that ended it. An open file is not modelled:
/// reads look the file up again.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Namespace {
    // In the order of the stored names, which makes `seqs_after` a range of the map.
    entries: BTreeMap<(GroupId, Seq, Extension), Bytes>,
    files: BTreeMap<(GroupId, FileId, Extension), Bytes>,
}

impl Namespace {
    /// The groups that hold at least one object.
    ///
    /// # Errors
    ///
    /// None. It has the type of [`Vfs::groups`](crate::Vfs::groups).
    pub fn groups(&self) -> Result<BTreeSet<GroupId>, ListError> {
        let entries = self.entries.keys().map(|(group, ..)| *group);
        let files = self.files.keys().map(|(group, ..)| *group);
        Ok(entries.chain(files).collect())
    }

    /// Claims `seq`.
    ///
    /// # Errors
    ///
    /// Those of [`Catalog::publish`](crate::meta::Catalog::publish), without the failures of a
    /// real backend.
    pub fn publish(
        &mut self,
        group: GroupId,
        extension: &Extension,
        seq: Seq,
        content: Bytes,
    ) -> Result<(), PublishError> {
        let key = (group, seq, extension.clone());
        if self.entries.contains_key(&key) {
            return Err(PublishError::Taken(already_exists(&seq)));
        }
        self.entries.insert(key, content);
        Ok(())
    }

    /// The content of `seq`.
    ///
    /// # Errors
    ///
    /// Those of [`Catalog::entry`](crate::meta::Catalog::entry), without the failures of a real
    /// backend.
    pub fn entry(
        &self,
        group: GroupId,
        extension: &Extension,
        seq: Seq,
    ) -> Result<Bytes, EntryError> {
        self.entries
            .get(&(group, seq, extension.clone()))
            .cloned()
            .ok_or_else(|| EntryError::NotFound(not_found(&seq)))
    }

    /// Every entry.
    ///
    /// # Errors
    ///
    /// Those of [`Catalog::seqs`](crate::meta::Catalog::seqs), without the failures of a real
    /// backend.
    pub fn seqs(&self, group: GroupId, extension: &Extension) -> Result<BTreeSet<Seq>, ListError> {
        collect_seqs(self.entries.keys(), group, extension)
    }

    /// The entries above `seq`.
    ///
    /// # Errors
    ///
    /// Those of [`Catalog::seqs_after`](crate::meta::Catalog::seqs_after), without the failures of
    /// a real backend.
    pub fn seqs_after(
        &self,
        group: GroupId,
        extension: &Extension,
        seq: Seq,
    ) -> Result<BTreeSet<Seq>, ListError> {
        let offset = Bound::Excluded((group, seq, extension.clone()));
        let above = self.entries.range((offset, Bound::Unbounded));
        collect_seqs(above.map(|(key, _)| key), group, extension)
    }

    /// Removes `seq`.
    ///
    /// # Errors
    ///
    /// None. It has the type of [`Catalog::retire`](crate::meta::Catalog::retire).
    pub fn retire(
        &mut self,
        group: GroupId,
        extension: &Extension,
        seq: Seq,
    ) -> Result<(), RetireError> {
        self.entries.remove(&(group, seq, extension.clone()));
        Ok(())
    }

    /// Every file of the group.
    ///
    /// # Errors
    ///
    /// None. It has the type of [`Catalog::list`](crate::meta::Catalog::list).
    pub fn list(&self, group: GroupId) -> Result<BTreeSet<FileEntry>, ListError> {
        Ok(self
            .files
            .iter()
            .filter(|((owner, ..), _)| *owner == group)
            .map(|((_, file, extension), content)| FileEntry {
                file: *file,
                extension: extension.clone(),
                size: content.len() as u64,
            })
            .collect())
    }

    /// Stores a file.
    ///
    /// # Errors
    ///
    /// Those of [`Files::create`](crate::data::Files::create), without the failures of a real
    /// backend.
    pub fn create(
        &mut self,
        group: GroupId,
        extension: &Extension,
        file: FileId,
        content: Bytes,
    ) -> Result<(), CreateError> {
        let key = (group, file, extension.clone());
        if self.files.contains_key(&key) {
            return Err(CreateError::AlreadyExists(already_exists(&file)));
        }
        self.files.insert(key, content);
        Ok(())
    }

    /// Closes a writer that was given `content` and cuts it into parts of `part_size`.
    ///
    /// A file under one part is created, and a larger one **replaces** a file of the same ID. A
    /// writer that is not closed changes nothing here. The ETag and the version are `None`.
    ///
    /// # Errors
    ///
    /// Those of [`FileWrite::close`](crate::data::FileWrite::close), without the failures of a real
    /// backend.
    pub fn write(
        &mut self,
        group: GroupId,
        extension: &Extension,
        file: FileId,
        content: Bytes,
        part_size: NonZeroUsize,
    ) -> Result<Written, CreateError> {
        let size = content.len() as u64;
        if content.len() < part_size.get() {
            self.create(group, extension, file, content)?;
        } else {
            self.files.insert((group, file, extension.clone()), content);
        }
        Ok(Written {
            size,
            e_tag: None,
            version: None,
        })
    }

    /// The size of a file.
    ///
    /// # Errors
    ///
    /// Those of [`Files::open`](crate::data::Files::open), without the failures of a real backend.
    pub fn open(
        &self,
        group: GroupId,
        extension: &Extension,
        file: FileId,
    ) -> Result<u64, OpenError> {
        self.files
            .get(&(group, file, extension.clone()))
            .map(|content| content.len() as u64)
            .ok_or_else(|| OpenError::NotFound(not_found(&file)))
    }

    /// The content of a file.
    ///
    /// # Errors
    ///
    /// Those of [`File::read`](crate::data::File::read), without the failures of a real backend.
    pub fn read(
        &self,
        group: GroupId,
        extension: &Extension,
        file: FileId,
    ) -> Result<Bytes, ReadError> {
        self.files
            .get(&(group, file, extension.clone()))
            .cloned()
            .ok_or_else(|| ReadError::NotFound(not_found(&file)))
    }

    /// A part of a file.
    ///
    /// # Errors
    ///
    /// Those of [`File::read_range`](crate::data::File::read_range), without the failures of a
    /// real backend.
    pub fn read_range(
        &self,
        group: GroupId,
        extension: &Extension,
        file: FileId,
        range: Range<u64>,
    ) -> Result<Bytes, ReadError> {
        let content = self.read(group, extension, file)?;
        let end = range.end.min(content.len() as u64);
        if range.start >= end {
            return Err(ReadError::Failed(object_store::Error::Generic {
                store: "model",
                source: format!("{range:?} holds no byte of the file").into(),
            }));
        }
        // Lossless: both bounds are at most the length, which is a `usize`.
        Ok(content.slice(range.start as usize..end as usize))
    }

    /// Removes a file.
    ///
    /// # Errors
    ///
    /// None. It has the type of [`Files::delete`](crate::data::Files::delete).
    pub fn delete(
        &mut self,
        group: GroupId,
        extension: &Extension,
        file: FileId,
    ) -> Result<(), DeleteError> {
        self.files.remove(&(group, file, extension.clone()));
        Ok(())
    }
}

/// The numbers of the group's entries, unless one has another extension than the catalog's.
fn collect_seqs<'a>(
    entries: impl Iterator<Item = &'a (GroupId, Seq, Extension)>,
    group: GroupId,
    expected: &Extension,
) -> Result<BTreeSet<Seq>, ListError> {
    entries
        .filter(|(owner, ..)| *owner == group)
        .map(|(_, seq, extension)| {
            if extension != expected {
                // Written out again instead of shared with `keys`: a model that used the code it
                // checks would repeat its mistakes.
                return Err(ListError::Foreign {
                    name: format!("{seq:020}.{extension}"),
                });
            }
            Ok(*seq)
        })
        .collect()
}

fn already_exists(name: &dyn std::fmt::Display) -> object_store::Error {
    object_store::Error::AlreadyExists {
        path: name.to_string(),
        source: "the model holds it".into(),
    }
}

fn not_found(name: &dyn std::fmt::Display) -> object_store::Error {
    object_store::Error::NotFound {
        path: name.to_string(),
        source: "the model does not hold it".into(),
    }
}
