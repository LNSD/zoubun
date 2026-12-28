//! The operations of the filesystem as data, so that a test can choose, record and compare them.

use std::{
    collections::BTreeSet,
    ops::Range,
};

use bytes::Bytes;
use futures::{
    Stream,
    StreamExt as _,
};
use zoubun_file_store::{
    Extension,
    FileId,
    GroupId,
    Vfs,
    data::{
        CreateError,
        File,
        OpenError,
        ReadError,
    },
    meta::{
        EntryError,
        FileEntry,
        ListError,
        PublishError,
        Seq,
    },
};

/// The extension of every entry in these tests.
pub fn entries() -> Extension {
    "json".parse().expect("the extension should be canonical")
}

/// The extension of every file in these tests.
pub fn files() -> Extension {
    "parquet"
        .parse()
        .expect("the extension should be canonical")
}

/// An object of the filesystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Object {
    /// An entry of a group
    Entry(GroupId, Seq),
    /// A file of a group
    File(GroupId, FileId),
}

impl Object {
    /// The group that holds it.
    pub fn group(self) -> GroupId {
        match self {
            Self::Entry(group, _) | Self::File(group, _) => group,
        }
    }
}

/// One call on the filesystem.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    /// `Catalog::publish` or `Files::create`
    Write(Object, Bytes),
    /// `Catalog::retire` or `Files::delete`
    Remove(Object),
    /// `Catalog::entry`
    Entry(GroupId, Seq),
    /// `Files::open`
    Open(GroupId, FileId),
    /// `File::read`, of the file that the call with this number opened
    Read(GroupId, FileId, usize),
    /// `File::read_range`, of the file that the call with this number opened
    ReadRange(GroupId, FileId, usize, Range<u64>),
    /// `Catalog::seqs`
    Seqs(GroupId),
    /// `Catalog::seqs_after`
    SeqsAfter(GroupId, Seq),
    /// `Catalog::list`
    List(GroupId),
    /// `Vfs::groups`
    Groups,
}

impl Op {
    /// The group that it is about, unless it is about all of them.
    pub fn group(&self) -> Option<GroupId> {
        match self {
            Self::Write(object, _) | Self::Remove(object) => Some(object.group()),
            Self::Entry(group, _)
            | Self::Open(group, _)
            | Self::Read(group, ..)
            | Self::ReadRange(group, ..)
            | Self::Seqs(group)
            | Self::SeqsAfter(group, _)
            | Self::List(group) => Some(*group),
            Self::Groups => None,
        }
    }
}

/// What a caller is told. The upstream error behind a failure is dropped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// `Ok` of a write or a removal
    Done,
    /// `AlreadyExists` or `Taken`
    Exists,
    /// The backend has no conditional create
    Unsupported,
    /// The write may have been applied, and may still be
    Indeterminate,
    /// There is no such object
    NotFound,
    /// The read failed
    Failed,
    /// The size of an opened file
    Size(u64),
    /// The content of an entry or a file, or a range of it
    Content(Bytes),
    /// The entries of a listing that ended cleanly
    Seqs(BTreeSet<Seq>),
    /// The files of a listing that ended cleanly
    Files(BTreeSet<FileEntry>),
    /// The groups of a listing that ended cleanly
    Groups(BTreeSet<GroupId>),
    /// The listing ended at this name
    Foreign(String),
    /// The listing failed after this many items
    Broken(usize),
}

/// Performs `op`, and returns the file if it opened one.
///
/// `opened` is the file that a read is of.
///
/// # Panics
///
/// When a read is given no file, and when a listing repeats an item or goes on after an error.
pub async fn perform(vfs: Vfs, op: Op, opened: Option<File>) -> (Outcome, Option<File>) {
    let open = |opened: Option<File>| opened.expect("a read should be given an open file");
    let outcome = match op {
        Op::Write(Object::Entry(group, seq), content) => {
            match vfs.catalog(group, entries()).publish(seq, content).await {
                Ok(()) => Outcome::Done,
                Err(PublishError::Taken(_)) => Outcome::Exists,
                Err(PublishError::Unsupported(_)) => Outcome::Unsupported,
                Err(PublishError::Indeterminate(_)) => Outcome::Indeterminate,
            }
        }
        Op::Write(Object::File(group, file), content) => {
            match vfs.files(group, files()).create(file, content).await {
                Ok(()) => Outcome::Done,
                Err(CreateError::AlreadyExists(_)) => Outcome::Exists,
                Err(CreateError::Unsupported(_)) => Outcome::Unsupported,
                Err(CreateError::Indeterminate(_)) => Outcome::Indeterminate,
            }
        }
        // `Indeterminate` is the only error of a removal.
        Op::Remove(Object::Entry(group, seq)) => vfs
            .catalog(group, entries())
            .retire(seq)
            .await
            .map_or(Outcome::Indeterminate, |()| Outcome::Done),
        Op::Remove(Object::File(group, file)) => vfs
            .files(group, files())
            .delete(file)
            .await
            .map_or(Outcome::Indeterminate, |()| Outcome::Done),
        Op::Entry(group, seq) => match vfs.catalog(group, entries()).entry(seq).await {
            Ok(content) => Outcome::Content(content),
            Err(EntryError::NotFound(_)) => Outcome::NotFound,
            Err(EntryError::Failed(_)) => Outcome::Failed,
        },
        Op::Open(group, file) => match vfs.files(group, files()).open(file).await {
            Ok(file) => return (Outcome::Size(file.size()), Some(file)),
            Err(OpenError::NotFound(_)) => Outcome::NotFound,
            Err(OpenError::Failed(_)) => Outcome::Failed,
        },
        Op::Read(..) => read(open(opened).read().await),
        Op::ReadRange(_, _, _, range) => read(open(opened).read_range(range).await),
        Op::Seqs(group) => collect(vfs.catalog(group, entries()).seqs(), Outcome::Seqs).await,
        Op::SeqsAfter(group, seq) => {
            let listing = vfs.catalog(group, entries()).seqs_after(seq);
            collect(listing, Outcome::Seqs).await
        }
        Op::List(group) => collect(vfs.catalog(group, entries()).list(), Outcome::Files).await,
        Op::Groups => collect(vfs.groups(), Outcome::Groups).await,
    };
    (outcome, None)
}

fn read(result: Result<Bytes, ReadError>) -> Outcome {
    match result {
        Ok(content) => Outcome::Content(content),
        Err(ReadError::NotFound(_)) => Outcome::NotFound,
        Err(ReadError::Failed(_)) => Outcome::Failed,
    }
}

async fn collect<T: Ord>(
    listing: impl Stream<Item = Result<T, ListError>>,
    clean: impl FnOnce(BTreeSet<T>) -> Outcome,
) -> Outcome {
    let mut listing = std::pin::pin!(listing);
    let mut items = BTreeSet::new();
    let error = loop {
        match listing.next().await {
            Some(Ok(item)) => {
                assert!(items.insert(item), "a listing should not repeat an item");
            }
            Some(Err(err)) => break err,
            None => return clean(items),
        }
    };
    assert!(
        listing.next().await.is_none(),
        "a listing should end with its error"
    );
    match error {
        ListError::Foreign { name } => Outcome::Foreign(name),
        ListError::Failed(_) => Outcome::Broken(items.len()),
    }
}
