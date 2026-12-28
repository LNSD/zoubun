//! A typed virtual filesystem over an object store the caller supplies.
//!
//! A **group** holds immutable **files** and numbered **entries**. A file is addressed by a
//! [`FileId`] and never changes. An entry is addressed by a [`meta::Seq`], holds the caller's
//! bytes, and can be claimed by exactly one writer. Callers never see a path, and this crate never
//! looks inside the bytes.
//!
//! Two table formats use it, independently of each other. Neither is known to this crate:
//!
//! | Caller | Group | Entries | Files |
//! |---|---|---|---|
//! | **ZAIL** (Z-set Append-only Immutable Log) | One table | One commit each, all kept | Parquet files of weighted rows |
//! | **MAST** (Materialized Aggregate State Table) | One query | One manifest each, older ones retired | Run files |
//!
//! [`Vfs`] hands out two handles per group. [`meta::Catalog`] answers what exists and always asks
//! the backend; [`data::Files`] holds the bytes of files, which never change.
//! [`model::Namespace`] is the same filesystem as a pure value, for tests and model checks.
//!
//! # What the backend must provide
//!
//! The guarantees below hold on a backend with **an atomic conditional create** and with
//! **read-after-write and list-after-write consistency**. This crate cannot check either. A
//! backend that answers that it has no conditional create is reported as `Unsupported`.
//!
//! It must **not resend a conditional create**. A resend can meet the object its own first attempt
//! stored, and the one call then reports `Taken` or `AlreadyExists` for an object it wrote. The
//! cloud clients of [`object_store`] resend after a server error by default; build them with
//! `RetryConfig { max_retries: 0, .. }`. On a backend that resends, a caller must read the object
//! back before it concludes that another writer won.
//!
//! It must also return **ETags** if a [`FileId`] is ever created again after a delete. Without them,
//! a [`data::File`] opened before the delete reads the bytes of the new file.
//!
//! For files written in parts it must have **a lifecycle rule that removes unfinished multipart
//! uploads** after some days. A writer that crashes, is dropped or fails to abort leaves parts that
//! no listing shows, that cost storage, and that nothing in this crate removes.
//!
//! The crate has no root parameter. A caller that wants one wraps the backend in
//! [`object_store::prefix::PrefixStore`].
//!
//! # Guarantees
//!
//! - For one [`FileId`] and extension, at most one `create` returns `Ok` until that file is
//!   deleted. For one sequence number, at most one `publish` returns `Ok` until that entry is
//!   retired; a retired number can be published again.
//! - An object is visible with all of its bytes or not at all, and no operation changes its
//!   content.
//! - **A [`data::Writer`] is the exception to both.** A file of one part or more replaces a file of
//!   the same [`FileId`], because object stores have no conditional completion of an upload. The two
//!   guarantees hold for a written file only while its [`FileId`] is used by one upload, which is the
//!   caller's duty. The file is still visible whole or not at all.
//! - After `create` or `publish` returns `Ok`, every later read and listing sees the object, from
//!   any [`Vfs`] on that backend, until it is deleted or retired.
//! - After `delete` returns `Ok`, later opens are `NotFound`. A read racing a delete returns the
//!   whole content or an error. An open [`data::File`] does not keep a deleted file alive.
//! - A listing that ends cleanly contains every object that existed for the whole call and none
//!   that existed at no point of it. It is not a snapshot.
//! - A handle reads, lists and changes only its own group.
//! - A [`Vfs`] holds no state: a new one on the same backend observes what the old one would.
//! - Nothing is atomic across two objects. A crash between a `create` and a `publish` leaves a
//!   complete file that no entry names.
//!
//! All entries of one group must share one extension. The extension is part of the stored name, so
//! two catalogs that disagree on it could both claim a number; a listing by either then fails with
//! [`meta::ListError::Foreign`].
//!
//! The crate retries nothing and reads nothing back. When a write is `Indeterminate`, resolving it
//! is the caller's protocol.
//!
//! # Unsupported, by design
//!
//! Overwrite, append, truncate, write at an offset, rename, move, copy, links, nested directories,
//! empty groups, well-known file names, permissions, timestamps, locks, watches, any operation
//! across two groups, and a create-only upload in parts. No POSIX behaviour is implied.
//!
//! # Mistakes that do not compile
//!
//! Every case below shares this setup, which does compile:
//!
//! ```
//! # use std::sync::Arc;
//! # use bytes::Bytes;
//! # use object_store::memory::InMemory;
//! use zoubun_file_store::{
//!     FileId,
//!     GroupId,
//!     Vfs,
//!     meta::Seq,
//! };
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let vfs = Vfs::new(Arc::new(InMemory::new()));
//! let (group, file) = (GroupId::new(0, [0; 10]), FileId::new(0, [0; 10]));
//! let catalog = vfs.catalog(group, "json".parse()?);
//! let files = vfs.files(group, "parquet".parse()?);
//! files.create(file, Bytes::new()).await?;
//! catalog.publish(Seq::new(0), Bytes::new()).await?;
//! # Ok(())
//! # }
//! ```
//!
//! A group where a file is expected, and the reverse:
//!
//! ```compile_fail,E0308
//! # use zoubun_file_store::{FileId, GroupId, data::Files};
//! async fn open(files: Files, group: GroupId) {
//!     let _ = files.open(group).await;
//! }
//! ```
//!
//! ```compile_fail,E0308
//! # use zoubun_file_store::{Extension, FileId, Vfs};
//! fn catalog(vfs: Vfs, file: FileId, extension: Extension) {
//!     vfs.catalog(file, extension);
//! }
//! ```
//!
//! A string, or a backend path, where an ID is expected:
//!
//! ```compile_fail,E0308
//! # use zoubun_file_store::data::Files;
//! async fn open(files: Files) {
//!     let _ = files.open("01a2bcce-d001-7202-8202-020202020202").await;
//! }
//! ```
//!
//! ```compile_fail,E0308
//! # use zoubun_file_store::data::Files;
//! async fn open(files: Files, path: object_store::path::Path) {
//!     let _ = files.open(path).await;
//! }
//! ```
//!
//! An entry published with its arguments swapped:
//!
//! ```compile_fail,E0308
//! # use zoubun_file_store::meta::{Catalog, Seq};
//! async fn publish(catalog: Catalog, seq: Seq, content: bytes::Bytes) {
//!     let _ = catalog.publish(content, seq).await;
//! }
//! ```
//!
//! A file created through the metadata handle, and an entry published through the data handle:
//!
//! ```compile_fail,E0599
//! # use zoubun_file_store::{FileId, meta::Catalog};
//! async fn create(catalog: Catalog, file: FileId, content: bytes::Bytes) {
//!     let _ = catalog.create(file, content).await;
//! }
//! ```
//!
//! ```compile_fail,E0599
//! # use zoubun_file_store::{data::Files, meta::Seq};
//! async fn publish(files: Files, seq: Seq, content: bytes::Bytes) {
//!     let _ = files.publish(seq, content).await;
//! }
//! ```
//!
//! A bare UUID turned into an ID, or wrapped in one, past the parser:
//!
//! ```compile_fail,E0277
//! # use zoubun_file_store::FileId;
//! fn convert(uuid: uuid::Uuid) {
//!     let id: FileId = uuid.into();
//! }
//! ```
//!
//! ```compile_fail,E0423
//! # use zoubun_file_store::GroupId;
//! fn wrap(uuid: uuid::Uuid) {
//!     let id = GroupId(uuid);
//! }
//! ```

pub mod data;
mod keys;
pub mod meta;
pub mod model;
mod names;
#[cfg(test)]
mod tests;
mod vfs;

pub use self::{
    names::{
        Extension,
        FileId,
        GroupId,
        ParseExtensionError,
        ParseIdError,
    },
    vfs::Vfs,
};
