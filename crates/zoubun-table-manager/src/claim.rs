//! The registry in the store: how it is read, and how a name is claimed.
//!
//! Every decision about a claim is the [protocol](crate::protocol)'s; this module performs what it
//! asks for on the filesystem.

use futures::{
    StreamExt as _,
    TryStreamExt as _,
};
use zoubun_file_store::{
    GroupId,
    Vfs,
    meta::{
        Catalog,
        EntryError,
        ListError,
        PublishError,
        Seq,
    },
};

use crate::{
    entry::{
        DecodeError,
        REGISTRY,
        Registration,
        TableFormat,
    },
    name::TableName,
    protocol::{
        Action,
        Claimant,
        Event,
        Failure,
    },
    registry::{
        Registry,
        RegistryError,
    },
};

/// How many entries are read at the same time.
const READS: usize = 16;

/// The entries of the registry on `vfs`.
pub(crate) fn catalog(vfs: &Vfs) -> Catalog {
    let json = "json".parse();
    // SAFETY: four lowercase letters are what the parser accepts.
    vfs.catalog(REGISTRY, json.expect("the extension should be valid"))
}

/// Reads the whole registry. One without entries is empty.
///
/// The result is the log as it was at one moment of the call: entries are never changed or removed,
/// and a listing shows each one that was there when it began.
pub(crate) async fn read(catalog: &Catalog) -> Result<Registry, ReadRegistryError> {
    let listed: Vec<Seq> = catalog
        .seqs()
        .try_collect()
        .await
        .map_err(ReadRegistryError::List)?;
    // A listing can show an entry and miss one below it that was published in the meantime. So every
    // number up to the highest is read, and only one that cannot be found is a gap.
    let highest = listed.iter().map(|seq| seq.get()).max().unwrap_or(0);
    let mut entries = futures::stream::iter((1..=highest).map(Seq::new))
        .map(|seq| async move {
            let content = catalog.entry(seq).await;
            let content = content.map_err(|source| ReadRegistryError::Read { seq, source })?;
            let table = Registration::decode(&content);
            let table = table.map_err(|source| ReadRegistryError::Decode { seq, source })?;
            Ok((seq, table))
        })
        .buffered(READS);
    let mut registry = Registry::default();
    while let Some((seq, table)) = entries.try_next().await? {
        let pushed = registry.push(table);
        pushed.map_err(|source| ReadRegistryError::Corrupt { seq, source })?;
    }
    Ok(registry)
}

/// Errors returned when the registry is read.
#[derive(Debug, thiserror::Error)]
pub enum ReadRegistryError {
    /// The entries could not be listed
    #[error("Failed to list the entries of the table registry")]
    List(#[source] ListError),

    /// An entry could not be read, or is missing below the head
    #[error("Failed to read entry {seq} of the table registry")]
    Read {
        /// The entry
        seq: Seq,
        /// The failure
        source: EntryError,
    },

    /// An entry is not of the known format
    #[error("Entry {seq} of the table registry cannot be decoded")]
    Decode {
        /// The entry
        seq: Seq,
        /// What is wrong with it
        source: DecodeError,
    },

    /// An entry contradicts one before it
    #[error("Entry {seq} of the table registry is corrupt")]
    Corrupt {
        /// The entry
        seq: Seq,
        /// The rule that it breaks
        source: RegistryError,
    },
}

/// Registers `wanted`, or finds the group that its name has.
pub(crate) async fn claim(catalog: &Catalog, wanted: Registration) -> Result<GroupId, ClaimError> {
    let (name, requested) = (wanted.name.clone(), wanted.format);
    let mut claimant = Claimant::new(wanted);
    let mut event = Event::Claim;
    let mut cause = None;
    loop {
        event = match claimant.step(event) {
            Action::ReadLog => {
                // A failure is not reported to the protocol: no entry of this claim was written or
                // can still appear when it asks for the log, so the caller can simply start again.
                Event::Log(read(catalog).await.map_err(ClaimError::Registry)?)
            }
            Action::Publish { seq, content } => match catalog.publish(seq, content).await {
                Ok(()) => Event::Published,
                Err(err) => {
                    let outcome = match &err {
                        PublishError::Taken(_) | PublishError::Indeterminate(_) => {
                            Event::PublishUnclear
                        }
                        PublishError::Unsupported(_) => Event::Unsupported,
                    };
                    cause = Some(ClaimRequestError::Publish(err));
                    outcome
                }
            },
            Action::ReadBack(seq) => match catalog.entry(seq).await {
                Ok(content) => Event::ReadBack(Some(content)),
                Err(EntryError::NotFound(_)) => Event::ReadBack(None),
                Err(err @ EntryError::Failed(_)) => {
                    cause = Some(ClaimRequestError::Read(err));
                    Event::Unanswered
                }
            },
            Action::Done(group) => return Ok(group),
            Action::Refuse(registered) => {
                return Err(ClaimError::OtherFormat {
                    name,
                    registered,
                    requested,
                });
            }
            Action::Fail(failure) => {
                return Err(match failure {
                    Failure::Unsupported => ClaimError::Unsupported(cause),
                    Failure::GroupInUse => ClaimError::GroupInUse,
                    Failure::Unresolved(seq) => ClaimError::Unresolved { seq, source: cause },
                    // SAFETY: the loop answers each action with one of its own events, and returns
                    // at the first action that ends the claim.
                    Failure::Ended => unreachable!("a claim is not used after it ended"),
                });
            }
        };
    }
}

/// Why a name could not be claimed.
#[derive(Debug, thiserror::Error)]
pub enum ClaimError {
    /// The registry could not be read. Nothing was written.
    #[error("Failed to read the registered names")]
    Registry(#[source] ReadRegistryError),

    /// The name stands for a table of another format. Nothing was written.
    #[error("The table '{name}' is registered with the format {registered}, not {requested}")]
    OtherFormat {
        /// The name
        name: TableName,
        /// The format it is registered with
        registered: TableFormat,
        /// The format that was asked for
        requested: TableFormat,
    },

    /// The store cannot decide between two claimants. Nothing was written.
    #[error("The table manager needs conditional writes, and the store has none")]
    Unsupported(#[source] Option<ClaimRequestError>),

    /// The ID source returned the group of another table. Nothing was written.
    ///
    /// It must never return the same bytes twice, in this process or any other.
    #[error("The group made for the table is already in use")]
    GroupInUse,

    /// It is not known whether the name was registered
    ///
    /// The entry may exist or still appear. Safe to retry: a later claim of the name finds it.
    #[error("It is unknown whether entry {seq} of the table registry was written")]
    Unresolved {
        /// The number of the entry
        seq: Seq,
        /// The last failure
        source: Option<ClaimRequestError>,
    },
}

/// The request of a claim that failed.
#[derive(Debug, thiserror::Error)]
pub enum ClaimRequestError {
    /// The write of the entry
    #[error("Failed to publish the entry")]
    Publish(#[source] PublishError),

    /// The read that finds out who wrote the entry
    #[error("Failed to read the entry back")]
    Read(#[source] EntryError),
}
