//! Where a table is stored, and how its log is read from there.

use arrow_schema::SchemaRef;
use futures::{
    TryStreamExt as _,
    future::try_join_all,
};
use zoubun_file_store::{
    Extension,
    GroupId,
    Vfs,
    data::{
        File,
        Files,
    },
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
        Boundary,
        Creation,
        DecodeError,
        Entry,
        FileRecord,
        Source,
    },
    file::FileReader,
    log::{
        Log,
        LogError,
    },
    schema::TableDeclaration,
};

/// How many entries are read at the same time when a table is opened.
const READS: usize = 16;

/// The group of one table: its log, and its files.
///
/// The entries have the extension `json`, and the files `parquet`.
#[derive(Debug, Clone)]
pub struct Storage {
    pub(crate) catalog: Catalog,
    pub(crate) files: Files,
}

impl Storage {
    /// The table that is, or will be, stored in `group`. Does no I/O.
    pub fn new(vfs: &Vfs, group: GroupId) -> Self {
        Self {
            catalog: vfs.catalog(group, extension("json")),
            files: vfs.files(group, extension("parquet")),
        }
    }

    /// A reader of the file that `record` describes. Does no I/O.
    pub(crate) fn reader(&self, record: &FileRecord, schema: SchemaRef) -> FileReader<File> {
        let content = self.files.file(record.file, record.bytes);
        FileReader::new(record, schema, content)
    }

    /// Reads the whole log.
    pub(crate) async fn read_log(&self) -> Result<Log, OpenError> {
        let listed: Vec<_> = self
            .catalog
            .seqs()
            .try_collect()
            .await
            .map_err(OpenError::List)?;
        let mut log = None;
        for seqs in up_to_highest(0, &listed).chunks(READS) {
            for (seq, entry) in self.read_entries(seqs).await? {
                match &mut log {
                    None => log = Some(Log::start(entry).map_err(OpenError::Log)?),
                    Some(log) => push(log, seq, entry)?,
                }
            }
        }
        log.ok_or(OpenError::NoTable)
    }

    /// Reads the entries above the head of `log`, and adds them.
    pub(crate) async fn extend_log(&self, log: &mut Log) -> Result<(), OpenError> {
        let head = log.tip().seq;
        let listed: Vec<_> = self
            .catalog
            .seqs_after(head)
            .try_collect()
            .await
            .map_err(OpenError::List)?;
        for seqs in up_to_highest(head.get(), &listed).chunks(READS) {
            for (seq, entry) in self.read_entries(seqs).await? {
                push(log, seq, entry)?;
            }
        }
        Ok(())
    }

    async fn read_entries(&self, seqs: &[Seq]) -> Result<Vec<(Seq, Entry)>, OpenError> {
        try_join_all(seqs.iter().map(|seq| async {
            let content = self.catalog.entry(*seq).await;
            let content = content.map_err(|source| OpenError::Read { seq: *seq, source })?;
            let entry = Entry::decode(&content);
            let entry = entry.map_err(|source| OpenError::Decode { seq: *seq, source })?;
            Ok((*seq, entry))
        }))
        .await
    }
}

/// Errors returned when a table is opened or refreshed.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// The group has no entries
    #[error("There is no table")]
    NoTable,

    /// The entries could not be listed
    #[error("Failed to list the entries of the table")]
    List(#[source] ListError),

    /// An entry could not be read, or is missing below the head
    #[error("Failed to read entry {seq}")]
    Read {
        /// The entry
        seq: Seq,
        /// The failure
        source: EntryError,
    },

    /// An entry is not of the known format
    #[error("Entry {seq} cannot be decoded")]
    Decode {
        /// The entry
        seq: Seq,
        /// What is wrong with it
        source: DecodeError,
    },

    /// The entries do not form the log of a table
    #[error("The log of the table is corrupt")]
    Log(#[source] LogError),

    /// The caller declares another table than the stored one
    ///
    /// Only for one that opens the table to write.
    #[error("The table is not the declared one")]
    Declaration(#[source] DeclarationError),

    /// The store cannot decide between two writers of one entry
    ///
    /// Only for one that opens the table to write.
    #[error("ZAIL needs conditional writes, and the store has none")]
    Unsupported(#[source] PublishError),
}

/// Compares what a caller declares with what the table was created with.
///
/// `start` is compared only if the caller gives one.
pub(crate) fn check_declaration(
    stored: &Creation,
    table: &TableDeclaration,
    source: &Source,
    start: Option<&Boundary>,
) -> Result<(), DeclarationError> {
    if table.schema != stored.table.schema {
        return Err(DeclarationError::Schema {
            declared: SchemaRef::clone(&table.schema),
            stored: SchemaRef::clone(&stored.table.schema),
        });
    }
    if table.stats_columns != stored.table.stats_columns {
        return Err(DeclarationError::StatsColumns {
            declared: table.stats_columns.clone(),
            stored: stored.table.stats_columns.clone(),
        });
    }
    if *source != stored.source {
        return Err(DeclarationError::Source {
            declared: source.clone(),
            stored: stored.source.clone(),
        });
    }
    match start {
        Some(start) if *start != stored.end => Err(DeclarationError::Start {
            declared: start.clone(),
            stored: stored.end.clone(),
        }),
        _ => Ok(()),
    }
}

/// How the declaration of a caller differs from the stored one.
#[derive(Debug, thiserror::Error)]
pub enum DeclarationError {
    /// The schemas differ, in a column or in metadata
    #[error("The declared schema is {declared:?}, and the stored one {stored:?}")]
    Schema {
        /// The caller's
        declared: SchemaRef,
        /// The table's
        stored: SchemaRef,
    },

    /// The stats columns differ, or their order does
    #[error("The declared stats columns are {declared:?}, and the stored ones {stored:?}")]
    StatsColumns {
        /// The caller's
        declared: Vec<String>,
        /// The table's
        stored: Vec<String>,
    },

    /// The rows of the table come from another stream
    #[error("The declared source is {declared:?}, and the stored one {stored:?}")]
    Source {
        /// The caller's
        declared: Source,
        /// The table's
        stored: Source,
    },

    /// The table was created with another starting boundary
    #[error("The declared start is {declared}, and the stored one {stored}")]
    Start {
        /// The caller's
        declared: Boundary,
        /// The table's
        stored: Boundary,
    },
}

fn extension(text: &'static str) -> Extension {
    // SAFETY: both callers pass a literal of lowercase letters, which is what the parser accepts.
    text.parse().expect("the extension should be valid")
}

/// The numbers after `known` up to the highest one listed.
///
/// A listing is not a snapshot: it can show an entry and miss one below it that was published in the
/// meantime. So every number is read, and only one that cannot be found is a gap.
fn up_to_highest(known: u64, listed: &[Seq]) -> Vec<Seq> {
    let highest = listed.iter().map(|seq| seq.get()).max().unwrap_or(known);
    (known + 1..=highest).map(Seq::new).collect()
}

fn push(log: &mut Log, seq: Seq, entry: Entry) -> Result<(), OpenError> {
    debug_assert_eq!(log.tip().next(), seq, "entries are read in their order");
    log.push(entry).map_err(OpenError::Log)
}
