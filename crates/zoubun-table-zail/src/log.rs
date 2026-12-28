//! The log of a table as one reader knows it: every entry up to a head, each checked as it is added.

use std::collections::BTreeSet;

use zoubun_file_store::{
    FileId,
    meta::Seq,
};

use crate::{
    entry::{
        Boundary,
        Commit,
        Creation,
        Entry,
        FIRST,
        FileRecord,
        Tip,
        Undone,
    },
    invariants,
    protocol::Undo,
    schema::SchemaError,
};

/// The entries of a table from its creation to a head, without a gap.
#[derive(Debug, Clone)]
pub struct Log {
    creation: Creation,
    commits: Vec<Commit>,
    tip: Tip,
    named: BTreeSet<FileId>,
}

impl Log {
    /// Begins a log with the first entry of a table.
    ///
    /// # Errors
    ///
    /// [`NoCreation`](LogError::NoCreation) or [`Schema`](LogError::Schema).
    pub fn start(first: Entry) -> Result<Self, LogError> {
        let Entry::Create(creation) = first else {
            return Err(LogError::NoCreation);
        };
        creation.table.validate().map_err(LogError::Schema)?;
        Ok(Self {
            tip: Tip::of_creation(&creation),
            creation,
            commits: Vec::new(),
            named: BTreeSet::new(),
        })
    }

    /// Adds the entry after the head.
    ///
    /// # Errors
    ///
    /// Returns the first rule that the entry breaks, and does not add it. See [`LogError`].
    pub fn push(&mut self, entry: Entry) -> Result<(), LogError> {
        let seq = self.tip.next();
        let Entry::Append(commit) = entry else {
            return Err(LogError::SecondCreation { seq });
        };
        if !invariants::continues(&self.tip, &commit) {
            return Err(LogError::BrokenChain {
                seq,
                end: self.tip.end.clone(),
                start: commit.start,
            });
        }
        if !invariants::settled_advances(&self.tip, &commit) {
            return Err(LogError::Settled {
                seq,
                settled: commit.settled,
                before: self.tip.settled,
            });
        }
        if let Some(undone) = commit.undoes
            && !self.is_undo_of_tail(undone, &commit)
        {
            return Err(LogError::Undo {
                seq,
                from: undone.from,
                to: undone.to,
            });
        }
        let mut files = BTreeSet::new();
        for record in &commit.files {
            if self.named.contains(&record.file) || !files.insert(record.file) {
                return Err(LogError::FileNamedTwice {
                    seq,
                    file: record.file,
                });
            }
            self.check_stats(seq, record)?;
        }
        self.named.extend(files);
        self.tip = self.tip.after(&commit);
        self.commits.push(commit);
        Ok(())
    }

    /// The first entry.
    pub fn creation(&self) -> &Creation {
        &self.creation
    }

    /// What the next commit has to follow.
    pub fn tip(&self) -> &Tip {
        &self.tip
    }

    /// The commits in `(from, to]`, in the order of the log, each with its number.
    pub fn commits(&self, from: Seq, to: Seq) -> impl DoubleEndedIterator<Item = (Seq, &Commit)> {
        self.commits
            .iter()
            .enumerate()
            // Commit 2 is the first one stored.
            .map(|(index, commit)| (Seq::new(index as u64 + 2), commit))
            .filter(move |(seq, _)| *seq > from && *seq <= to)
    }

    /// Where the entry `seq` ends, and the cut recorded with it. `None` if there is no such entry.
    pub fn end(&self, seq: Seq) -> Option<(&Boundary, Option<u64>)> {
        if seq == FIRST {
            return Some((&self.creation.end, None));
        }
        let index = seq.get().checked_sub(2)?;
        let commit = self.commits.get(usize::try_from(index).ok()?)?;
        Some((&commit.end, commit.cut))
    }

    /// The commit that takes the table back to `seq`, or `None` if `seq` is the head.
    ///
    /// # Errors
    ///
    /// Fails if `seq` is below the settled entry or above the head.
    pub fn undo_to(&self, seq: Seq) -> Result<Option<Undo>, ResumeRangeError> {
        let out_of_range = ResumeRangeError {
            seq,
            settled: self.tip.settled,
            head: self.tip.seq,
        };
        if seq < self.tip.settled {
            return Err(out_of_range);
        }
        let Some((end, _)) = self.end(seq) else {
            return Err(out_of_range);
        };
        if seq == self.tip.seq {
            return Ok(None);
        }
        let newest_first = self.commits(seq, self.tip.seq).rev();
        Ok(Some(Undo {
            end: end.clone(),
            undoes: Undone {
                from: Seq::new(seq.get() + 1),
                to: self.tip.seq,
            },
            files: newest_first
                .flat_map(|(_, commit)| commit.files.iter().cloned())
                .collect(),
        }))
    }

    /// Whether `commit` takes the table back to the entry before `undone`, from the head.
    fn is_undo_of_tail(&self, undone: Undone, commit: &Commit) -> bool {
        let target = undone.from.get().checked_sub(1).map(Seq::new);
        let end = target.and_then(|target| self.end(target));
        invariants::undo_spares_settled(&self.tip, commit)
            && undone.from <= undone.to
            && undone.to == self.tip.seq
            && end.is_some_and(|(end, _)| *end == commit.end)
            && commit.cut.is_none()
    }

    fn check_stats(&self, seq: Seq, record: &FileRecord) -> Result<(), LogError> {
        let Some(stats) = &record.stats else {
            return Ok(());
        };
        let declared: BTreeSet<_> = self.creation.table.stats_columns.iter().collect();
        let differs = stats
            .keys()
            .collect::<BTreeSet<_>>()
            .symmetric_difference(&declared)
            .next()
            .map(|column| (*column).clone());
        match differs {
            Some(column) => Err(LogError::Stats {
                seq,
                file: record.file,
                column,
            }),
            None => Ok(()),
        }
    }
}

/// Errors returned by [`Log::start`] and [`Log::push`]: the log is not one that this crate writes.
///
/// Nothing repairs it. Reading on would count rows that do not belong to the stream, or count them
/// twice.
#[derive(Debug, thiserror::Error)]
pub enum LogError {
    /// Entry 1 is a commit
    #[error("Entry 1 does not create the table")]
    NoCreation,

    /// The declared schema or the stats columns are not valid
    #[error("Entry 1 declares an invalid table")]
    Schema(#[source] SchemaError),

    /// An entry after the first creates the table again
    #[error("Entry {seq} creates the table a second time")]
    SecondCreation {
        /// The entry
        seq: Seq,
    },

    /// A commit starts elsewhere than the entry before it ends
    #[error("Commit {seq} starts at {start}, but the entry before it ends at {end}")]
    BrokenChain {
        /// The commit
        seq: Seq,
        /// Where the entry before it ends
        end: Boundary,
        /// Where the commit starts
        start: Boundary,
    },

    /// `settled` decreased, or exceeds the number of its commit
    #[error("Commit {seq} has {settled} settled, which must be from {before} to {seq}")]
    Settled {
        /// The commit
        seq: Seq,
        /// Its `settled`
        settled: Seq,
        /// The `settled` of the entry before it
        before: Seq,
    },

    /// An undo commit does not take the table from its head back to an entry that may be undone
    #[error("Commit {seq} undoes {from} to {to}, which is not the end of the log after a boundary")]
    Undo {
        /// The undo commit
        seq: Seq,
        /// The first commit it negates
        from: Seq,
        /// The last commit it negates
        to: Seq,
    },

    /// A file is named a second time, so its rows would count twice
    #[error("Commit {seq} names the file {file}, which was named before")]
    FileNamedTwice {
        /// The commit
        seq: Seq,
        /// The file
        file: FileId,
    },

    /// The stats of a file are not those of the declared columns
    #[error("Commit {seq} has an unknown or missing column '{column}' in the stats of {file}")]
    Stats {
        /// The commit
        seq: Seq,
        /// The file
        file: FileId,
        /// The first column that is unknown or missing
        column: String,
    },
}

/// The table cannot go back, or forward, to the entry.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("Entry {seq} is not between the settled entry {settled} and the head {head}")]
pub struct ResumeRangeError {
    /// The entry that was asked for
    pub seq: Seq,
    /// The lowest entry that is possible
    pub settled: Seq,
    /// The highest entry that is possible
    pub head: Seq,
}
