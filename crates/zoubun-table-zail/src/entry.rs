//! The entries of the log, and their one stored form.
//!
//! Decoding ignores nothing. A field that this version does not know may change what a commit means,
//! so an entry that has one is refused instead of read without it.

use std::{
    collections::BTreeMap,
    sync::Arc,
};

use base64::{
    Engine as _,
    prelude::BASE64_STANDARD,
};
use bytes::Bytes;
use serde::{
    Deserialize,
    Deserializer,
    Serialize,
    Serializer,
    de::Error as _,
};
use zoubun_file_store::{
    FileId,
    meta::Seq,
};

use crate::schema::{
    self,
    DecodeSchemaError,
    TableDeclaration,
};

/// The number of the entry that creates a table.
pub const FIRST: Seq = Seq::new(1);

const FORMAT_VERSION: u64 = 1;
const CREATE: &str = "create";
const APPEND: &str = "append";

/// One entry of the log.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Entry {
    /// Creates the table. Entry 1, and no other.
    Create(Creation),
    /// Adds files, or only moves the boundary.
    Append(Commit),
}

impl Entry {
    /// The stored form.
    pub fn encode(&self) -> Bytes {
        let encoded = match self {
            Self::Create(creation) => serde_json::to_vec(&RawCreation::from(creation)),
            Self::Append(commit) => serde_json::to_vec(&RawCommit::from(commit)),
        };
        // SAFETY: serialization fails only on a map with keys that are not strings, or when a
        // `Serialize` of ours fails. The keys are strings and ours do not fail.
        encoded.expect("an entry should serialize").into()
    }

    /// Reads the stored form.
    ///
    /// # Errors
    ///
    /// Every deviation from the format is one. See [`DecodeError`].
    pub fn decode(content: &[u8]) -> Result<Self, DecodeError> {
        // The version goes first: what else an entry of another version holds is unknown.
        let Versioned { format_version } =
            serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
        if format_version != FORMAT_VERSION {
            return Err(DecodeError::Version(format_version));
        }
        let Kinded { kind } = serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
        match kind.as_str() {
            CREATE => {
                let raw: RawCreation =
                    serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
                raw.try_into().map(Self::Create)
            }
            APPEND => {
                let raw: RawCommit =
                    serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
                Ok(Self::Append(raw.into()))
            }
            _ => Err(DecodeError::Kind(kind)),
        }
    }
}

/// Errors returned by [`Entry::decode`].
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// The entry was written in another version of the format
    #[error("The entry has format version {0}, and only version {FORMAT_VERSION} is known")]
    Version(u64),

    /// The entry is neither a creation nor a commit
    #[error("The entry has the unknown kind '{0}'")]
    Kind(String),

    /// The entry is not JSON of the expected form
    ///
    /// Also when it has a field that is not known. The source names it.
    #[error("The entry is malformed")]
    Malformed(#[source] serde_json::Error),

    /// The declared schema cannot be decoded
    #[error("The entry declares an unreadable schema")]
    Schema(#[source] DecodeSchemaError),
}

/// Entry 1: what the table holds and where its stream begins.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Creation {
    /// The rows
    pub table: TableDeclaration,
    /// Where the rows come from
    pub source: Source,
    /// Where the first commit starts
    pub end: Boundary,
}

/// The producer's name for the stream that a table is fed from.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Source {
    /// A name for people
    pub name: String,
    /// Whatever tells this stream from another one. Compared and never interpreted.
    pub fingerprint: String,
}

/// Files added to the table, and the part of the stream they cover.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Commit {
    /// Who wrote it
    pub writer: WriterId,
    /// Where it starts: the `end` of the entry before it
    pub start: Boundary,
    /// Where it ends
    pub end: Boundary,
    /// What the caller passed with the end. Not part of the boundary.
    pub cut: Option<u64>,
    /// The highest entry whose end the producer has reported settled
    pub settled: Seq,
    /// Which commits it negates, if it is an undo commit
    pub undoes: Option<Undone>,
    /// The files, in the order of their rows
    pub files: Vec<FileRecord>,
}

/// The commits that an undo commit negates, both ends included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Undone {
    /// The first
    pub from: Seq,
    /// The last, which is the commit before the undo commit
    pub to: Seq,
}

/// A point between two reads of a stream.
///
/// Two boundaries are the same if both parts are. Nothing else is known about them here: an undo
/// commit moves to a lower position.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Boundary {
    /// The next unread position
    pub position: u64,
    /// The producer's own bytes. Never interpreted.
    #[serde(serialize_with = "to_base64", deserialize_with = "from_base64")]
    pub token: Option<Bytes>,
}

impl std::fmt::Display for Boundary {
    /// Formats the position, and the token as in a stored entry.
    ///
    /// ```
    /// # use zoubun_table_zail::entry::Boundary;
    /// let boundary = Boundary {
    ///     position: 7,
    ///     token: Some(b"abc".as_slice().into()),
    /// };
    /// assert_eq!(boundary.to_string(), "7 with token YWJj");
    ///
    /// let boundary = Boundary {
    ///     position: 7,
    ///     token: None,
    /// };
    /// assert_eq!(boundary.to_string(), "7 without a token");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.token {
            Some(token) => {
                let token = BASE64_STANDARD.encode(token);
                write!(f, "{} with token {token}", self.position)
            }
            None => write!(f, "{} without a token", self.position),
        }
    }
}

/// What a commit records about one of its files.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRecord {
    /// The file
    pub file: FileId,
    /// How many rows it has
    pub rows: u64,
    /// The size of the object
    pub bytes: u64,
    /// The bounds of each stats column. A file without them must never be skipped.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats: Option<BTreeMap<String, ColumnBounds>>,
}

/// The values of one column in one file, whatever the weights of their rows.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "RawBounds", into = "RawBounds")]
pub struct ColumnBounds {
    /// The lowest and the highest stored integer, or `None` if every value is null. A timestamp is
    /// in the unit of its column.
    pub range: Option<(i128, i128)>,
    /// How many values are null
    pub nulls: u64,
}

/// The 128 bits that tell one writer from every other.
///
/// A writer recognizes a commit as its own by its bytes, and these are what makes them unique. They
/// must be random, and must not be used again after a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct WriterId(u128);

impl WriterId {
    /// Every value is valid.
    pub const fn new(random: [u8; 16]) -> Self {
        Self(u128::from_be_bytes(random))
    }
}

impl std::str::FromStr for WriterId {
    type Err = ParseWriterIdError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        // `from_str_radix` also reads a sign, upper case and any length, so the value has to print
        // back to the input.
        u128::from_str_radix(input, 16)
            .ok()
            .map(Self)
            .filter(|writer| writer.to_string() == input)
            .ok_or_else(|| ParseWriterIdError {
                input: input.to_owned(),
            })
    }
}

/// The text is not a [`WriterId`].
#[derive(Debug, thiserror::Error)]
#[error("'{input}' is not 32 lowercase hexadecimal digits")]
pub struct ParseWriterIdError {
    /// The rejected text
    pub input: String,
}

impl std::fmt::Display for WriterId {
    /// Formats the ID as the only text its parser accepts.
    ///
    /// ```
    /// # use zoubun_table_zail::entry::WriterId;
    /// let writer = WriterId::new([1; 16]);
    ///
    /// assert_eq!(writer.to_string(), "01010101010101010101010101010101");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

impl TryFrom<String> for WriterId {
    type Error = ParseWriterIdError;

    fn try_from(input: String) -> Result<Self, Self::Error> {
        input.parse()
    }
}

impl From<WriterId> for String {
    fn from(writer: WriterId) -> Self {
        writer.to_string()
    }
}

/// What the next commit has to follow: the last entry, as far as it matters to one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Tip {
    /// The number of the last entry
    pub seq: Seq,
    /// Where it ends
    pub end: Boundary,
    /// Its `settled`
    pub settled: Seq,
}

impl Tip {
    /// The tip of a log that holds only its creation.
    pub fn of_creation(creation: &Creation) -> Self {
        Self {
            seq: FIRST,
            end: creation.end.clone(),
            settled: FIRST,
        }
    }

    /// The tip after `commit` was added.
    pub fn after(&self, commit: &Commit) -> Self {
        Self {
            seq: self.next(),
            end: commit.end.clone(),
            settled: commit.settled,
        }
    }

    /// The number of the next entry.
    pub fn next(&self) -> Seq {
        Seq::new(self.seq.get() + 1)
    }
}

#[derive(Deserialize)]
struct Versioned {
    format_version: u64,
}

#[derive(Deserialize)]
struct Kinded {
    kind: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCreation {
    format_version: u64,
    kind: String,
    table: RawTable,
    source: Source,
    end: Boundary,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTable {
    name: String,
    schema: String,
    stats_columns: Vec<String>,
}

impl From<&Creation> for RawCreation {
    fn from(creation: &Creation) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            kind: CREATE.to_owned(),
            table: RawTable {
                name: creation.table.name.clone(),
                schema: schema::encode(&creation.table.schema),
                stats_columns: creation.table.stats_columns.clone(),
            },
            source: creation.source.clone(),
            end: creation.end.clone(),
        }
    }
}

impl TryFrom<RawCreation> for Creation {
    type Error = DecodeError;

    fn try_from(raw: RawCreation) -> Result<Self, Self::Error> {
        let schema = schema::decode(&raw.table.schema).map_err(DecodeError::Schema)?;
        Ok(Self {
            table: TableDeclaration {
                name: raw.table.name,
                schema: Arc::new(schema),
                stats_columns: raw.table.stats_columns,
            },
            source: raw.source,
            end: raw.end,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawCommit {
    format_version: u64,
    kind: String,
    writer: WriterId,
    start: Boundary,
    end: RawEnd,
    settled: u64,
    #[serde(deserialize_with = "present")]
    undoes: Option<RawUndone>,
    files: Vec<FileRecord>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEnd {
    position: u64,
    #[serde(serialize_with = "to_base64", deserialize_with = "from_base64")]
    token: Option<Bytes>,
    #[serde(deserialize_with = "present")]
    cut: Option<u64>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawUndone {
    from: u64,
    to: u64,
}

impl From<&Commit> for RawCommit {
    fn from(commit: &Commit) -> Self {
        Self {
            format_version: FORMAT_VERSION,
            kind: APPEND.to_owned(),
            writer: commit.writer,
            start: commit.start.clone(),
            end: RawEnd {
                position: commit.end.position,
                token: commit.end.token.clone(),
                cut: commit.cut,
            },
            settled: commit.settled.get(),
            undoes: commit.undoes.map(|undone| RawUndone {
                from: undone.from.get(),
                to: undone.to.get(),
            }),
            files: commit.files.clone(),
        }
    }
}

impl From<RawCommit> for Commit {
    fn from(raw: RawCommit) -> Self {
        Self {
            writer: raw.writer,
            start: raw.start,
            end: Boundary {
                position: raw.end.position,
                token: raw.end.token,
            },
            cut: raw.end.cut,
            settled: Seq::new(raw.settled),
            undoes: raw.undoes.map(|undone| Undone {
                from: Seq::new(undone.from),
                to: Seq::new(undone.to),
            }),
            files: raw.files,
        }
    }
}

/// Decimal strings, because a reader that takes a JSON number for a double loses digits above 2^53.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBounds {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<String>,
    nulls: u64,
}

impl From<ColumnBounds> for RawBounds {
    fn from(bounds: ColumnBounds) -> Self {
        Self {
            min: bounds.range.map(|(min, _)| min.to_string()),
            max: bounds.range.map(|(_, max)| max.to_string()),
            nulls: bounds.nulls,
        }
    }
}

impl TryFrom<RawBounds> for ColumnBounds {
    type Error = BoundsError;

    fn try_from(raw: RawBounds) -> Result<Self, Self::Error> {
        let parse = |text: String| {
            let value = text.parse::<i128>().ok();
            value
                .filter(|value| value.to_string() == text)
                .ok_or(BoundsError::NotDecimal(text))
        };
        let range = match (raw.min, raw.max) {
            (None, None) => None,
            (Some(min), Some(max)) => {
                let (min, max) = (parse(min)?, parse(max)?);
                if min > max {
                    return Err(BoundsError::Reversed { min, max });
                }
                Some((min, max))
            }
            _ => return Err(BoundsError::OneSided),
        };
        Ok(Self {
            range,
            nulls: raw.nulls,
        })
    }
}

/// Why the stored bounds of a column are refused.
#[derive(Debug, thiserror::Error)]
enum BoundsError {
    #[error("the bound '{0}' is not a decimal integer")]
    NotDecimal(String),
    #[error("the bounds have one of 'min' and 'max' without the other")]
    OneSided,
    #[error("the lower bound {min} is above the upper bound {max}")]
    Reversed { min: i128, max: i128 },
}

/// Reads an optional value whose field must be there. By default a missing one reads as null.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(deserializer)
}

fn to_base64<S: Serializer>(token: &Option<Bytes>, serializer: S) -> Result<S::Ok, S::Error> {
    token
        .as_ref()
        .map(|token| BASE64_STANDARD.encode(token))
        .serialize(serializer)
}

fn from_base64<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Bytes>, D::Error> {
    let text: Option<String> = present(deserializer)?;
    text.map(|text| BASE64_STANDARD.decode(text).map(Bytes::from))
        .transpose()
        .map_err(D::Error::custom)
}
