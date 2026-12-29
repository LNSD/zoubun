//! The entries of the registry, and their one stored form.
//!
//! Decoding ignores nothing. What this version does not know may change which table a name stands
//! for, so an entry that has it is refused instead of read without it.

use bytes::Bytes;
use zoubun_file_store::GroupId;

use crate::name::TableName;

/// The group that holds the registry: `00000000-0000-7000-8000-000000000000`.
///
/// Part of the stored format. With another one, every table on a backend would lose its name.
pub const REGISTRY: GroupId = GroupId::new(0, [0; 10]);

const FORMAT_VERSION: u64 = 1;
const REGISTER: &str = "register";
const ZAIL: &str = "zail";
const MAST: &str = "mast";

/// One entry: a name, and the table it stands for.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Registration {
    /// The name
    pub name: TableName,
    /// What the group holds
    pub format: TableFormat,
    /// Where the table is stored
    pub group: GroupId,
}

impl Registration {
    /// The stored form.
    pub fn encode(&self) -> Bytes {
        let encoded = serde_json::to_vec(&RawRegistration {
            format_version: FORMAT_VERSION,
            kind: REGISTER.to_owned(),
            name: self.name.clone(),
            format: self.format.to_string(),
            group: self.group,
        });
        // SAFETY: serialization fails only on a map with keys that are not strings, or when a
        // `Serialize` of ours fails. There is no map, and ours do not fail.
        encoded.expect("an entry should serialize").into()
    }

    /// Reads the stored form.
    ///
    /// # Errors
    ///
    /// Every deviation from the format is one. See [`DecodeError`].
    pub fn decode(content: &[u8]) -> Result<Self, DecodeError> {
        // The version goes first, and then the kind: what else another one holds is unknown.
        let Versioned { format_version } =
            serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
        if format_version != FORMAT_VERSION {
            return Err(DecodeError::Version(format_version));
        }
        let Kinded { kind } = serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
        if kind != REGISTER {
            return Err(DecodeError::Kind(kind));
        }
        let raw: RawRegistration =
            serde_json::from_slice(content).map_err(DecodeError::Malformed)?;
        let format = match raw.format.as_str() {
            ZAIL => TableFormat::Zail,
            MAST => TableFormat::Mast,
            _ => return Err(DecodeError::Format(raw.format)),
        };
        Ok(Self {
            name: raw.name,
            format,
            group: raw.group,
        })
    }
}

/// Errors returned by [`Registration::decode`].
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// The entry was written in another version of the format
    #[error("The entry has format version {0}, and only version {FORMAT_VERSION} is known")]
    Version(u64),

    /// The entry does not register a table
    #[error("The entry has the unknown kind '{0}'")]
    Kind(String),

    /// The entry registers a table of a format that this version cannot open
    #[error("The entry has the unknown table format '{0}'")]
    Format(String),

    /// The entry is not JSON of the expected form
    ///
    /// Also when it has a field that is not known, or a name or a group that is not one. The source
    /// names it.
    #[error("The entry is malformed")]
    Malformed(#[source] serde_json::Error),
}

/// A format that a table can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TableFormat {
    /// Z-set Append-only Immutable Log: [`zoubun_table_zail`]
    Zail,
    /// Materialized Aggregate State Table
    ///
    /// Only the name is known. Such a table is listed, and refused by whoever asks for another
    /// format, but nothing here creates or opens one yet.
    Mast,
}

impl std::fmt::Display for TableFormat {
    /// Formats the format as in a stored entry.
    ///
    /// ```
    /// # use zoubun_table_manager::entry::TableFormat;
    /// assert_eq!(TableFormat::Zail.to_string(), "zail");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Zail => ZAIL,
            Self::Mast => MAST,
        })
    }
}

#[derive(serde::Deserialize)]
struct Versioned {
    format_version: u64,
}

#[derive(serde::Deserialize)]
struct Kinded {
    kind: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct RawRegistration {
    format_version: u64,
    kind: String,
    name: TableName,
    format: String,
    group: GroupId,
}
