//! The names callers use in place of paths.
//!
//! Each name has one accepted text, checked by its parser and nowhere else. Stored names are built
//! from these types, so a second spelling of an ID would be a second object for the same file.

use uuid::{
    Builder,
    Uuid,
    Variant,
    Version,
};

/// Identifies a group: one table or one query, published as a unit.
///
/// A UUIDv7. The time inside it is not an ordering this crate offers or relies on.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct GroupId(Uuid);

impl GroupId {
    /// Builds an ID from the caller's clock and randomness.
    ///
    /// Only the low 48 bits of `unix_millis` and 74 of the 80 random bits fit in a UUIDv7. The
    /// same arguments always give the same ID.
    pub const fn new(unix_millis: u64, random: [u8; 10]) -> Self {
        Self(Builder::from_unix_timestamp_millis(unix_millis, &random).into_uuid())
    }
}

impl std::str::FromStr for GroupId {
    type Err = ParseIdError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        parse_canonical_uuid(input).map(Self)
    }
}

impl TryFrom<String> for GroupId {
    type Error = ParseIdError;

    fn try_from(input: String) -> Result<Self, Self::Error> {
        input.parse()
    }
}

impl From<GroupId> for String {
    fn from(group: GroupId) -> Self {
        group.to_string()
    }
}

impl std::fmt::Display for GroupId {
    /// Formats the ID as the only text its parser accepts.
    ///
    /// ```
    /// # use zoubun_file_store::GroupId;
    /// let group = GroupId::new(0x01a2_bcce_d000, [1; 10]);
    ///
    /// assert_eq!(group.to_string(), "01a2bcce-d000-7101-8101-010101010101");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// Identifies one immutable file within a group.
///
/// A UUIDv7. The time inside it is not an ordering this crate offers or relies on.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct FileId(Uuid);

impl FileId {
    /// Builds an ID from the caller's clock and randomness.
    ///
    /// Only the low 48 bits of `unix_millis` and 74 of the 80 random bits fit in a UUIDv7. The
    /// same arguments always give the same ID.
    pub const fn new(unix_millis: u64, random: [u8; 10]) -> Self {
        Self(Builder::from_unix_timestamp_millis(unix_millis, &random).into_uuid())
    }
}

impl std::str::FromStr for FileId {
    type Err = ParseIdError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        parse_canonical_uuid(input).map(Self)
    }
}

impl TryFrom<String> for FileId {
    type Error = ParseIdError;

    fn try_from(input: String) -> Result<Self, Self::Error> {
        input.parse()
    }
}

impl From<FileId> for String {
    fn from(file: FileId) -> Self {
        file.to_string()
    }
}

impl std::fmt::Display for FileId {
    /// Formats the ID as the only text its parser accepts.
    ///
    /// ```
    /// # use zoubun_file_store::FileId;
    /// let file = FileId::new(0x01a2_bcce_d001, [2; 10]);
    ///
    /// assert_eq!(file.to_string(), "01a2bcce-d001-7202-8202-020202020202");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// The text is not a [`GroupId`] or [`FileId`].
///
/// Only the 36-character lowercase hyphenated text of an RFC 9562 version 7 UUID is.
#[derive(Debug, thiserror::Error)]
#[error("'{input}' is not a lowercase hyphenated version 7 UUID")]
pub struct ParseIdError {
    /// The rejected text
    pub input: String,
}

/// The kind of an object, as the last part of its stored name: `parquet`, `json`.
///
/// 1 to 16 lowercase ASCII letters or digits. It says nothing about the content, which this crate
/// never reads.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Extension(String);

impl std::str::FromStr for Extension {
    type Err = ParseExtensionError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let canonical = (1..=16).contains(&input.len())
            && input
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit());
        if !canonical {
            return Err(ParseExtensionError {
                input: input.to_owned(),
            });
        }
        Ok(Self(input.to_owned()))
    }
}

impl AsRef<str> for Extension {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Extension {
    /// Formats the extension without a leading dot.
    ///
    /// ```
    /// # use zoubun_file_store::{Extension, ParseExtensionError};
    /// let extension = "parquet".parse::<Extension>()?;
    ///
    /// assert_eq!(extension.to_string(), "parquet");
    /// # Ok::<(), ParseExtensionError>(())
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// The text is not an [`Extension`].
#[derive(Debug, thiserror::Error)]
#[error("'{input}' is not 1 to 16 lowercase ASCII letters or digits")]
pub struct ParseExtensionError {
    /// The rejected text
    pub input: String,
}

/// The position of an entry in its group's log.
///
/// Writers that want the same position compute the same number, which is what lets a conditional
/// create pick exactly one of them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Seq(u64);

impl Seq {
    /// Every `u64` is a valid position.
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    /// The position as a number, for a caller that computes the next one.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for Seq {
    /// Formats the position as a plain decimal number.
    ///
    /// ```
    /// # use zoubun_file_store::meta::Seq;
    /// assert_eq!(Seq::new(42).to_string(), "42");
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

/// Parses the one accepted text of a version 7 UUID.
fn parse_canonical_uuid(input: &str) -> Result<Uuid, ParseIdError> {
    // `Uuid::try_parse` also reads upper case, braces, `urn:uuid:` and the 32-digit form, so the
    // value has to print back to exactly the input.
    Uuid::try_parse(input)
        .ok()
        .filter(|uuid| {
            uuid.get_variant() == Variant::RFC4122
                && uuid.get_version() == Some(Version::SortRand)
                && uuid.hyphenated().encode_lower(&mut Uuid::encode_buffer()) == input
        })
        .ok_or_else(|| ParseIdError {
            input: input.to_owned(),
        })
}
