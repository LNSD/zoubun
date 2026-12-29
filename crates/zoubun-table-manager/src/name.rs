//! The name of a table.

/// The name that a table is created and found by.
///
/// 1 to 64 characters: a lowercase ASCII letter, then lowercase ASCII letters, digits and
/// underscores. Such a name needs no quotes in SQL, and has one spelling.
#[derive(
    Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
#[serde(try_from = "String", into = "String")]
pub struct TableName(String);

impl std::str::FromStr for TableName {
    type Err = ParseTableNameError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        input.to_owned().try_into()
    }
}

impl TryFrom<String> for TableName {
    type Error = ParseTableNameError;

    fn try_from(input: String) -> Result<Self, Self::Error> {
        let valid = input.len() <= 64
            && input.starts_with(|first: char| first.is_ascii_lowercase())
            && input
                .bytes()
                .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_'));
        if valid {
            Ok(Self(input))
        } else {
            Err(ParseTableNameError { input })
        }
    }
}

/// The text is not a [`TableName`].
#[derive(Debug, thiserror::Error)]
#[error(
    "'{input}' is not a table name: 1 to 64 lowercase ASCII letters, digits or underscores, the \
     first a letter"
)]
pub struct ParseTableNameError {
    /// The rejected text
    pub input: String,
}

impl From<TableName> for String {
    fn from(name: TableName) -> Self {
        name.0
    }
}

impl AsRef<str> for TableName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for TableName {
    /// Formats the name as the only text its parser accepts.
    ///
    /// ```
    /// # use zoubun_table_manager::{ParseTableNameError, TableName};
    /// let name = "erc20_transfers".parse::<TableName>()?;
    ///
    /// assert_eq!(name.to_string(), "erc20_transfers");
    /// # Ok::<(), ParseTableNameError>(())
    /// ```
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}
