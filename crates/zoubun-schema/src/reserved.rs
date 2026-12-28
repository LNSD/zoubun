//! What makes a column reserved: an entry in its metadata, not its name.
//!
//! The name of a reserved column starts with an underscore so that it reads as one. A user may name
//! a column that way too, so only the metadata decides.

use std::collections::HashMap;

use arrow_schema::{
    DataType,
    Field,
};

const KEY: &str = "reserved";
const VALUE: &str = "true";

/// Builds a field that [`is_reserved`].
pub fn field(name: &str, data_type: DataType, nullable: bool) -> Field {
    let metadata = HashMap::from([(KEY.to_owned(), VALUE.to_owned())]);
    Field::new(name, data_type, nullable).with_metadata(metadata)
}

/// Whether zoubun owns the column. An underscore in its name does not count.
pub fn is_reserved(field: &Field) -> bool {
    field
        .metadata()
        .get(KEY)
        .is_some_and(|value| value == VALUE)
}
