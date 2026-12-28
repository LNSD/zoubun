//! What a table declares about its rows, and the stored form of an Arrow schema.

use arrow_ipc::{
    convert::{
        try_schema_from_flatbuffer_bytes,
        try_schema_from_ipc_buffer,
    },
    writer::{
        DictionaryTracker,
        IpcDataGenerator,
        IpcWriteOptions,
    },
};
use arrow_schema::{
    ArrowError,
    DataType,
    Schema,
    SchemaRef,
};
use base64::{
    Engine as _,
    prelude::BASE64_STANDARD,
};
use parquet::{
    arrow::ArrowSchemaConverter,
    errors::ParquetError,
};
use zoubun_schema::weighted::{
    self,
    WeightContractError,
};

/// The rows of a table, fixed when it is created.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TableDeclaration {
    /// A label for people. Opening a table does not compare it.
    pub name: String,
    /// Every column, of which `_weight` is the last.
    pub schema: SchemaRef,
    /// The integer and timestamp columns whose bounds are recorded for each file.
    pub stats_columns: Vec<String>,
}

impl TableDeclaration {
    /// Checks that files of these rows can be written, and bounds computed.
    ///
    /// # Errors
    ///
    /// Returns the first violation, in the order of the variants of [`SchemaError`].
    pub fn validate(&self) -> Result<(), SchemaError> {
        weighted::validate(&self.schema).map_err(SchemaError::Weight)?;
        ArrowSchemaConverter::new()
            .convert(&self.schema)
            .map_err(SchemaError::Parquet)?;
        for name in &self.stats_columns {
            let Some((_, field)) = self.schema.column_with_name(name) else {
                return Err(SchemaError::NoColumn { name: name.clone() });
            };
            let data_type = field.data_type();
            if !data_type.is_integer() && !matches!(data_type, DataType::Timestamp(..)) {
                return Err(SchemaError::NoBounds {
                    name: name.clone(),
                    data_type: data_type.clone(),
                });
            }
        }
        Ok(())
    }
}

/// Errors returned by [`TableDeclaration::validate`].
#[derive(Debug, thiserror::Error)]
pub enum SchemaError {
    /// The last column is not `_weight` as `zoubun-schema` defines it, or another has its name
    #[error("The schema is not that of weighted rows")]
    Weight(#[source] WeightContractError),

    /// Parquet has no form for a type of the schema, so no file could ever be written
    #[error("The schema cannot be stored as Parquet")]
    Parquet(#[source] ParquetError),

    /// A name in `stats_columns` is not a column
    #[error("The stats column '{name}' is not in the schema")]
    NoColumn {
        /// The name
        name: String,
    },

    /// A name in `stats_columns` is a column of a type without bounds
    #[error("The stats column '{name}' has type {data_type}, not an integer or a timestamp")]
    NoBounds {
        /// The name
        name: String,
        /// The type of the column
        data_type: DataType,
    },
}

/// Encodes a schema as the bare IPC message, in base64.
pub(crate) fn encode(schema: &Schema) -> String {
    let message = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
        schema,
        &mut DictionaryTracker::new(true),
        &IpcWriteOptions::default(),
    );
    BASE64_STANDARD.encode(message.ipc_message)
}

/// Decodes what [`encode`] wrote.
pub(crate) fn decode(text: &str) -> Result<Schema, DecodeSchemaError> {
    let message = BASE64_STANDARD
        .decode(text)
        .map_err(DecodeSchemaError::Base64)?;
    try_schema_from_flatbuffer_bytes(&message).map_err(DecodeSchemaError::Message)
}

/// Decodes the schema that Parquet files embed, whose message has a length before it.
pub(crate) fn decode_embedded(text: &str) -> Result<Schema, DecodeSchemaError> {
    let message = BASE64_STANDARD
        .decode(text)
        .map_err(DecodeSchemaError::Base64)?;
    try_schema_from_ipc_buffer(&message).map_err(DecodeSchemaError::Message)
}

/// A stored text is not an Arrow schema.
#[derive(Debug, thiserror::Error)]
pub enum DecodeSchemaError {
    /// The text is not base64
    #[error("The schema is not base64")]
    Base64(#[source] base64::DecodeError),

    /// The bytes are not the IPC message of a schema
    #[error("The schema is not an Arrow IPC schema message")]
    Message(#[source] ArrowError),
}
