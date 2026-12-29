//! The entry point: the tables of one backend, by name.

use std::sync::{
    Arc,
    Mutex,
    PoisonError,
};

use object_store::ObjectStore;
use zoubun_file_store::{
    GroupId,
    Vfs,
    meta::Catalog,
};
use zoubun_table_zail::IdSource;

use crate::{
    claim::{
        self,
        ClaimError,
        ReadRegistryError,
    },
    entry::{
        Registration,
        TableFormat,
    },
    format::Format,
    name::TableName,
};

/// The tables of one backend.
///
/// It keeps nothing that it read, so separate values on one backend, in one process or in several,
/// see the same tables.
#[derive(Debug)]
pub struct TableManager {
    vfs: Vfs,
    registry: Catalog,
    ids: Mutex<Box<dyn IdSource>>,
}

impl TableManager {
    /// The tables on `backend`. Does no I/O.
    ///
    /// The groups of new tables are made from `ids`. The manager reads no clock and draws no random
    /// number itself.
    pub fn new(backend: Arc<dyn ObjectStore>, ids: Box<dyn IdSource>) -> Self {
        let vfs = Vfs::new(backend);
        Self {
            registry: claim::catalog(&vfs),
            vfs,
            ids: Mutex::new(ids),
        }
    }

    /// Creates the table `name`, or opens it to write if it was created with the same declaration.
    ///
    /// Any number of callers may create one name at the same time. All that declare the same get the
    /// same table. A call that failed or was dropped can be repeated.
    ///
    /// # Errors
    ///
    /// See [`CreateError`].
    pub async fn create<F: Format>(
        &self,
        name: &TableName,
        creation: F::Creation,
    ) -> Result<F::Opened, CreateError<F::CreateError>> {
        check_name(name, F::name_in_creation(&creation)).map_err(CreateError::Name)?;
        let wanted = Registration {
            name: name.clone(),
            format: F::FORMAT,
            group: self.new_group(),
        };
        let group = claim::claim(&self.registry, wanted)
            .await
            .map_err(CreateError::Claim)?;
        F::create(&self.vfs, group, creation)
            .await
            .map_err(CreateError::Table)
    }

    /// Opens the table `name` to write.
    ///
    /// # Errors
    ///
    /// See [`WriterError`].
    pub async fn writer<F: Format>(
        &self,
        name: &TableName,
        writer: F::Writer,
    ) -> Result<F::Opened, WriterError<F::WriterError>> {
        check_name(name, F::name_in_writer(&writer)).map_err(WriterError::Name)?;
        let group = self.find(name, F::FORMAT).await;
        F::writer(&self.vfs, group.map_err(WriterError::Lookup)?, writer)
            .await
            .map_err(WriterError::Table)
    }

    /// Opens the table `name` to read. Writes nothing.
    ///
    /// # Errors
    ///
    /// See [`OpenError`].
    pub async fn open<F: Format>(
        &self,
        name: &TableName,
    ) -> Result<F::Table, OpenError<F::OpenError>> {
        let group = self.find(name, F::FORMAT).await;
        F::open(&self.vfs, group.map_err(OpenError::Lookup)?)
            .await
            .map_err(OpenError::Table)
    }

    /// Every registered name with its format and group, in the order in which they were registered.
    ///
    /// Also a name whose table was not created yet.
    ///
    /// # Errors
    ///
    /// See [`ReadRegistryError`].
    pub async fn list(&self) -> Result<Vec<Registration>, ReadRegistryError> {
        let registry = claim::read(&self.registry).await?;
        Ok(registry.tables().to_vec())
    }

    async fn find(&self, name: &TableName, requested: TableFormat) -> Result<GroupId, LookupError> {
        let registry = claim::read(&self.registry)
            .await
            .map_err(LookupError::Registry)?;
        let table = registry
            .find(name)
            .ok_or_else(|| LookupError::Unregistered(name.clone()))?;
        if table.format != requested {
            return Err(LookupError::OtherFormat {
                name: name.clone(),
                registered: table.format,
                requested,
            });
        }
        Ok(table.group)
    }

    fn new_group(&self) -> GroupId {
        // An `IdSource` that panicked half way is still one, and the claim refuses a repeated ID.
        let mut ids = self.ids.lock().unwrap_or_else(PoisonError::into_inner);
        GroupId::new(ids.unix_millis(), ids.random())
    }
}

/// Errors returned by [`TableManager::create`]. `E` is the format's own.
#[derive(Debug, thiserror::Error)]
pub enum CreateError<E> {
    /// The declaration names another table. Nothing was written.
    #[error("The table is declared under another name")]
    Name(#[source] NameMismatchError),

    /// The name could not be registered, and no table was created
    #[error("Failed to claim the name of the table")]
    Claim(#[source] ClaimError),

    /// The name is registered, and the format did not create or open the table
    ///
    /// Another create of the name goes on with the same group.
    #[error("Failed to create the table under its registered name")]
    Table(#[source] E),
}

/// Errors returned by [`TableManager::writer`]. `E` is the format's own.
#[derive(Debug, thiserror::Error)]
pub enum WriterError<E> {
    /// The declaration names another table
    #[error("The table is declared under another name")]
    Name(#[source] NameMismatchError),

    /// The name does not lead to a table of the format
    #[error("Failed to find the table to write to")]
    Lookup(#[source] LookupError),

    /// The format did not open the table
    ///
    /// Also when the name is registered and the table was not created yet.
    #[error("Failed to open the table to write")]
    Table(#[source] E),
}

/// Errors returned by [`TableManager::open`]. `E` is the format's own.
#[derive(Debug, thiserror::Error)]
pub enum OpenError<E> {
    /// The name does not lead to a table of the format
    #[error("Failed to find the table")]
    Lookup(#[source] LookupError),

    /// The format did not open the table
    ///
    /// Also when the name is registered and the table was not created yet.
    #[error("Failed to open the table")]
    Table(#[source] E),
}

/// Why a name does not lead to a table.
#[derive(Debug, thiserror::Error)]
pub enum LookupError {
    /// The registry could not be read
    #[error("Failed to read the registered names")]
    Registry(#[source] ReadRegistryError),

    /// Nobody has created a table with the name
    #[error("No table is registered with the name '{0}'")]
    Unregistered(TableName),

    /// The name stands for a table of another format
    #[error("The table '{name}' is registered with the format {registered}, not {requested}")]
    OtherFormat {
        /// The name
        name: TableName,
        /// The format it is registered with
        registered: TableFormat,
        /// The format that was asked for
        requested: TableFormat,
    },
}

fn check_name(name: &TableName, declared: &str) -> Result<(), NameMismatchError> {
    if declared == name.as_ref() {
        return Ok(());
    }
    Err(NameMismatchError {
        name: name.clone(),
        declared: declared.to_owned(),
    })
}

/// A table is asked for by one name and declared with another.
#[derive(Debug, thiserror::Error)]
#[error("The name of the table is '{name}', and its declaration says '{declared}'")]
pub struct NameMismatchError {
    /// The name that the table is asked for by
    pub name: TableName,
    /// The name in its declaration
    pub declared: String,
}
