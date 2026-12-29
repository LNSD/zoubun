//! What the manager needs of a table format, and the formats that it knows.

use zoubun_file_store::{
    GroupId,
    Vfs,
};
use zoubun_table_zail::{
    self as zail,
    Storage,
    TableDeclaration,
    WriterSetup,
    entry::{
        Boundary,
        Source,
    },
};

use crate::entry::TableFormat;

/// The lifecycle of a table: created, opened to write, and opened to read.
///
/// Whatever else a table can do is on the values that its format returns. The trait is sealed,
/// because the registry stores which formats there are.
pub trait Format: sealed::Sealed {
    /// How the registry names it.
    const FORMAT: TableFormat;

    /// What a new table is made from.
    type Creation: Send;
    /// What a table is opened to write with.
    type Writer: Send;
    /// A table that is open to write.
    type Opened;
    /// A table that is open to read.
    type Table;
    /// Why a table is not created.
    type CreateError: std::error::Error + Send + Sync + 'static;
    /// Why a table is not opened to write.
    type WriterError: std::error::Error + Send + Sync + 'static;
    /// Why a table is not opened to read.
    type OpenError: std::error::Error + Send + Sync + 'static;

    /// The name that the table has in its own declaration.
    fn name_in_creation(creation: &Self::Creation) -> &str;

    /// The name that the table has in its writer's declaration.
    fn name_in_writer(writer: &Self::Writer) -> &str;

    /// Creates the table in `group`, or opens it if it was created with the same declaration.
    fn create(
        vfs: &Vfs,
        group: GroupId,
        creation: Self::Creation,
    ) -> impl Future<Output = Result<Self::Opened, Self::CreateError>> + Send;

    /// Opens the table in `group` to write.
    fn writer(
        vfs: &Vfs,
        group: GroupId,
        writer: Self::Writer,
    ) -> impl Future<Output = Result<Self::Opened, Self::WriterError>> + Send;

    /// Opens the table in `group` to read. Writes nothing.
    fn open(
        vfs: &Vfs,
        group: GroupId,
    ) -> impl Future<Output = Result<Self::Table, Self::OpenError>> + Send;
}

/// The format of [`zoubun_table_zail`].
#[derive(Debug, Clone, Copy)]
pub enum Zail {}

/// The arguments of [`zoubun_table_zail::create`], without the storage.
#[derive(Debug)]
pub struct ZailCreation {
    /// The writer
    pub setup: WriterSetup,
    /// What the table holds. Its name must be the one that it is created by.
    pub table: TableDeclaration,
    /// Where the rows come from
    pub source: Source,
    /// Where the first commit starts
    pub start: Boundary,
}

/// The arguments of [`zoubun_table_zail::open`], without the storage.
#[derive(Debug)]
pub struct ZailWriter {
    /// The writer
    pub setup: WriterSetup,
    /// What the table holds. Its name must be the one that it is opened by.
    pub table: TableDeclaration,
    /// Where the rows come from
    pub source: Source,
}

impl Format for Zail {
    const FORMAT: TableFormat = TableFormat::Zail;

    type Creation = ZailCreation;
    type Writer = ZailWriter;
    type Opened = zail::Opened;
    type Table = zail::Table;
    type CreateError = zail::CreateError;
    type WriterError = zail::OpenError;
    type OpenError = zail::OpenError;

    fn name_in_creation(creation: &ZailCreation) -> &str {
        &creation.table.name
    }

    fn name_in_writer(writer: &ZailWriter) -> &str {
        &writer.table.name
    }

    async fn create(
        vfs: &Vfs,
        group: GroupId,
        creation: ZailCreation,
    ) -> Result<zail::Opened, zail::CreateError> {
        let ZailCreation {
            setup,
            table,
            source,
            start,
        } = creation;
        zail::create(Storage::new(vfs, group), setup, table, source, start).await
    }

    async fn writer(
        vfs: &Vfs,
        group: GroupId,
        writer: ZailWriter,
    ) -> Result<zail::Opened, zail::OpenError> {
        let ZailWriter {
            setup,
            table,
            source,
        } = writer;
        zail::open(Storage::new(vfs, group), setup, &table, &source).await
    }

    async fn open(vfs: &Vfs, group: GroupId) -> Result<zail::Table, zail::OpenError> {
        zail::Table::open(Storage::new(vfs, group)).await
    }
}

mod sealed {
    pub trait Sealed {}

    impl Sealed for super::Zail {}
}
