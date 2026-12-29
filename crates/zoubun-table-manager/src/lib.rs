//! Tables by name: the one place where a table of any format is created, opened and listed.
//!
//! A format crate, such as [`zoubun_table_zail`], stores a table in a group of the
//! [filesystem](zoubun_file_store). It knows neither names nor other formats. [`TableManager`] adds
//! both, so a producer that restarts finds its table again by the name it gave it.
//!
//! # The registry
//!
//! The names are a log in one reserved group, [`REGISTRY`], of the backend that holds the tables.
//! Its entries are JSON, numbered from 1 without a gap, and each [registers](entry::Registration)
//! one name with its format and its group. The tables are the fold of the whole log. No name and no
//! group is registered twice, and nothing is ever removed.
//!
//! Every operation reads the whole registry, one request per table ever registered. An index is
//! later work.
//!
//! # Creating
//!
//! [`TableManager::create`] first [claims](protocol) the name and then runs the format's own create
//! on the registered group. A crash between the two leaves a registered name without a table: the
//! same call goes on from there, and [`TableManager::open`] reports that there is no table. Any
//! number of callers may create one name at the same time. One group is registered, and all get it.
//!
//! # What the store must provide
//!
//! Conditional writes: a store that answers that it has none is refused. The other needs are those
//! of the [filesystem](zoubun_file_store).

mod claim;
pub mod entry;
mod format;
pub mod invariants;
mod manager;
mod name;
pub mod protocol;
mod registry;
#[cfg(test)]
mod tests;

pub use self::{
    claim::{
        ClaimError,
        ClaimRequestError,
        ReadRegistryError,
    },
    entry::REGISTRY,
    format::{
        Format,
        Zail,
        ZailCreation,
        ZailWriter,
    },
    manager::{
        CreateError,
        LookupError,
        NameMismatchError,
        OpenError,
        TableManager,
        WriterError,
    },
    name::{
        ParseTableNameError,
        TableName,
    },
    registry::{
        Registry,
        RegistryError,
    },
};
