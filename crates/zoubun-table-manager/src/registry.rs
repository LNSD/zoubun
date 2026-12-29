//! The registered tables, as the fold of the log.

use zoubun_file_store::{
    GroupId,
    meta::Seq,
};

use crate::{
    entry::Registration,
    invariants,
    name::TableName,
};

/// The registered tables up to a head, in the order of their entries.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Registry {
    tables: Vec<Registration>,
}

impl Registry {
    /// Adds the entry after the head.
    ///
    /// # Errors
    ///
    /// Returns the rule that the entry breaks, and does not add it. See [`RegistryError`].
    pub fn push(&mut self, table: Registration) -> Result<(), RegistryError> {
        let after = || self.tables.iter().chain([&table]);
        if !invariants::names_are_unique(after()) {
            return Err(RegistryError::NameTwice(table.name));
        }
        if !invariants::groups_are_unique(after()) {
            return Err(RegistryError::GroupTwice(table.group));
        }
        self.tables.push(table);
        Ok(())
    }

    /// The table that `name` stands for.
    pub fn find(&self, name: &TableName) -> Option<&Registration> {
        self.tables.iter().find(|table| table.name == *name)
    }

    /// Every table.
    pub fn tables(&self) -> &[Registration] {
        &self.tables
    }

    /// The number of the next entry.
    pub fn next(&self) -> Seq {
        Seq::new(self.tables.len() as u64 + 1)
    }
}

/// Errors returned by [`Registry::push`]: the log is not one that this crate writes.
///
/// Nothing repairs it. Reading on would give one name two tables, or two names one.
#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    /// The name stands for another table already
    #[error("The name '{0}' is registered a second time")]
    NameTwice(TableName),

    /// The group is that of another name, or the registry's own
    #[error("The group {0} is already in use")]
    GroupTwice(GroupId),
}
