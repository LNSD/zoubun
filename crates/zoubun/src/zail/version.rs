//! Which version of a table a provider is pinned to.

use zoubun_file_store::meta::Seq;
use zoubun_table_zail::Table;

/// A version of a table, chosen when a provider is built.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum Version {
    /// The newest one that the given [`Table`] knows. An undo commit can take its rows back.
    #[default]
    Head,
    /// The newest one that no undo commit will take back.
    Settled,
    /// The one of this number.
    At(Seq),
}

impl Version {
    pub(super) fn resolve(self, table: &Table) -> Seq {
        match self {
            Self::Head => table.head(),
            Self::Settled => table.settled(),
            Self::At(seq) => seq,
        }
    }
}
