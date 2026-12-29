//! A table as a fresh reader finds it: by its name, with nothing but the files on disk.

use std::{
    collections::BTreeMap,
    path::Path,
    sync::Arc,
};

use tests::fixtures::anvil::BlockId;
use zoubun_extractor_evm_rpc_testing::zset::weighted_rows;
use zoubun_file_store::{
    GroupId,
    Vfs,
    meta::Catalog,
};
use zoubun_file_store_testing::calls::entries;
use zoubun_table_manager::{
    LookupError,
    OpenError,
    TableManager,
    TableName,
    Zail,
};
use zoubun_table_zail::{
    Seq,
    entry::{
        self,
        Boundary,
        Entry,
    },
};

use super::{
    extractor::Ids,
    store::files,
};

/// Rows as text, each with its weight.
pub type Changes = Vec<(String, i64)>;

/// One commit and its rows, in the order stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    /// Entry 1 creates the table, so the first commit has number 2.
    pub seq: u64,
    pub entry: entry::Commit,
    pub changes: Changes,
}

/// The whole log of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableLog {
    pub commits: Vec<Commit>,
}

/// Where a table is, without its rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Progress {
    pub head: u64,
    pub settled: u64,
    pub end: Boundary,
}

impl Progress {
    /// Whether the table has read all of the history, and the chain up to this very block.
    pub fn is_at(&self, block: &BlockId) -> bool {
        self.end.position == block.number + 1 && tail_of(&self.end).as_ref() == Some(block)
    }
}

/// The last block that the tail of a table has read at `boundary`, or `None` if it has read none.
///
/// History is committed beside the tail, so this is not always the block below the position. The token
/// is version 1, a 1 for a tail that has begun or a 0, and the number and the hash of that block.
///
/// # Panics
///
/// When the token has another form.
pub fn tail_of(boundary: &Boundary) -> Option<BlockId> {
    let token = boundary.token.as_ref()?;
    let (number, rest) = match token.split_first_chunk() {
        Some(([1, 0], _)) => return None,
        Some(([1, 1], rest)) if rest.len() >= 40 => rest.split_at(8),
        _ => panic!("the token should be one that this test can read: {token:?}"),
    };
    let hex = |bytes: &[u8]| -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() };
    let number = u64::from_str_radix(&hex(number), 16);
    Some(BlockId {
        number: number.expect("8 bytes should be a number"),
        hash: format!("0x{}", hex(&rest[..32])),
    })
}

impl TableLog {
    /// The number of the newest entry.
    pub fn head(&self) -> u64 {
        self.commits.last().map_or(1, |commit| commit.seq)
    }

    /// The newest entry that nothing takes back any more.
    pub fn settled(&self) -> u64 {
        let last = self.commits.last();
        last.map_or(1, |commit| commit.entry.settled.get())
    }

    /// The commits after number `seq`.
    pub fn after(&self, seq: u64) -> &[Commit] {
        let old = self.commits.iter().take_while(|commit| commit.seq <= seq);
        &self.commits[old.count()..]
    }

    /// Those that take back others.
    pub fn undos(&self) -> impl Iterator<Item = &Commit> {
        let commits = self.commits.iter();
        commits.filter(|commit| commit.entry.undoes.is_some())
    }

    /// The sum of the weights per distinct row, without those that are 0.
    pub fn sum(&self) -> BTreeMap<String, i64> {
        sum(changes(&self.commits))
    }
}

/// All changes of these commits, in their order.
pub fn changes(commits: &[Commit]) -> Changes {
    let changes = commits.iter().flat_map(|commit| &commit.changes);
    changes.cloned().collect()
}

pub fn sum(changes: Changes) -> BTreeMap<String, i64> {
    let mut sum = BTreeMap::<_, i64>::new();
    for (row, weight) in changes {
        *sum.entry(row).or_default() += weight;
    }
    sum.retain(|_, weight| *weight != 0);
    sum
}

fn tables(root: &Path) -> TableManager {
    TableManager::new(Arc::new(files(root)), Box::new(Ids))
}

/// The tables that the registry holds, by their names.
pub async fn registered(root: &Path) -> Vec<(TableName, GroupId)> {
    let listed = tables(root).list().await;
    let listed = listed.expect("the registry should be readable").into_iter();
    listed.map(|table| (table.name, table.group)).collect()
}

/// Where the table is, or `None` until an extractor has created it.
///
/// # Panics
///
/// When the table cannot be read.
pub async fn progress(root: &Path, name: &TableName) -> Option<Progress> {
    let table = match tables(root).open::<Zail>(name).await {
        Ok(table) => table,
        Err(
            OpenError::Lookup(LookupError::Unregistered(_))
            | OpenError::Table(zoubun_table_zail::OpenError::NoTable),
        ) => return None,
        Err(err) => panic!("{name} should open: {err:?}"),
    };
    let head = table.head();
    let end = match entry(&catalog(root, name).await, head).await {
        Entry::Create(creation) => creation.end,
        Entry::Append(commit) => commit.end,
    };
    Some(Progress {
        head: head.get(),
        settled: table.settled().get(),
        end,
    })
}

/// Reads every commit of the table.
pub async fn read(root: &Path, name: &TableName) -> TableLog {
    let table = tables(root).open::<Zail>(name).await;
    let table = table.expect("the table should be found by its name");
    let catalog = catalog(root, name).await;
    let mut commits = Vec::new();
    for seq in 2..=table.head().get() {
        let Entry::Append(entry) = entry(&catalog, Seq::new(seq)).await else {
            panic!("entry {seq} of {name} should be a commit");
        };
        let files = table.files(Seq::new(seq - 1), Seq::new(seq));
        let mut changes = Changes::new();
        for file in files.expect("the commit should be known") {
            let batches = table.read(&file).await.expect("a file should be read");
            changes.extend(batches.iter().flat_map(weighted_rows));
        }
        commits.push(Commit {
            seq,
            entry,
            changes,
        });
    }
    TableLog { commits }
}

/// The entries of the table. A [`Table`](zoubun_table_zail::Table) does not show what a commit took
/// back.
async fn catalog(root: &Path, name: &TableName) -> Catalog {
    let mut registered = registered(root).await.into_iter();
    let table = registered.find(|(registered, _)| registered == name);
    let (_, group) = table.expect("the table should be registered");
    Vfs::new(Arc::new(files(root))).catalog(group, entries())
}

async fn entry(catalog: &Catalog, seq: Seq) -> Entry {
    let content = catalog.entry(seq).await;
    Entry::decode(&content.expect("the entry should be read")).expect("the entry should decode")
}
