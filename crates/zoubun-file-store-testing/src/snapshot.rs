//! What the backend holds at one moment, read from its keys.
//!
//! The keys are read here a second time, from their written layout and not with the filesystem's own
//! parser: a listing that skipped a name would otherwise be compared with itself.

use std::collections::{
    BTreeMap,
    BTreeSet,
};

use zoubun_file_store::{
    GroupId,
    meta::Seq,
    model::Namespace,
};

use crate::{
    calls::{
        Object,
        entries,
        files,
    },
    faults::{
        FaultStore,
        StoredObject,
    },
};

/// One of the two kinds of object in a group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Segment {
    /// The entries
    Meta,
    /// The files
    Data,
}

/// The name of an object that the filesystem did not write.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ForeignName {
    /// The group it is in
    pub group: GroupId,
    /// The segment of the group it is in
    pub segment: Segment,
    /// Its name within the segment
    pub name: String,
}

impl ForeignName {
    /// The physical key.
    pub fn key(&self) -> String {
        let segment = match self.segment {
            Segment::Meta => "meta",
            Segment::Data => "data",
        };
        format!("{}/{segment}/{}", self.group, self.name)
    }
}

/// What a physical key names.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Named {
    /// An object of the filesystem
    Object(Object),
    /// Any other object
    Foreign(ForeignName),
}

/// Reads a physical key.
///
/// # Panics
///
/// When the key is not in a segment of a group, where nothing in these tests writes.
pub fn read_key(key: &str) -> Named {
    let parts = key.splitn(3, '/').collect::<Vec<_>>();
    let [group, segment, name] = parts[..] else {
        panic!("'{key}' is in no segment");
    };
    let group = group.parse().expect("the key should start with a group");
    let segment = match segment {
        "meta" => Segment::Meta,
        "data" => Segment::Data,
        _ => panic!("'{key}' is in an unknown segment"),
    };
    // A name that does not parse is what `Foreign` stands for, so the reason is not lost.
    let object = match segment {
        Segment::Meta => name
            .strip_suffix(".json")
            .filter(|digits| digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
            .and_then(|digits| digits.parse().ok())
            .map(|seq| Object::Entry(group, Seq::new(seq))),
        Segment::Data => name
            .strip_suffix(".parquet")
            .and_then(|file| file.parse().ok())
            .map(|file| Object::File(group, file)),
    };
    object.map_or_else(
        || {
            Named::Foreign(ForeignName {
                group,
                segment,
                name: name.to_owned(),
            })
        },
        Named::Object,
    )
}

/// The objects of a backend.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Snapshot {
    /// The objects of the filesystem
    pub namespace: Namespace,
    /// The same objects, by name
    pub objects: BTreeMap<Object, StoredObject>,
    /// All others
    pub foreign: BTreeSet<ForeignName>,
}

impl Snapshot {
    /// Reads every object of `store`, past its faults.
    pub fn of(store: &FaultStore) -> Self {
        let mut snapshot = Self::default();
        for stored in store.objects() {
            match read_key(&stored.key) {
                Named::Object(object) => {
                    let content = stored.content.clone();
                    let added = match object {
                        Object::Entry(group, seq) => snapshot
                            .namespace
                            .publish(group, &entries(), seq, content)
                            .is_ok(),
                        Object::File(group, file) => snapshot
                            .namespace
                            .create(group, &files(), file, content)
                            .is_ok(),
                    };
                    assert!(
                        added,
                        "'{}' should be the only key of its object",
                        stored.key
                    );
                    snapshot.objects.insert(object, stored);
                }
                Named::Foreign(name) => {
                    snapshot.foreign.insert(name);
                }
            }
        }
        snapshot
    }
}
