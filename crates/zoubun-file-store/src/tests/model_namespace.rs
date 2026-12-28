//! Conformance: random operations on the filesystem and on its model, every outcome compared.

use std::{
    cell::RefCell,
    collections::{
        BTreeMap,
        BTreeSet,
    },
    ops::Range,
    sync::Arc,
};

use bytes::Bytes;
use futures::{
    Stream,
    TryStreamExt as _,
};
use object_store::ObjectStore;
use proptest::{
    prelude::*,
    test_runner::{
        RngSeed,
        TestCaseError,
        TestError,
        TestRunner,
    },
};

use super::backends::{
    backends,
    extension,
    file,
    group,
    place,
};
use crate::{
    GroupId,
    Vfs,
    data::{
        CreateError,
        DeleteError,
        OpenError,
        ReadError,
    },
    meta::{
        EntryError,
        ListError,
        PublishError,
        RetireError,
        Seq,
    },
    model::Namespace,
};

const FILE_EXTENSIONS: [&str; 2] = ["parquet", "idx"];
const MALFORMED: &str = "42.json";

/// The situations the generated operations must reach for the comparison to mean anything.
const SITUATIONS: [&str; 15] = [
    "a listing after a delete",
    "a listing after a retire",
    "a listing with a malformed name",
    "a published number offered by the other Vfs",
    "a range cut off at the end of the file",
    "a range inside the file",
    "a read of a file deleted while it was open",
    "a retired number published again",
    "create on an existing file",
    "delete of a missing file",
    "files of two extensions in one listing",
    "publish on an existing entry",
    "retire of a missing entry",
    "seqs_after in the middle of a log",
    "two groups with objects at the same time",
];

/// One operation. The small numbers index into a few names, so that operations meet.
#[derive(Debug, Clone)]
enum Op {
    Publish {
        seq: u64,
        content: Vec<u8>,
    },
    Entry {
        seq: u64,
    },
    Seqs,
    SeqsAfter {
        seq: u64,
    },
    Retire {
        seq: u64,
    },
    List,
    Create {
        file: u8,
        extension: usize,
        content: Vec<u8>,
    },
    Read {
        file: u8,
        extension: usize,
    },
    ReadRange {
        file: u8,
        extension: usize,
        range: Range<u64>,
    },
    Delete {
        file: u8,
        extension: usize,
    },
    DeleteWhileOpen {
        file: u8,
        extension: usize,
    },
    Groups,
    PlaceMalformed,
}

/// An operation, the `Vfs` value that performs it and the group it is performed in.
type Step = (Op, usize, u8);

#[test]
fn vfs_with_random_operations_matches_the_model() {
    //* Given
    let mut runner = TestRunner::new(ProptestConfig {
        cases: 512,
        rng_seed: RngSeed::Fixed(27),
        failure_persistence: None,
        ..ProptestConfig::default()
    });
    let reached = RefCell::new([BTreeSet::new(), BTreeSet::new()]);

    //* When
    let result = runner.run(&prop::collection::vec(step(), 0..60), |steps| {
        futures::executor::block_on(async {
            for (index, backend) in backends().await.into_iter().enumerate() {
                let mut run = Run::new(backend);
                for step in &steps {
                    run.perform(step).await?;
                }
                run.compare_everything_from_a_new_vfs().await?;
                reached.borrow_mut()[index].append(&mut run.reached);
            }
            Ok(())
        })
    });

    //* Then
    if let Err(TestError::Fail(reason, steps)) = result {
        panic!("{reason}\nminimal failing input: {steps:#?}");
    }
    let every = BTreeSet::from(SITUATIONS);
    for reached in reached.into_inner() {
        assert_eq!(reached, every, "the input should reach every situation");
    }
}

fn step() -> impl Strategy<Value = Step> {
    let seq = || prop::sample::select(vec![0_u64, 1, 9, 10, 42]);
    let content = || prop::collection::vec(0..4_u8, 0..6);
    let any_file = || (0..3_u8, 0..FILE_EXTENSIONS.len());
    let op = prop_oneof![
        12 => (seq(), content()).prop_map(|(seq, content)| Op::Publish { seq, content }),
        4 => seq().prop_map(|seq| Op::Entry { seq }),
        4 => Just(Op::Seqs),
        4 => seq().prop_map(|seq| Op::SeqsAfter { seq }),
        6 => seq().prop_map(|seq| Op::Retire { seq }),
        4 => Just(Op::List),
        12 => (any_file(), content()).prop_map(|((file, extension), content)| Op::Create {
            file,
            extension,
            content,
        }),
        4 => any_file().prop_map(|(file, extension)| Op::Read { file, extension }),
        6 => (any_file(), 0..7_u64, 0..7_u64).prop_map(|((file, extension), start, end)| {
            Op::ReadRange { file, extension, range: start..end }
        }),
        5 => any_file().prop_map(|(file, extension)| Op::Delete { file, extension }),
        2 => any_file().prop_map(|(file, extension)| Op::DeleteWhileOpen { file, extension }),
        3 => Just(Op::Groups),
        1 => Just(Op::PlaceMalformed),
    ];
    (op, 0..2_usize, 1..3_u8)
}

/// Both implementations, and what the test remembers to recognise a situation.
struct Run {
    backend: Arc<dyn ObjectStore>,
    vfs: [Vfs; 2],
    model: Namespace,
    reached: BTreeSet<&'static str>,
    /// The groups with a malformed name among their entries. The model has no such name.
    malformed: BTreeSet<GroupId>,
    publishers: BTreeMap<(GroupId, Seq), usize>,
    retired: BTreeSet<(GroupId, Seq)>,
    deleted_in: BTreeSet<GroupId>,
}

impl Run {
    fn new(backend: Arc<dyn ObjectStore>) -> Self {
        Self {
            vfs: [
                Vfs::new(Arc::clone(&backend)),
                Vfs::new(Arc::clone(&backend)),
            ],
            backend,
            model: Namespace::default(),
            reached: BTreeSet::new(),
            malformed: BTreeSet::new(),
            publishers: BTreeMap::new(),
            retired: BTreeSet::new(),
            deleted_in: BTreeSet::new(),
        }
    }

    fn reach(&mut self, situation: &'static str, reached: bool) {
        if reached {
            self.reached.insert(situation);
        }
    }

    async fn perform(&mut self, (op, via, in_group): &Step) -> Result<(), TestCaseError> {
        let group = group(*in_group);
        let json = extension("json");
        let vfs = self.vfs[*via].clone();
        let catalog = vfs.catalog(group, json.clone());
        match op.clone() {
            Op::Publish { seq, content } => {
                let (seq, content) = (Seq::new(seq), Bytes::from(content));
                let real = catalog.publish(seq, content.clone()).await;
                let model = self.model.publish(group, &json, seq, content);
                prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                if real.is_ok() {
                    self.publishers.insert((group, seq), *via);
                    let again = self.retired.contains(&(group, seq));
                    self.reach("a retired number published again", again);
                } else {
                    self.reach("publish on an existing entry", true);
                    let other = self.publishers.get(&(group, seq)) != Some(via);
                    self.reach("a published number offered by the other Vfs", other);
                }
            }
            Op::Entry { seq } => {
                let real = catalog.entry(Seq::new(seq)).await;
                let model = self.model.entry(group, &json, Seq::new(seq));
                prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
            }
            Op::Seqs => {
                let real = collect(catalog.seqs()).await;
                let model = self.model.seqs(group, &json);
                self.compare_entries(group, real, model)?;
                let after = self.retired.iter().any(|(owner, _)| *owner == group);
                self.reach("a listing after a retire", after);
            }
            Op::SeqsAfter { seq } => {
                let real = collect(catalog.seqs_after(Seq::new(seq))).await;
                let model = self.model.seqs_after(group, &json, Seq::new(seq));
                let all = self.model.seqs(group, &json);
                if let (Ok(above), Ok(all)) = (&model, &all) {
                    let middle = !above.is_empty() && above.len() < all.len();
                    self.reach("seqs_after in the middle of a log", middle);
                }
                self.compare_entries(group, real, model)?;
            }
            Op::Retire { seq } => {
                let seq = Seq::new(seq);
                let existed = self.model.entry(group, &json, seq).is_ok();
                let real = catalog.retire(seq).await;
                let model = self.model.retire(group, &json, seq);
                prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                if existed {
                    self.retired.insert((group, seq));
                }
                self.reach("retire of a missing entry", !existed);
            }
            Op::List => {
                let real = collect(catalog.list()).await;
                let model = self.model.list(group);
                prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                let found = model.expect("the model should hold no foreign file");
                let kinds = found.iter().map(|entry| &entry.extension);
                let two = kinds.collect::<BTreeSet<_>>().len() == 2;
                self.reach("files of two extensions in one listing", two);
                let after = self.deleted_in.contains(&group);
                self.reach("a listing after a delete", after);
            }
            Op::Create {
                file: id,
                extension: kind,
                content,
            } => {
                let kind = extension(FILE_EXTENSIONS[kind]);
                let content = Bytes::from(content);
                let files = vfs.files(group, kind.clone());
                let real = files.create(file(id), content.clone()).await;
                let model = self.model.create(group, &kind, file(id), content);
                prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                self.reach("create on an existing file", real.is_err());
            }
            Op::Read {
                file: id,
                extension: kind,
            } => {
                let kind = extension(FILE_EXTENSIONS[kind]);
                let real = vfs.files(group, kind.clone()).open(file(id)).await;
                let model = self.model.open(group, &kind, file(id));
                let size = real.as_ref().map(|opened| opened.size());
                prop_assert_eq!(size.outcome(), model.outcome(), "{:?}", op);
                if let Ok(opened) = real {
                    let real = opened.read().await;
                    let model = self.model.read(group, &kind, file(id));
                    prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                }
            }
            Op::ReadRange {
                file: id,
                extension: kind,
                range,
            } => {
                let kind = extension(FILE_EXTENSIONS[kind]);
                let Ok(opened) = vfs.files(group, kind.clone()).open(file(id)).await else {
                    return Ok(());
                };
                let real = opened.read_range(range.clone()).await;
                let model = self.model.read_range(group, &kind, file(id), range.clone());
                prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                let cut = range.end > opened.size();
                self.reach(
                    "a range cut off at the end of the file",
                    real.is_ok() && cut,
                );
                self.reach("a range inside the file", real.is_ok() && !cut);
            }
            Op::Delete {
                file: id,
                extension: kind,
            } => {
                let kind = extension(FILE_EXTENSIONS[kind]);
                self.delete(&vfs, group, &kind, id).await?;
            }
            Op::DeleteWhileOpen {
                file: id,
                extension: kind,
            } => {
                let kind = extension(FILE_EXTENSIONS[kind]);
                let opened = vfs.files(group, kind.clone()).open(file(id)).await;
                self.delete(&vfs, group, &kind, id).await?;
                if let Ok(opened) = opened {
                    let real = opened.read().await;
                    let model = self.model.read(group, &kind, file(id));
                    prop_assert_eq!(real.outcome(), model.outcome(), "{:?}", op);
                    self.reach("a read of a file deleted while it was open", true);
                }
            }
            Op::Groups => {
                let real = collect(vfs.groups()).await;
                let mut model = self.model.groups().expect("the model should list groups");
                // The model does not know the malformed name, but it makes its group exist.
                model.extend(&self.malformed);
                self.reach("two groups with objects at the same time", model.len() == 2);
                prop_assert_eq!(real.outcome(), Ok::<_, ListError>(model).outcome());
            }
            Op::PlaceMalformed => {
                if self.malformed.insert(group) {
                    place(&self.backend, &format!("{group}/meta/{MALFORMED}")).await;
                }
            }
        }
        Ok(())
    }

    async fn delete(
        &mut self,
        vfs: &Vfs,
        group: GroupId,
        kind: &crate::Extension,
        id: u8,
    ) -> Result<(), TestCaseError> {
        let existed = self.model.open(group, kind, file(id)).is_ok();
        let real = vfs.files(group, kind.clone()).delete(file(id)).await;
        let model = self.model.delete(group, kind, file(id));
        prop_assert_eq!(real.outcome(), model.outcome(), "delete {}", id);
        if existed {
            self.deleted_in.insert(group);
        }
        self.reach("delete of a missing file", !existed);
        Ok(())
    }

    /// Compares two listings of entries, or requires `Foreign` where a malformed name was placed.
    ///
    /// The malformed name sorts above every generated number, so `seqs_after` meets it too.
    fn compare_entries(
        &mut self,
        group: GroupId,
        real: Result<BTreeSet<Seq>, ListError>,
        model: Result<BTreeSet<Seq>, ListError>,
    ) -> Result<(), TestCaseError> {
        if self.malformed.contains(&group) {
            prop_assert_eq!(real.outcome(), format!("Foreign {MALFORMED}"));
            self.reach("a listing with a malformed name", true);
        } else {
            prop_assert_eq!(real.outcome(), model.outcome());
        }
        Ok(())
    }

    /// The backend alone holds the state: a `Vfs` that saw no operation reads all of it.
    async fn compare_everything_from_a_new_vfs(&mut self) -> Result<(), TestCaseError> {
        self.vfs = [
            Vfs::new(Arc::clone(&self.backend)),
            Vfs::new(Arc::clone(&self.backend)),
        ];
        for in_group in [1, 2] {
            let mut ops = vec![Op::Groups, Op::Seqs, Op::List];
            ops.extend([0, 1, 9, 10, 42].map(|seq| Op::Entry { seq }));
            for extension in 0..FILE_EXTENSIONS.len() {
                ops.extend((0..3).map(|file| Op::Read { file, extension }));
            }
            for op in ops {
                self.perform(&(op, 0, in_group)).await?;
            }
        }
        Ok(())
    }
}

/// The items of a listing that ended cleanly, or the error that ended it. Fails on a repeated item.
async fn collect<T: Ord + std::fmt::Debug>(
    listing: impl Stream<Item = Result<T, ListError>>,
) -> Result<BTreeSet<T>, ListError> {
    let items = listing.try_collect::<Vec<_>>().await?;
    let count = items.len();
    let items = BTreeSet::from_iter(items);
    assert_eq!(items.len(), count, "a listing should not repeat an item");
    Ok(items)
}

/// The part of a result that both implementations must agree on: the value, or which error it is.
/// The upstream errors inside differ and cannot be compared.
trait Outcome {
    fn outcome(&self) -> String;
}

impl<T: std::fmt::Debug, E: Kind> Outcome for Result<T, E> {
    fn outcome(&self) -> String {
        match self {
            Ok(value) => format!("Ok {value:?}"),
            Err(err) => err.kind(),
        }
    }
}

trait Kind {
    fn kind(&self) -> String;
}

impl<E: Kind> Kind for &E {
    fn kind(&self) -> String {
        (*self).kind()
    }
}

macro_rules! kinds {
    ($($error:ident { $($variant:ident),+ })+) => {$(
        impl Kind for $error {
            fn kind(&self) -> String {
                match self {
                    $(Self::$variant(_) => stringify!($variant).to_owned(),)+
                }
            }
        }
    )+};
}

kinds! {
    PublishError { Taken, Unsupported, Indeterminate }
    EntryError { NotFound, Failed }
    RetireError { Indeterminate }
    CreateError { AlreadyExists, Unsupported, Indeterminate }
    OpenError { NotFound, Failed }
    ReadError { NotFound, Failed }
    DeleteError { Indeterminate }
}

impl Kind for ListError {
    fn kind(&self) -> String {
        match self {
            Self::Foreign { name } => format!("Foreign {name}"),
            Self::Failed(_) => "Failed".to_owned(),
        }
    }
}

#[test]
fn seqs_with_two_entry_extensions_matches_the_model() {
    //* Given
    let (json, avro) = (extension("json"), extension("avro"));
    let published = [(1, &avro), (2, &json), (2, &avro), (3, &json)];
    let mut model = Namespace::default();
    for (seq, kind) in published {
        model
            .publish(group(1), kind, Seq::new(seq), Bytes::new())
            .expect("the name should be free");
    }
    let vfs = futures::executor::block_on(async {
        let [backend, _] = backends().await;
        let vfs = Vfs::new(backend);
        for (seq, kind) in published {
            vfs.catalog(group(1), kind.clone())
                .publish(Seq::new(seq), Bytes::new())
                .await
                .expect("the name should be free");
        }
        vfs
    });

    //* When
    let real = futures::executor::block_on(async {
        let (as_json, as_avro) = (
            vfs.catalog(group(1), json.clone()),
            vfs.catalog(group(1), avro.clone()),
        );
        [
            collect(as_json.seqs()).await.outcome(),
            collect(as_json.seqs_after(Seq::new(1))).await.outcome(),
            collect(as_json.seqs_after(Seq::new(2))).await.outcome(),
            collect(as_avro.seqs_after(Seq::new(2))).await.outcome(),
        ]
    });

    //* Then
    let expected = [
        model.seqs(group(1), &json).outcome(),
        model.seqs_after(group(1), &json, Seq::new(1)).outcome(),
        model.seqs_after(group(1), &json, Seq::new(2)).outcome(),
        model.seqs_after(group(1), &avro, Seq::new(2)).outcome(),
    ];
    assert_eq!(real, expected, "both should refuse the other extension");
    assert_eq!(
        real[0], "Foreign 00000000000000000001.avro",
        "the first name is foreign"
    );
}
