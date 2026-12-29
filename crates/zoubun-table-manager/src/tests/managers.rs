//! Tables by name, as their callers see them.

use std::sync::Arc;

use futures::stream::BoxStream;
use object_store::{
    CopyOptions,
    GetOptions,
    GetResult,
    ListResult,
    MultipartUpload,
    ObjectMeta,
    ObjectStore,
    PutMultipartOptions,
    PutOptions,
    PutPayload,
    PutResult,
    path::Path,
};
use zoubun_file_store::meta::Seq;
use zoubun_file_store_testing::faults::{
    Effect,
    FaultStore,
};
use zoubun_table_zail as zail;

use super::shared::{
    append,
    blocks,
    chain,
    creation,
    first_group,
    ids,
    manager,
    name,
    register,
    registered,
    registration,
    writing,
};
use crate::{
    ClaimError,
    CreateError,
    LookupError,
    OpenError,
    TableManager,
    WriterError,
    Zail,
    entry::TableFormat,
};

#[tokio::test]
async fn create_with_one_name_at_the_same_time_gives_both_one_table() {
    //* Given
    let store = FaultStore::scripted();
    let (one, two) = (slow_manager(&store, 1), slow_manager(&store, 2));
    let logs = name("logs");

    //* When
    let (first, second) = futures::join!(
        one.create::<Zail>(&logs, creation("logs", 1)),
        two.create::<Zail>(&logs, creation("logs", 2)),
    );

    //* Then
    second.expect("the second should get the table");
    assert_eq!(refused(&store), 2, "a claim and a creation should be lost");
    append(first.expect("the first should get the table"), 0).await;
    let seen = two.open::<Zail>(&logs).await.expect("it should open");
    assert_eq!(blocks(&seen).await, [0], "the second sees the first");
    let writer = two.writer::<Zail>(&logs, writing("logs", 2)).await;
    append(writer.expect("it should open to write"), 1).await;
    let seen = one.open::<Zail>(&logs).await.expect("it should open");
    assert_eq!(blocks(&seen).await, [0, 1], "the first sees the second");
    assert_eq!(registered(&store).len(), 1, "one entry should be written");
}

#[tokio::test]
async fn create_with_two_names_at_one_head_registers_both() {
    //* Given
    let store = FaultStore::scripted();
    let (one, two) = (slow_manager(&store, 1), slow_manager(&store, 2));
    let (logs, transactions) = (name("logs"), name("transactions"));

    //* When
    let (first, second) = futures::join!(
        one.create::<Zail>(&logs, creation("logs", 1)),
        two.create::<Zail>(&transactions, creation("transactions", 2)),
    );

    //* Then
    first.expect("the first should be created");
    second.expect("the second should be created");
    let listed = one.list().await.expect("the tables should be listed");
    assert_eq!(
        listed,
        [
            registration("logs", TableFormat::Zail, first_group(1)),
            registration("transactions", TableFormat::Zail, first_group(2)),
        ]
    );
    assert_eq!(refused(&store), 1, "one claim should have been lost");
}

#[tokio::test]
async fn create_after_a_crash_goes_on_with_the_registered_group() {
    //* Given
    let store = FaultStore::scripted();
    let logs = registration("logs", TableFormat::Zail, first_group(9));
    register(&store, 1, logs.encode()).await;
    let tables = manager(&store, 1);
    let absent = tables.open::<Zail>(&logs.name).await;
    let absent = absent.expect_err("there should be no table yet");
    assert!(
        matches!(absent, OpenError::Table(zail::OpenError::NoTable)),
        "it should have no table: {absent:?}"
    );

    //* When
    let created = tables.create::<Zail>(&logs.name, creation("logs", 1)).await;

    //* Then
    created.expect("the table should be created");
    tables
        .open::<Zail>(&logs.name)
        .await
        .expect("the table should open");
    let created_in = format!("{}/meta/{:020}.json", logs.group, 1);
    assert!(
        store
            .objects()
            .iter()
            .any(|stored| stored.key == created_in),
        "the table should be in the registered group"
    );
    assert_eq!(registered(&store), [(Seq::new(1), logs)].into());
}

#[tokio::test]
async fn writer_after_a_restart_resumes_the_table() {
    //* Given
    let store = FaultStore::scripted();
    let logs = name("logs");
    let created = manager(&store, 1)
        .create::<Zail>(&logs, creation("logs", 1))
        .await;
    append(created.expect("the table should be created"), 0).await;
    let restarted = manager(&store, 2);

    //* When
    let writer = restarted.writer::<Zail>(&logs, writing("logs", 2)).await;

    //* Then
    let writer = writer.expect("the table should open to write");
    assert_eq!(writer.head(), Seq::new(2), "it should find the commit");
    append(writer, 1).await;
    let read = manager(&store, 3).open::<Zail>(&logs).await;
    assert_eq!(blocks(&read.expect("it should open")).await, [0, 1]);
}

#[tokio::test]
async fn open_with_an_unknown_name_is_refused() {
    //* Given
    let store = FaultStore::scripted();
    let tables = manager(&store, 1);
    let created = tables
        .create::<Zail>(&name("logs"), creation("logs", 1))
        .await;
    created.expect("the table should be created");
    let unknown = name("blocks");

    //* When
    let opened = tables.open::<Zail>(&unknown).await;

    //* Then
    let err = opened.expect_err("the name should be refused");
    assert!(
        matches!(&err, OpenError::Lookup(LookupError::Unregistered(name)) if *name == unknown),
        "it should be unregistered: {err:?}"
    );
    assert!(chain(err).contains("'blocks'"), "it should name the table");
}

#[tokio::test]
async fn writer_with_an_unknown_name_is_refused() {
    //* Given
    let store = FaultStore::scripted();

    //* When
    let opened = manager(&store, 1)
        .writer::<Zail>(&name("logs"), writing("logs", 1))
        .await;

    //* Then
    let err = opened.expect_err("the name should be refused");
    assert!(
        matches!(err, WriterError::Lookup(LookupError::Unregistered(_))),
        "it should be unregistered: {err:?}"
    );
    assert!(store.objects().is_empty(), "nothing should be written");
}

#[tokio::test]
async fn create_with_a_name_of_another_format_names_both() {
    //* Given
    let store = FaultStore::scripted();
    let totals = registration("totals", TableFormat::Mast, first_group(9));
    register(&store, 1, totals.encode()).await;

    //* When
    let created = manager(&store, 1)
        .create::<Zail>(&totals.name, creation("totals", 1))
        .await;

    //* Then
    let err = created.expect_err("the name should be refused");
    assert!(
        matches!(err, CreateError::Claim(ClaimError::OtherFormat { .. })),
        "it should have another format: {err:?}"
    );
    let message = chain(err);
    let expected = "'totals' is registered with the format mast, not zail";
    assert!(message.contains(expected), "'{message}' lacks '{expected}'");
    assert_eq!(store.objects().len(), 1, "nothing should be written");
}

#[tokio::test]
async fn open_and_writer_with_a_name_of_another_format_name_both() {
    //* Given
    let store = FaultStore::scripted();
    let totals = registration("totals", TableFormat::Mast, first_group(9));
    register(&store, 1, totals.encode()).await;
    let tables = manager(&store, 1);

    //* When
    let (read, written) = futures::join!(
        tables.open::<Zail>(&totals.name),
        tables.writer::<Zail>(&totals.name, writing("totals", 1)),
    );

    //* Then
    let expected = "'totals' is registered with the format mast, not zail";
    let read = chain(read.expect_err("the reader should be refused"));
    assert!(read.contains(expected), "'{read}' lacks '{expected}'");
    let written = chain(written.expect_err("the writer should be refused"));
    assert!(written.contains(expected), "'{written}' lacks '{expected}'");
}

#[tokio::test]
async fn create_and_writer_with_a_declaration_of_another_name_write_nothing() {
    //* Given
    let store = FaultStore::scripted();
    let tables = manager(&store, 1);
    let logs = name("logs");

    //* When
    let (created, written) = futures::join!(
        tables.create::<Zail>(&logs, creation("blocks", 1)),
        tables.writer::<Zail>(&logs, writing("blocks", 1)),
    );

    //* Then
    let expected = "The name of the table is 'logs', and its declaration says 'blocks'";
    let created = chain(created.expect_err("the creation should be refused"));
    assert!(created.contains(expected), "'{created}' lacks '{expected}'");
    let written = chain(written.expect_err("the writer should be refused"));
    assert!(written.contains(expected), "'{written}' lacks '{expected}'");
    assert!(store.objects().is_empty(), "nothing should be written");
}

#[tokio::test]
async fn list_with_tables_leaves_out_the_registry() {
    //* Given
    let store = FaultStore::scripted();
    let tables = manager(&store, 1);
    assert_eq!(tables.list().await.expect("it should list"), []);
    let created = tables
        .create::<Zail>(&name("logs"), creation("logs", 1))
        .await;
    created.expect("the table should be created");
    let totals = registration("totals", TableFormat::Mast, first_group(9));
    register(&store, 2, totals.encode()).await;

    //* When
    let listed = manager(&store, 2).list().await;

    //* Then
    let logs = registration("logs", TableFormat::Zail, first_group(1));
    assert_eq!(listed.expect("it should list"), [logs, totals]);
}

#[tokio::test]
async fn create_with_a_store_without_conditional_writes_is_refused() {
    //* Given
    let store = FaultStore::scripted();
    let tables = TableManager::new(Arc::new(Unconditional(store.clone())), ids(1));

    //* When
    let created = tables
        .create::<Zail>(&name("logs"), creation("logs", 1))
        .await;

    //* Then
    let message = chain(created.expect_err("the store should be refused"));
    let expected = "The table manager needs conditional writes";
    assert!(message.contains(expected), "'{message}' lacks '{expected}'");
    assert!(store.objects().is_empty(), "nothing should be written");
}

/// A manager whose calls overlap with those of another. On a store that answers at once, the first
/// would end before the second begins.
fn slow_manager(store: &FaultStore, owner: u8) -> TableManager {
    TableManager::new(Arc::new(Slow(store.clone())), ids(owner))
}

/// How many puts met an object of another.
fn refused(store: &FaultStore) -> usize {
    let effects = store.effects().into_iter();
    effects
        .filter(|(_, effect)| *effect == Effect::Refused)
        .count()
}

/// Delegates everything but the put to the store inside.
macro_rules! delegate_all_but_put {
    ($store:ident) => {
        impl std::fmt::Display for $store {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(stringify!($store))
            }
        }

        #[async_trait::async_trait]
        impl ObjectStore for $store {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                options: PutOptions,
            ) -> object_store::Result<PutResult> {
                self.put(location, payload, options).await
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                options: PutMultipartOptions,
            ) -> object_store::Result<Box<dyn MultipartUpload>> {
                self.0.put_multipart_opts(location, options).await
            }

            async fn get_opts(
                &self,
                location: &Path,
                options: GetOptions,
            ) -> object_store::Result<GetResult> {
                self.0.get_opts(location, options).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, object_store::Result<Path>>,
            ) -> BoxStream<'static, object_store::Result<Path>> {
                self.0.delete_stream(locations)
            }

            fn list(
                &self,
                prefix: Option<&Path>,
            ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
                self.0.list(prefix)
            }

            async fn list_with_delimiter(
                &self,
                prefix: Option<&Path>,
            ) -> object_store::Result<ListResult> {
                self.0.list_with_delimiter(prefix).await
            }

            async fn copy_opts(
                &self,
                from: &Path,
                to: &Path,
                options: CopyOptions,
            ) -> object_store::Result<()> {
                self.0.copy_opts(from, to, options).await
            }
        }
    };
}

/// A store that has no conditional writes and says so.
#[derive(Debug)]
struct Unconditional(FaultStore);

impl Unconditional {
    async fn put(&self, _: &Path, _: PutPayload, _: PutOptions) -> object_store::Result<PutResult> {
        Err(object_store::Error::NotImplemented {
            operation: "a conditional put".to_owned(),
            implementer: self.to_string(),
        })
    }
}

/// A store whose puts let every other caller go first.
#[derive(Debug)]
struct Slow(FaultStore);

impl Slow {
    async fn put(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        tokio::task::yield_now().await;
        self.0.put_opts(location, payload, options).await
    }
}

delegate_all_but_put!(Unconditional);
delegate_all_but_put!(Slow);
