//! Creating and opening: who gets a table, and which logs and stores are refused.

use std::{
    collections::HashMap,
    sync::Arc,
};

use arrow_schema::{
    DataType,
    Field,
    FieldRef,
    Schema,
};
use futures::stream::BoxStream;
use object_store::{
    CopyOptions,
    GetOptions,
    GetResult,
    ListResult,
    MultipartUpload,
    ObjectMeta,
    ObjectStore,
    PutMode,
    PutMultipartOptions,
    PutOptions,
    PutPayload,
    PutResult,
    memory::InMemory,
    path::Path,
};
use zoubun_file_store::FileId;
use zoubun_schema::weight;

use super::shared::{
    appender,
    at,
    chain,
    create_as,
    declaration,
    entries,
    seq,
    setup,
    source,
    step,
    storage,
    table,
};
use crate::{
    CreateError,
    OpenError,
    Opened,
    ReadError,
    Table,
    TableDeclaration,
    create,
    entry::{
        Boundary,
        Commit,
        Entry,
        FileRecord,
        Source,
        Undone,
        WriterId,
    },
    open,
};

fn memory() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

async fn create_with(
    backend: &Arc<dyn ObjectStore>,
    table: TableDeclaration,
    source: Source,
    start: Boundary,
) -> Result<Opened, CreateError> {
    create(storage(backend), setup(9), table, source, start).await
}

#[tokio::test]
async fn create_with_two_equal_declarations_gives_both_the_table() {
    //* Given
    let backend = memory();

    //* When
    let (first, second) = futures::join!(create_as(&backend, 1), create_as(&backend, 2));

    //* Then
    let first = first.resume_at(seq(1)).await;
    let mut first = first.expect("the first should resume");
    first.append(step(0, &[])).await.expect("it should commit");
    second.resume_at(seq(1)).await.expect("the second as well");
    let mut later = appender(&backend, 3).await;
    later.append(step(1, &[])).await.expect("it should commit");
    assert_eq!(table(&backend).await.head(), seq(3));
}

#[tokio::test]
async fn create_with_an_invalid_schema_is_refused() {
    //* Given
    let backend = memory();
    let block: FieldRef = Arc::new(Field::new("block", DataType::UInt64, false));
    let label: FieldRef = Arc::new(Field::new("label", DataType::Utf8, false));
    let weight = &*weight::FIELD;
    let declared = |fields: &[&FieldRef], stats: &[&str]| TableDeclaration {
        name: "invalid".to_owned(),
        schema: Arc::new(Schema::new(
            fields.iter().copied().cloned().collect::<Vec<_>>(),
        )),
        stats_columns: stats.iter().map(|name| (*name).to_owned()).collect(),
    };
    let cases = [
        (declared(&[&block], &[]), "no '_weight' column"),
        (declared(&[weight, &block], &[]), "at index 0 of 2 columns"),
        (declared(&[weight, weight], &[]), "at index 0 of 2 columns"),
        (
            declared(&[&label, weight], &["label"]),
            "'label' has type Utf8",
        ),
        (
            declared(&[&label, weight], &["other"]),
            "'other' is not in the schema",
        ),
    ];

    for (declared, expected) in cases {
        //* When
        let result = create_with(&backend, declared, source(), at(0)).await;

        //* Then
        let message = chain(result.expect_err("the declaration should be refused"));
        assert!(message.contains(expected), "'{message}' lacks '{expected}'");
    }
    assert!(entries(&backend).await.is_empty(), "nothing is written");
}

#[tokio::test]
async fn open_with_another_declaration_names_both() {
    //* Given
    let backend = memory();
    create_as(&backend, 1).await;
    let mut schema = declaration();
    let metadata = [("chain".to_owned(), "sepolia".to_owned())];
    schema.schema = Arc::new(
        schema
            .schema
            .as_ref()
            .clone()
            .with_metadata(HashMap::from(metadata)),
    );
    let mut stats = declaration();
    stats.stats_columns = vec!["amount".to_owned()];
    let mut stream = source();
    stream.fingerprint = "genesis 0x25a5".to_owned();
    let cases = [
        (schema, source(), at(0), ["sepolia", "mainnet"]),
        (stats, source(), at(0), ["amount", "block"]),
        (declaration(), stream, at(0), ["0x25a5", "0xd4e5"]),
    ];

    for (table, source, start, expected) in cases {
        //* When
        let opened = open(storage(&backend), setup(2), &table, &source).await;

        //* Then
        let opened = chain(opened.expect_err("another table should not open"));
        let created = create_with(&backend, table, source, start).await;
        let created = chain(created.expect_err("nor be created over it"));
        for message in [opened, created] {
            for value in expected {
                assert!(message.contains(value), "'{message}' lacks '{value}'");
            }
        }
    }
    let start = create_with(&backend, declaration(), source(), at(5)).await;
    let message = chain(start.expect_err("another start is another table"));
    assert!(
        message.contains("start is 5") && message.contains("one 0"),
        "{message}"
    );
}

#[tokio::test]
async fn open_without_a_table_reports_that_there_is_none() {
    //* Given
    let backend = memory();

    //* When
    let result = Table::open(storage(&backend)).await;

    //* Then
    assert!(matches!(result, Err(OpenError::NoTable)), "{result:?}");
}

#[tokio::test]
async fn open_with_a_commit_that_breaks_a_rule_is_refused() {
    //* Given
    let file = |stats: Option<&str>| FileRecord {
        file: FileId::new(1, [1; 10]),
        rows: 1,
        bytes: 1,
        stats: stats.map(|name| [(name.to_owned(), Default::default())].into()),
    };
    // Entry 2 follows the creation, and names a file.
    let second = Commit {
        writer: WriterId::new([1; 16]),
        start: at(0),
        end: at(1),
        cut: None,
        settled: seq(2),
        undoes: None,
        files: vec![file(Some("block"))],
    };
    let valid = Commit {
        start: at(1),
        end: at(2),
        files: Vec::new(),
        ..second.clone()
    };
    let undo = |from, to, end| Commit {
        undoes: Some(Undone {
            from: seq(from),
            to: seq(to),
        }),
        end,
        settled: seq(1),
        ..valid.clone()
    };
    let unsettled = Commit {
        settled: seq(1),
        ..second.clone()
    };
    let with_files = |files| Commit {
        files,
        ..valid.clone()
    };
    let other_token = Boundary {
        token: None,
        ..at(1)
    };
    let lowered = Commit {
        settled: seq(1),
        ..valid.clone()
    };
    let above = Commit {
        settled: seq(4),
        ..valid.clone()
    };
    let cases = [
        (
            &second,
            Commit {
                start: at(3),
                ..valid.clone()
            },
            "starts at 3",
        ),
        (
            &second,
            Commit {
                start: other_token,
                ..valid.clone()
            },
            "starts at 1 without",
        ),
        (&second, lowered, "has 1 settled"),
        (&second, above, "has 4 settled"),
        (&second, with_files(vec![file(None)]), "was named before"),
        (
            &second,
            with_files(vec![FileRecord {
                file: FileId::new(2, [1; 10]),
                ..file(Some("amount"))
            }]),
            "column 'amount'",
        ),
        (
            &second,
            Commit {
                settled: seq(2),
                ..undo(2, 2, at(0))
            },
            "undoes 2 to 2",
        ),
        (&unsettled, undo(2, 2, at(7)), "undoes 2 to 2"),
        (&unsettled, undo(2, 3, at(0)), "undoes 2 to 3"),
    ];

    for (second, third, expected) in cases {
        let backend = memory();
        create_as(&backend, 1).await;
        let catalog = storage(&backend).catalog;
        for (number, commit) in [(2, second.clone()), (3, third)] {
            let content = Entry::Append(commit).encode();
            let published = catalog.publish(seq(number), content).await;
            published.expect("the entry should be published");
        }

        //* When
        let result = Table::open(storage(&backend)).await;

        //* Then
        let message = chain(result.expect_err("the log should be refused"));
        assert!(message.contains(expected), "'{message}' lacks '{expected}'");
    }
}

#[tokio::test]
async fn open_with_a_missing_entry_is_refused() {
    //* Given
    let backend = memory();
    let mut appender = appender(&backend, 1).await;
    for position in 0..3 {
        let committed = appender.append(step(position, &[])).await;
        committed.expect("the batch should be committed");
    }
    let retired = storage(&backend).catalog.retire(seq(3)).await;
    retired.expect("the entry should be removed");

    //* When
    let result = Table::open(storage(&backend)).await;

    //* Then
    assert!(
        matches!(&result, Err(OpenError::Read { seq: at, .. }) if *at == seq(3)),
        "{result:?}"
    );
}

#[tokio::test]
async fn refresh_reads_only_later_entries_and_refuses_unknown_ones() {
    //* Given
    let backend = memory();
    let mut appender = appender(&backend, 1).await;
    let mut table = table(&backend).await;
    let committed = appender.append(step(0, &[(1, "alice", 1, 1)])).await;
    committed.expect("the batch should be committed");
    table.refresh().await.expect("the commit should be added");
    let catalog = storage(&backend).catalog;
    let unknown = br#"{ "format_version": 2 }"#.as_slice().into();
    let published = catalog.publish(seq(3), unknown).await;
    published.expect("the entry should be published");
    // A refresh that read it again would fail.
    let retired = catalog.retire(seq(1)).await;
    retired.expect("the entry should be removed");

    //* When
    let result = table.refresh().await;

    //* Then
    let message = chain(result.expect_err("version 2 should be refused"));
    assert!(
        message.contains("Entry 3") && message.contains("version 2"),
        "{message}"
    );
    assert_eq!(table.head(), seq(2), "what was known stays readable");
    let files = table.files(seq(1), seq(2)).expect("commit 2 should exist");
    assert_eq!(files.len(), 1);
    let above = table.files(seq(1), seq(3));
    assert!(matches!(above, Err(ReadError::Unknown { .. })), "{above:?}");
    let reversed = table.files(seq(2), seq(1));
    assert!(
        matches!(reversed, Err(ReadError::Reversed { .. })),
        "{reversed:?}"
    );
}

#[tokio::test]
async fn open_on_a_store_without_conditional_writes_is_refused() {
    //* Given
    let objects = Arc::new(InMemory::new());
    create_as(&(Arc::clone(&objects) as _), 1).await;
    let backend: Arc<dyn ObjectStore> = Arc::new(Unconditional(objects));

    //* When
    let opened = open(storage(&backend), setup(2), &declaration(), &source()).await;

    //* Then
    let opened = chain(opened.expect_err("a writer should be refused"));
    let created = create_with(&backend, declaration(), source(), at(0)).await;
    let created = chain(created.expect_err("a creator as well"));
    for message in [opened, created] {
        assert!(
            message.contains("ZAIL needs conditional writes"),
            "{message}"
        );
    }
    Table::open(storage(&backend))
        .await
        .expect("a reader does not write");
}

/// A store that refuses a conditional put, as S3-compatible ones without the feature do.
#[derive(Debug)]
struct Unconditional(Arc<InMemory>);

impl std::fmt::Display for Unconditional {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Unconditional")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Unconditional {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if options.mode == PutMode::Create {
            return Err(object_store::Error::NotImplemented {
                operation: "a conditional put".into(),
                implementer: self.to_string(),
            });
        }
        self.0.put_opts(location, payload, options).await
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

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.0.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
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
