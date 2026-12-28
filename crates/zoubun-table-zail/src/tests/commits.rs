//! What appending and resuming store, on a store that does not fail.

use std::sync::Arc;

use arrow_array::{
    Array as _,
    Int64Array,
    RecordBatch,
    builder::{
        ArrayBuilder,
        FixedSizeBinaryBuilder,
        ListBuilder,
        StructBuilder,
    },
};
use arrow_schema::{
    DataType,
    Field,
    Schema,
};
use object_store::{
    ObjectStore,
    memory::InMemory,
};
use zoubun_schema::weighted::append_weight;

use super::shared::{
    appender,
    at,
    batch,
    create_as,
    entries,
    joined,
    keyed,
    named_files,
    open_as,
    raw,
    reference,
    seq,
    setup,
    source,
    step,
    storage,
    stored_files,
    table,
};
use crate::{
    AppendError,
    Batch,
    CommitError,
    ResumeError,
    Settled,
    TableDeclaration,
    WriterSetup,
    create,
    entry::{
        Entry,
        Undone,
    },
    file::FileOptions,
    invariants::sums_agree,
    open,
    protocol::Refusal,
};

fn memory() -> Arc<dyn ObjectStore> {
    Arc::new(InMemory::new())
}

mod appends {
    use super::*;

    #[tokio::test]
    async fn read_with_the_worked_example_returns_the_rows_as_appended() {
        //* Given
        let backend = memory();
        let commits: [&[_]; 3] = [
            &[(103, "alice", 5, 1)],
            &[(104, "bob", 2, 1), (104, "bob", 2, 1)],
            &[
                (104, "bob", 2, -1),
                (104, "bob", 2, -1),
                (104, "carol", 9, 1),
            ],
        ];
        let mut appender = appender(&backend, 1).await;
        for (position, rows) in (0..).zip(commits) {
            let committed = appender.append(step(position, rows)).await;
            committed.expect("the batch should be committed");
        }
        // Shares nothing with the writer but the backend.
        let table = table(&backend).await;

        //* When
        let versions = [
            raw(&table, 1, 2).await,
            raw(&table, 1, 3).await,
            raw(&table, 1, 4).await,
        ];

        //* Then
        assert_eq!(versions[0], keyed(commits[0]));
        assert_eq!(versions[1], keyed(&commits[..2].concat()));
        assert_eq!(versions[2], keyed(&commits.concat()));
        let at_3 = reference(&keyed(&[(103, "alice", 5, 1), (104, "bob", 2, 2)]));
        let at_4 = reference(&keyed(&[(103, "alice", 5, 1), (104, "carol", 9, 1)]));
        assert!(
            sums_agree(versions[1].clone(), &at_3),
            "bob should be there twice"
        );
        assert!(sums_agree(versions[2].clone(), &at_4), "bob should be gone");
    }

    #[tokio::test]
    async fn append_without_rows_moves_the_end_and_adds_no_object() {
        //* Given
        let backend = memory();
        let mut appender = appender(&backend, 1).await;

        //* When
        let committed = appender.append(step(0, &[])).await;

        //* Then
        assert_eq!(
            committed.expect("the batch should be committed").seq,
            seq(2)
        );
        assert_eq!(appender.end(), &at(1), "the end should move");
        assert!(stored_files(&backend).await.is_empty(), "no file is needed");
    }

    #[tokio::test]
    async fn append_with_more_rows_than_fit_splits_them_into_files_in_order() {
        //* Given
        let backend = memory();
        let mut appender = appender(&backend, 1).await;
        // A file is full after each part that is written, and a part has at most 1024 rows.
        let rows: Vec<_> = (0..2500).map(|n| (n, "alice", 1, 1)).collect();

        //* When
        let committed = appender.append(step(0, &rows)).await;

        //* Then
        committed.expect("the batch should be committed");
        let table = table(&backend).await;
        let files = table.files(seq(1), seq(2)).expect("commit 2 should exist");
        let sizes: Vec<_> = files.iter().map(|file| file.record.rows).collect();
        assert_eq!(
            sizes,
            [1024, 1024, 452],
            "one commit should have three files"
        );
        assert_eq!(
            raw(&table, 1, 2).await,
            keyed(&rows),
            "no row is lost or moved"
        );
    }

    #[tokio::test]
    async fn append_with_a_wrong_start_or_settled_is_refused_and_writes_nothing() {
        //* Given
        let backend = memory();
        let mut appender = appender(&backend, 1).await;
        let settle = |settled| Batch {
            settled,
            ..step(1, &[])
        };
        let settled = Batch {
            settled: Settled::ThisCommit,
            ..step(0, &[])
        };
        appender.append(settled).await.expect("it should commit");
        let mut other_token = step(1, &[]);
        other_token.start.token = None;

        //* When
        let refused = [
            appender.append(step(0, &[(1, "bob", 1, 1)])).await,
            appender.append(other_token).await,
            appender.append(settle(Settled::Through(seq(1)))).await,
            appender.append(settle(Settled::Through(seq(3)))).await,
        ];

        //* Then
        let [position, token, lowered, above] = refused.map(|result| match result {
            Err(AppendError::Refused(refusal)) => refusal,
            other => panic!("the batch should be refused, not {other:?}"),
        });
        assert!(matches!(position, Refusal::Start { .. }), "{position}");
        assert!(matches!(token, Refusal::Start { .. }), "{token}");
        assert!(matches!(lowered, Refusal::Settled { .. }), "{lowered}");
        assert!(matches!(above, Refusal::Settled { .. }), "{above}");
        assert_eq!(entries(&backend).await.len(), 2, "no entry should be added");
        assert!(stored_files(&backend).await.is_empty(), "no file either");
        let next = appender.append(settle(Settled::Through(seq(2)))).await;
        next.expect("the appender should still be usable");
    }

    #[tokio::test]
    async fn append_with_rows_that_cannot_be_stored_is_refused() {
        //* Given
        let backend = memory();
        let mut appender = appender(&backend, 1).await;
        let mut other_schema = step(0, &[(1, "bob", 1, 1)]);
        let columns = other_schema.rows[0].project(&[0, 3]);
        other_schema.rows = vec![columns.expect("the columns should exist")];

        //* When
        let refused = [
            appender.append(other_schema).await,
            appender
                .append(step(0, &[(1, "bob", 1, 1), (1, "bob", 1, 0)]))
                .await,
            appender.append(step(0, &[(1, "bob", 1, i64::MIN)])).await,
        ];

        //* Then
        for result in refused {
            assert!(matches!(result, Err(AppendError::Rows(_))), "{result:?}");
        }
        assert!(
            stored_files(&backend).await.is_empty(),
            "nothing is uploaded"
        );
    }

    #[tokio::test]
    async fn append_with_two_appenders_at_one_head_counts_once() {
        //* Given
        let backend = memory();
        let mut first = appender(&backend, 1).await;
        let mut second = appender(&backend, 2).await;
        let rows = [(1, "alice", 1, 1)];

        //* When
        let results = [
            first.append(step(0, &rows)).await,
            second.append(step(0, &rows)).await,
        ];

        //* Then
        let [won, lost] = results;
        assert_eq!(won.expect("the first should win").seq, seq(2));
        assert!(
            matches!(
                lost,
                Err(AppendError::Commit(CommitError::Conflict { seq: at })) if at == seq(2)
            ),
            "{lost:?}"
        );
        let ended = second.append(step(0, &rows)).await;
        assert!(
            matches!(ended, Err(AppendError::Commit(CommitError::Ended))),
            "{ended:?}"
        );

        let mut reopened = appender(&backend, 3).await;
        assert_eq!(reopened.end(), &at(1), "it should go on from the new end");
        let next = reopened.append(step(1, &rows)).await;
        assert_eq!(next.expect("the batch should be committed").seq, seq(3));
        assert_eq!(stored_files(&backend).await.len(), 3, "the lost file stays");
        assert_eq!(
            named_files(&backend).await.len(),
            2,
            "but no commit names it"
        );
    }
}

mod resumes {
    use super::*;

    /// Commits 2 to 44, of which those up to 38 are settled. Rows repeat, and some are retracted.
    async fn at_44(backend: &Arc<dyn ObjectStore>) {
        let mut appender = appender(backend, 1).await;
        for number in 2..=44 {
            let rows = [
                (number, "alice", 1, 1),
                (7, "bob", 2, 3),
                (number - 1, "alice", 1, -1),
            ];
            let settled = if number <= 38 {
                Settled::ThisCommit
            } else {
                Settled::Keep
            };
            let batch = Batch {
                settled,
                rows: vec![batch(&rows[..2]), batch(&rows[2..])],
                ..step(number - 2, &rows)
            };
            appender.append(batch).await.expect("it should commit");
        }
    }

    #[tokio::test]
    async fn resume_at_the_settled_commit_negates_exactly_what_follows() {
        //* Given
        let backend = memory();
        at_44(&backend).await;
        let opened = open_as(&backend, 2).await;
        let candidates: Vec<_> = opened.candidates().iter().map(|entry| entry.0).collect();

        //* When
        let resumed = opened.resume_at(seq(38)).await;

        //* Then
        let mut resumed = resumed.expect("commit 38 should be a resume point");
        assert_eq!(candidates, (38..=44).map(seq).collect::<Vec<_>>());
        assert_eq!(resumed.end(), &at(37), "it should go on from the end of 38");

        let entries = entries(&backend).await;
        let Some(Entry::Append(undo)) = entries.get(&seq(45)) else {
            panic!("entry 45 should be a commit");
        };
        let undone = Undone {
            from: seq(39),
            to: seq(44),
        };
        assert_eq!(undo.undoes, Some(undone));
        assert_eq!((&undo.start, &undo.end), (&at(43), &at(37)));
        assert_eq!((undo.cut, undo.settled), (None, seq(38)));

        let table = table(&backend).await;
        let mut expected = Vec::new();
        for number in (39..=44).rev() {
            let rows = raw(&table, number - 1, number).await;
            expected.extend(rows.into_iter().map(|(key, weight)| (key, -weight)));
        }
        assert_eq!(raw(&table, 44, 45).await, expected, "only the sign changes");
        let at_38 = reference(&raw(&table, 1, 38).await);
        assert!(!at_38.is_empty(), "the sum should not be trivial");
        assert!(sums_agree(raw(&table, 1, 45).await, &at_38), "45 is 38");

        let next = resumed.append(step(37, &[(39, "dave", 1, 1)])).await;
        assert_eq!(next.expect("the producer should go on").seq, seq(46));
    }

    /// Rows with an access list each: row `n` has `n % 3` entries, and these have 0 to 2 keys.
    fn access_lists(rows: usize) -> RecordBatch {
        let key = Field::new("item", DataType::FixedSizeBinary(32), false);
        let keys = Field::new(
            "storage_keys",
            DataType::new_list(key.data_type().clone(), false),
            false,
        );
        let address = Field::new("address", DataType::FixedSizeBinary(20), false);
        let entry = vec![address, keys];
        let builders: Vec<Box<dyn ArrayBuilder>> = vec![
            Box::new(FixedSizeBinaryBuilder::new(20)),
            Box::new(ListBuilder::new(FixedSizeBinaryBuilder::new(32)).with_field(key)),
        ];
        let item = Field::new("item", DataType::Struct(entry.clone().into()), false);
        let mut lists = ListBuilder::new(StructBuilder::new(entry, builders)).with_field(item);
        // Counts up, so that no two addresses or keys are equal.
        let mut next = 0_u64;
        let mut append = |values: &mut FixedSizeBinaryBuilder, size: usize| {
            next += 1;
            let mut value = vec![0; size];
            value[..8].copy_from_slice(&next.to_be_bytes());
            values.append_value(value).expect("the size should match");
        };
        for row in 0..rows {
            for entry in 0..row % 3 {
                let fields = lists.values();
                append(fields.field_builder(0).expect("the addresses"), 20);
                let keys: &mut ListBuilder<FixedSizeBinaryBuilder> =
                    fields.field_builder(1).expect("the lists of keys");
                for _ in 0..(row + entry) % 3 {
                    append(keys.values(), 32);
                }
                keys.append(true);
                fields.append(true);
            }
            lists.append(true);
        }
        let lists = lists.finish();
        let schema = Schema::new(vec![Field::new(
            "access_list",
            lists.data_type().clone(),
            false,
        )]);
        let payload = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(lists)]);
        append_weight(&payload.expect("the column should fit")).expect("no weight is there yet")
    }

    #[tokio::test]
    async fn resume_with_a_long_file_of_nested_values_negates_every_row() {
        //* Given
        let backend = memory();
        let rows = access_lists(2500);
        let declared = TableDeclaration {
            name: "transactions".to_owned(),
            schema: rows.schema(),
            stats_columns: Vec::new(),
        };
        // Unlike in the other tests, a file is not full after its first part.
        let whole = |writer| WriterSetup {
            options: FileOptions::default(),
            ..setup(writer)
        };
        let created = create(
            storage(&backend),
            whole(1),
            declared.clone(),
            source(),
            at(0),
        )
        .await;
        let created = created.expect("the table should be created");
        let mut appender = created.resume_at(seq(1)).await.expect("1 is the head");
        let batch = Batch {
            rows: vec![rows.clone()],
            ..step(0, &[])
        };
        appender.append(batch).await.expect("it should commit");
        let opened = open(storage(&backend), whole(2), &declared, &source()).await;

        //* When
        let resumed = opened
            .expect("the table should open")
            .resume_at(seq(1))
            .await;

        //* Then
        resumed.expect("the undo should be committed");
        let table = table(&backend).await;
        let files = table.files(seq(1), seq(3)).expect("commit 3 should exist");
        let sizes: Vec<_> = files.iter().map(|file| file.record.rows).collect();
        assert_eq!(sizes, [2500, 2500], "one file, and one that negates it");
        let undone = table.read(&files[1]).await;
        let undone = undone.expect("the undo should be readable");
        let mut expected = rows.columns().to_vec();
        expected[1] = Arc::new(Int64Array::from(vec![-1; 2500]));
        let expected = RecordBatch::try_new(rows.schema(), expected);
        let expected = expected.expect("the columns should fit");
        assert_eq!(
            joined(&undone),
            joined(&[expected]),
            "only the sign changes"
        );
    }

    #[tokio::test]
    async fn resume_at_a_commit_before_an_undo_restores_its_sum() {
        //* Given
        let backend = memory();
        at_44(&backend).await;
        let first = open_as(&backend, 2).await.resume_at(seq(40)).await;
        first.expect("commit 40 should be a resume point");
        let opened = open_as(&backend, 3).await;

        //* When
        let resumed = opened.resume_at(seq(42)).await;

        //* Then
        assert_eq!(resumed.expect("it should resume").end(), &at(41));
        let table = table(&backend).await;
        assert_eq!(table.head(), seq(46), "the undo was undone by a commit");
        let at_42 = reference(&raw(&table, 1, 42).await);
        assert!(sums_agree(raw(&table, 1, 46).await, &at_42), "46 is 42");
    }

    #[tokio::test]
    async fn resume_at_the_head_writes_nothing() {
        //* Given
        let backend = memory();
        at_44(&backend).await;
        let (before, files) = (entries(&backend).await, stored_files(&backend).await);
        let opened = open_as(&backend, 2).await;

        //* When
        let resumed = opened.resume_at(seq(44)).await;

        //* Then
        assert_eq!(resumed.expect("it should resume").end(), &at(43));
        assert_eq!(entries(&backend).await, before);
        assert_eq!(stored_files(&backend).await, files);
    }

    #[tokio::test]
    async fn resume_at_a_settled_or_missing_entry_is_refused() {
        //* Given
        let backend = memory();
        at_44(&backend).await;

        //* When
        let results = [
            open_as(&backend, 2).await.resume_at(seq(37)).await,
            open_as(&backend, 3).await.resume_at(seq(45)).await,
        ];

        //* Then
        for result in results {
            assert!(matches!(result, Err(ResumeError::Range(_))), "{result:?}");
        }
        assert_eq!(table(&backend).await.head(), seq(44), "nothing is written");
    }

    #[tokio::test]
    async fn resume_at_the_creation_empties_the_table() {
        //* Given
        let backend = memory();
        let mut appender = appender(&backend, 1).await;
        for position in 0..2 {
            let rows = [(position, "alice", 1, 1)];
            let committed = appender.append(step(position, &rows)).await;
            committed.expect("the batch should be committed");
        }

        //* When
        let resumed = create_as(&backend, 2).await.resume_at(seq(1)).await;

        //* Then
        assert_eq!(resumed.expect("it should resume").end(), &at(0));
        let table = table(&backend).await;
        assert!(reference(&raw(&table, 1, 4).await).is_empty());
    }
}
