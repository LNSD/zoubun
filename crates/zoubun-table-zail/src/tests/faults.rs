//! Requests that fail, or succeed and report that they failed.

use std::{
    pin::pin,
    sync::Arc,
};

use object_store::ObjectStore;
use zoubun_file_store::meta::Seq;
use zoubun_file_store_testing::faults::{
    Fate,
    FaultStore,
};

use super::shared::{
    appender,
    at,
    declaration,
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
    CommitError,
    CreateError,
    Opened,
    ResumeError,
    create,
    entry::{
        Tip,
        WriterId,
    },
    protocol::{
        Action,
        Committer,
        Event,
        Failure,
        Request,
        Settled,
    },
};

const ROWS: [(u64, &str, i64, i64); 2] = [(1, "alice", 1, 1), (1, "bob", 2, 1)];

fn faulty() -> (FaultStore, Arc<dyn ObjectStore>) {
    let store = FaultStore::scripted();
    (store.clone(), Arc::new(store))
}

async fn create_with(backend: &Arc<dyn ObjectStore>) -> Result<Opened, CreateError> {
    create(storage(backend), setup(1), declaration(), source(), at(0)).await
}

/// Sets the fates of the next requests. An append uploads its file, publishes, and lists.
fn script(store: &FaultStore, fates: impl IntoIterator<Item = Fate>) {
    fates.into_iter().for_each(|fate| store.script(fate));
}

#[tokio::test]
async fn create_with_failed_requests_repeats_them_until_the_entry_exists() {
    for fates in [
        vec![Fate::LostReply],
        vec![Fate::Late, Fate::Answer, Fate::LostReply, Fate::FailBefore],
        [Fate::FailBefore, Fate::Answer].repeat(5),
    ] {
        //* Given
        let (store, backend) = faulty();
        script(&store, fates);

        //* When
        let opened = create_with(&backend).await;

        //* Then
        assert_eq!(opened.expect("the table should exist").head(), seq(1));
    }
}

#[tokio::test]
async fn create_with_requests_that_keep_failing_ends_unresolved() {
    for fates in [
        // Published six times, and absent each time.
        [Fate::FailBefore, Fate::Answer].repeat(6),
        // Published once, and never read.
        vec![Fate::FailBefore; 7],
    ] {
        //* Given
        let (store, backend) = faulty();
        let requests = fates.len();
        script(&store, fates);

        //* When
        let result = create_with(&backend).await;

        //* Then
        assert!(
            matches!(result, Err(CreateError::Unresolved(Some(_)))),
            "{result:?}"
        );
        assert_eq!(store.requests().len(), requests, "it should stop there");
    }
}

#[tokio::test]
async fn append_with_a_lost_reply_to_the_publish_takes_the_commit_for_its_own() {
    //* Given
    let (store, backend) = faulty();
    let mut appender = appender(&backend, 1).await;
    script(&store, [Fate::Answer, Fate::LostReply]);

    //* When
    let committed = appender.append(step(0, &ROWS)).await;

    //* Then
    assert_eq!(committed.expect("it should count").seq, seq(2));
    let next = appender.append(step(1, &ROWS)).await;
    assert_eq!(next.expect("the appender should go on").seq, seq(3));
    // Opening checks that no file is named twice.
    let table = table(&backend).await;
    assert_eq!(raw(&table, 1, 3).await, keyed(&[ROWS, ROWS].concat()));
}

#[tokio::test]
async fn append_with_a_publish_that_arrives_late_commits_once() {
    //* Given
    let (store, backend) = faulty();
    let mut appender = appender(&backend, 1).await;
    // The entry is absent when it is read back, and is published again.
    script(&store, [Fate::Answer, Fate::Late]);

    //* When
    let committed = appender.append(step(0, &ROWS)).await;

    //* Then
    assert_eq!(committed.expect("it should count").seq, seq(2));
    for write in store.in_flight() {
        store.land(write.request);
    }
    let table = table(&backend).await;
    assert_eq!(table.head(), seq(2), "the late publish changes nothing");
    assert_eq!(raw(&table, 1, 2).await, keyed(&ROWS));
}

#[tokio::test]
async fn append_with_a_lost_reply_to_the_upload_abandons_that_file() {
    //* Given
    let (store, backend) = faulty();
    let mut appender = appender(&backend, 1).await;
    script(&store, [Fate::LostReply]);

    //* When
    let committed = appender.append(step(0, &ROWS)).await;

    //* Then
    committed.expect("the rows should be stored under another ID");
    let named = named_files(&backend).await;
    let stored = stored_files(&backend).await;
    assert_eq!((named.len(), stored.len()), (1, 2), "one file is an orphan");
    let contents: Vec<_> = store
        .objects()
        .into_iter()
        .filter(|object| object.key.contains("/data/"))
        .map(|object| object.content)
        .collect();
    assert_eq!(contents[0], contents[1], "both have the same rows");
    assert_eq!(raw(&table(&backend).await, 1, 2).await, keyed(&ROWS));
}

#[tokio::test]
async fn append_with_uploads_that_keep_failing_gives_up_and_can_go_on() {
    //* Given
    let (store, backend) = faulty();
    let mut appender = appender(&backend, 1).await;
    script(&store, [Fate::FailBefore; 6]);

    //* When
    let result = appender.append(step(0, &ROWS)).await;

    //* Then
    assert!(
        matches!(result, Err(AppendError::Commit(CommitError::File(Some(_))))),
        "{result:?}"
    );
    let next = appender.append(step(0, &ROWS)).await;
    assert_eq!(next.expect("nothing was published").seq, seq(2));
}

#[tokio::test]
async fn append_with_publishes_that_keep_failing_ends_unresolved() {
    //* Given
    let (store, backend) = faulty();
    let mut appender = appender(&backend, 1).await;
    script(&store, [Fate::Answer]);
    for _ in 0..6 {
        script(&store, [Fate::FailBefore, Fate::Answer]);
    }

    //* When
    let result = appender.append(step(0, &ROWS)).await;

    //* Then
    let Err(AppendError::Commit(CommitError::Unresolved { seq: at, source })) = result else {
        panic!("the commit should be unresolved, not {result:?}");
    };
    assert_eq!(at, seq(2));
    assert!(source.is_some(), "the last failure should be reported");
    let next = appender.append(step(0, &ROWS)).await;
    assert!(
        matches!(next, Err(AppendError::Commit(CommitError::Ended))),
        "{next:?}"
    );
}

#[tokio::test]
async fn append_with_a_rival_that_builds_on_it_reports_that_it_may_count() {
    //* Given
    let (store, backend) = faulty();
    let mut first = appender(&backend, 1).await;
    let (row_10, row_20) = ([(10, "alice", 1, 1)], [(20, "bob", 1, 1)]);
    // The upload is answered, and the publish waits after entry 2 is stored.
    script(&store, [Fate::Answer]);
    store.script_pause();
    let mut append = pin!(first.append(step(0, &row_10)));
    assert!(
        futures::poll!(append.as_mut()).is_pending(),
        "entry 2 should be stored and not answered"
    );
    let mut rival = appender(&backend, 2).await;
    let built = rival.append(step(1, &row_20)).await;
    assert_eq!(built.expect("the rival should commit").seq, seq(3));

    //* When
    let result = append.await;

    //* Then
    let rows = raw(&table(&backend).await, 1, 3).await;
    assert_eq!(rows, keyed(&[row_10[0], row_20[0]]), "both commits count");
    let Err(AppendError::Commit(err @ CommitError::Conflict { seq: at_seq })) = result else {
        panic!("the overtaken writer should get a conflict, not {result:?}");
    };
    assert_eq!(at_seq, seq(2));
    assert!(err.to_string().contains("this commit may count"), "{err}");
    let reopened = appender(&backend, 3).await;
    assert_eq!(reopened.end(), &at(2), "the new end covers both commits");
}

#[tokio::test]
async fn resume_with_a_lost_reply_to_an_upload_negates_every_row_once() {
    //* Given
    let (store, backend) = faulty();
    let mut writer = appender(&backend, 1).await;
    for position in 0..3 {
        let committed = writer.append(step(position, &ROWS)).await;
        committed.expect("the batch should be committed");
    }
    let opened = open_as(&backend, 2).await;
    // Each file is read by two requests, for its end and for its columns, and then written.
    script(&store, [Fate::Answer, Fate::Answer, Fate::LostReply]);

    //* When
    let resumed = opened.resume_at(seq(2)).await;

    //* Then
    assert_eq!(resumed.expect("it should resume").end(), &at(1));
    let table = table(&backend).await;
    let sum = reference(&raw(&table, 1, 5).await);
    assert_eq!(sum, reference(&keyed(&ROWS)), "5 is 2");
    assert_eq!(
        stored_files(&backend).await.len(),
        6,
        "one file is an orphan"
    );
}

/// The undo is published, its reply is lost, and its writer crashes before it reads the entry back.
#[tokio::test]
async fn resume_after_a_crash_with_a_lost_reply_to_the_undo_finds_it_done() {
    //* Given
    let (store, backend) = faulty();
    let mut writer = appender(&backend, 1).await;
    let (replaced, canonical) = ([(10, "alice", 1, 1)], [(11, "bob", 2, 1)]);
    let committed = writer.append(step(0, &replaced)).await;
    committed.expect("the batch should be committed");
    let opened = open_as(&backend, 2).await;
    // The file is read by two requests and its negation written, and then the undo is published.
    script(&store, [Fate::Answer, Fate::Answer, Fate::Answer]);
    store.script(Fate::LostReply);
    store.script_pause();
    {
        let mut undo = pin!(opened.resume_at(seq(1)));
        assert!(
            futures::poll!(undo.as_mut()).is_pending(),
            "the writer should be reading the undo back when it crashes"
        );
    }
    let opened = open_as(&backend, 3).await;
    assert_eq!(opened.head(), seq(3), "the undo should be in the log");

    //* When
    let resumed = opened.resume_at(seq(3)).await;

    //* Then
    let mut resumed = resumed.expect("the undo should be a resume point");
    assert_eq!(resumed.end(), &at(0), "the producer goes on from there");
    let next = resumed.append(step(0, &canonical)).await;
    assert_eq!(next.expect("it should count").seq, seq(4));
    let rows = raw(&table(&backend).await, 1, 4).await;
    assert_eq!(reference(&rows), reference(&keyed(&canonical)));
}

#[tokio::test]
async fn resume_with_an_unreadable_file_fails_and_publishes_nothing() {
    //* Given
    let (store, backend) = faulty();
    let mut writer = appender(&backend, 1).await;
    let committed = writer.append(step(0, &ROWS)).await;
    committed.expect("the batch should be committed");
    let opened = open_as(&backend, 2).await;
    script(&store, [Fate::FailBefore; 3]);

    //* When
    let result = opened.resume_at(seq(1)).await;

    //* Then
    assert!(matches!(result, Err(ResumeError::Rows(_))), "{result:?}");
    assert_eq!(table(&backend).await.head(), seq(2));
}

mod protocol {
    use super::*;

    /// A writer that has published commit 2, without rows, and does not know yet what came of it.
    fn published() -> Committer {
        let tip = Tip {
            seq: seq(1),
            end: at(0),
            settled: seq(1),
        };
        let mut committer = Committer::new(WriterId::new([1; 16]), tip);
        let action = committer.step(request());
        assert!(matches!(action, Action::Publish { .. }), "{action:?}");
        committer
    }

    fn request() -> Event {
        Event::Append(Request {
            start: at(0),
            end: at(1),
            cut: None,
            settled: Settled::Keep,
            rows: 0,
        })
    }

    #[test]
    fn step_with_a_later_entry_reports_a_conflict() {
        //* Given
        let mut committer = published();
        let action = committer.step(Event::Published);
        assert_eq!(action, Action::ListAbove(seq(2)), "it should look above");

        //* When
        let action = committer.step(Event::Listed(vec![Seq::new(3)]));

        //* Then
        assert_eq!(action, Action::Fail(Failure::Conflict(seq(2))));
        assert_eq!(committer.tip().seq, seq(1), "the writer does not go on");
    }

    #[test]
    fn step_with_a_request_after_a_cancelled_publish_ends_the_writer() {
        //* Given
        let mut committer = published();

        //* When
        let action = committer.step(request());

        //* Then
        assert_eq!(action, Action::Fail(Failure::Ended));
    }
}
