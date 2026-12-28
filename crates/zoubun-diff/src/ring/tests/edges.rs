//! What a caller of the ring meets at its edges: refusals, cancelled calls and the end.

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{
    DataType,
    Field,
    Schema,
};
use futures::FutureExt as _;

use super::fixtures::{
    append,
    entry,
    full,
    options,
    read,
    read_all,
    replace,
    resumed,
    rows,
    schema,
};
use crate::ring::{
    AppendError,
    AppendRefused,
    BrokenLinks,
    Length,
    LengthError,
    Link,
    Released,
    ReplaceError,
    ReplaceRefused,
    RowsError,
    Settled,
    Start,
    open,
    open_finalized,
};

#[test]
fn try_from_with_one_slot_fails() {
    //* Given
    let slots = 1;

    //* When
    let result = Length::try_from(slots);

    //* Then
    assert_eq!(result, Err(LengthError { slots: 1 }));
}

#[test]
fn open_with_fresh_start_delivers_the_start_entry() {
    //* Given
    let (link, rows) = full("5", "4");
    let released = Released {
        link,
        kind: Settled::Assumed,
    };

    //* When
    let result = open(&options(2, 1), Start::Fresh { released, rows });

    //* Then
    let (mut writer, mut readers) = result.expect("the rows should fit");
    append(&mut writer, &[("6", "5")]);
    assert_eq!(read_all(&mut readers[0]), "+5 |5<5? +6 |6<5?");
}

#[test]
fn open_with_weight_column_in_source_fails() {
    //* Given
    let field = Field::new("_weight", DataType::Int64, false);
    let mut options = options(2, 1);
    options.schema = Arc::new(Schema::new(vec![field]));
    let released = Released {
        link: entry("0", "?"),
        kind: Settled::Reported,
    };

    //* When
    let result = open(&options, Start::Resumed(released));

    //* Then
    let error = result.expect_err("the ring should be what adds the weight");
    assert!(matches!(error, RowsError::Weighted { .. }), "{error:?}");
}

#[test]
fn append_with_other_schema_fails() {
    //* Given
    let (mut writer, _readers) = resumed(2, 1, "0");
    let field = Field::new("other", DataType::Utf8, false);
    let other = RecordBatch::new_empty(Arc::new(Schema::new(vec![field])));

    //* When
    let result = writer.append(entry("1", "0"), Some(other)).now_or_never();

    //* Then
    let result = result.expect("a refusal should not wait");
    assert!(
        matches!(result, Err(AppendError::Rows(RowsError::OtherSchema))),
        "{result:?}"
    );
}

#[test]
fn append_with_empty_batch_stores_no_rows() {
    //* Given
    let (mut writer, mut readers) = resumed(2, 1, "0");
    let empty = RecordBatch::new_empty(schema());

    //* When
    let result = writer.append(entry("1", "0"), Some(empty)).now_or_never();

    //* Then
    assert!(matches!(result, Some(Ok(()))), "{result:?}");
    assert_eq!(read_all(&mut readers[0]), "+1() |1<0");
}

#[test]
fn append_with_entry_of_other_branch_fails() {
    //* Given
    let (mut writer, mut readers) = resumed(4, 1, "0");
    append(&mut writer, &[("1", "0")]);
    let (link, rows) = full("B2", "B1");

    //* When
    let result = writer.append(link, rows).now_or_never();

    //* Then
    let result = result.expect("a refusal should not wait");
    assert!(
        matches!(result, Err(AppendError::Refused(AppendRefused::NotNext))),
        "{result:?}"
    );
    assert_eq!(read_all(&mut readers[0]), "+1 |1<0");
}

#[test]
fn append_with_dropped_future_stores_nothing() {
    //* Given
    let (mut writer, mut readers) = resumed(2, 1, "0");
    append(&mut writer, &[("1", "0"), ("2", "1")]);
    let (link, rows) = full("3", "2");
    let waiting = writer.append(link, rows).now_or_never();

    //* When
    append_after_reading(&mut writer, &mut readers[0]);

    //* Then
    assert!(waiting.is_none(), "the ring should be full");
    assert_eq!(read_all(&mut readers[0]), "+2 |2<1? +3 |3<1?");
}

/// The caller tries again with the entry whose first call it gave up.
fn append_after_reading(
    writer: &mut crate::ring::Writer<super::fixtures::Named>,
    reader: &mut crate::ring::Reader<super::fixtures::Named>,
) {
    assert_eq!(read(reader, 1), "+1 |1<0");
    append(writer, &[("3", "2")]);
}

#[test]
fn append_after_dropped_replace_finishes_it_first() {
    //* Given
    let (mut writer, mut readers) = resumed(3, 1, "0");
    append(&mut writer, &[("1", "0"), ("A2", "1")]);
    // The third entry needs the slot of A2, which the reader has not even read.
    let replacement = vec![full("B2", "1"), full("B3", "B2"), full("B4", "B3")];
    let before = read(&mut readers[0], 1);
    assert!(!replace(&mut writer, replacement), "B4 should wait");
    let given = read_all(&mut readers[0]);

    //* When
    append(&mut writer, &[("B5", "B4")]);

    //* Then
    assert_eq!(before, "+1 |1<0");
    assert_eq!(given, "+A2 |A2<1? -A2 +B2 |B2<1? +B3 |B3<1?");
    assert_eq!(read_all(&mut readers[0]), "+B4 |B4<B2? +B5 |B5<B2?");
}

#[test]
fn replace_with_entries_that_skip_one_fails() {
    //* Given
    let (mut writer, mut readers) = resumed(4, 1, "0");
    append(&mut writer, &[("1", "0"), ("A2", "1")]);
    let parent = writer.find(&entry("B2", "1")).now_or_never();
    let parent = parent
        .expect("no replacement should be under way")
        .expect("there should be a reader")
        .expect("1 should be live");

    //* When
    let result = parent
        .replace(vec![full("B2", "1"), full("B4", "B3")])
        .now_or_never();

    //* Then
    let result = result.expect("a refusal should not wait");
    assert!(
        matches!(
            result,
            Err(ReplaceError::Refused(ReplaceRefused::NotLinked))
        ),
        "{result:?}"
    );
    assert_eq!(read_all(&mut readers[0]), "+1 |1<0 +A2 |A2<0");
}

#[test]
fn replace_with_newest_entry_as_parent_fails() {
    //* Given
    let (mut writer, _readers) = resumed(4, 1, "0");
    append(&mut writer, &[("1", "0")]);
    let parent = writer.find(&entry("2", "1")).now_or_never();
    let parent = parent
        .expect("no replacement should be under way")
        .expect("there should be a reader")
        .expect("1 should be live");
    assert!(parent.is_newest());

    //* When
    let result = parent.replace(vec![full("2", "1")]).now_or_never();

    //* Then
    let result = result.expect("a refusal should not wait");
    assert!(
        matches!(
            result,
            Err(ReplaceError::Refused(ReplaceRefused::NothingReplaced))
        ),
        "{result:?}"
    );
}

#[test]
fn drop_with_slow_reader_lets_the_writer_go_on() {
    //* Given
    let (mut writer, mut readers) = resumed(2, 2, "0");
    append(&mut writer, &[("1", "0"), ("2", "1")]);
    let slow = readers.pop().expect("there should be a second reader");
    let before = read_all(&mut readers[0]);
    let (link, rows) = full("3", "2");
    let mut appended = Box::pin(writer.append(link, rows));
    assert!(appended.as_mut().now_or_never().is_none());

    //* When
    drop(slow);

    //* Then
    assert!(matches!(appended.now_or_never(), Some(Ok(()))));
    assert_eq!(before, "+1 |1<0 +2 |2<0");
    assert_eq!(read_all(&mut readers[0]), "+3 |3<1?");
}

#[test]
fn drop_with_last_reader_ends_a_waiting_writer() {
    //* Given
    let (mut writer, readers) = resumed(2, 1, "0");
    append(&mut writer, &[("1", "0"), ("2", "1")]);
    let (link, rows) = full("3", "2");
    let mut appended = Box::pin(writer.append(link, rows));
    assert!(appended.as_mut().now_or_never().is_none());

    //* When
    drop(readers);

    //* Then
    let result = appended.now_or_never();
    assert!(
        matches!(result, Some(Err(AppendError::NoReaders(_)))),
        "{result:?}"
    );
    assert!(writer.is_abandoned());
}

#[test]
fn append_on_finalized_ring_waits_only_for_the_slowest_reader() {
    //* Given
    let released = Released {
        link: entry("0", "?"),
        kind: Settled::Reported,
    };
    let opened = open_finalized(&options(2, 2), Start::Resumed(released), Settled::Reported);
    let (mut writer, mut readers) = opened.expect("the schema should be valid");
    // Nobody checks what an entry follows.
    for name in ["1", "7"] {
        let appended = writer.append(entry(name, "?"), Some(rows(&[name, &format!("{name}'")])));
        assert!(matches!(appended.now_or_never(), Some(Ok(()))));
    }
    let fast = read_all(&mut readers[0]);
    let (link, batch) = full("8", "?");
    let mut appended = Box::pin(writer.append(link, batch));

    //* When
    let waiting = appended.as_mut().now_or_never();

    //* Then
    assert!(waiting.is_none(), "the slow reader should be waited for");
    assert_eq!(fast, "+1 |1<1 +7 |7<7");
    assert_eq!(read(&mut readers[1], 1), "+1 |1<1");
    assert!(matches!(appended.now_or_never(), Some(Ok(()))));
    assert_eq!(read_all(&mut readers[1]), "+7 |7<7 +8 |8<8");
}

/// Two answers that contradict each other: every entry follows the one before, and no two have the
/// same parent.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Contradicting(u8, u8);

impl Link for Contradicting {
    fn follows(&self, parent: &Self) -> bool {
        self.0 == parent.0 + 1
    }

    fn same_parent(&self, _: &Self) -> bool {
        false
    }
}

#[test]
fn next_with_contradicting_links_fails_before_retracting() {
    //* Given
    let released = Released {
        link: Contradicting(0, 0),
        kind: Settled::Reported,
    };
    let opened = open(&options(4, 1), Start::Resumed(released));
    let (mut writer, mut readers) = opened.expect("the schema should be valid");
    let appended = writer.append(Contradicting(1, 0), None).now_or_never();
    assert!(matches!(appended, Some(Ok(()))));
    for _ in 0..2 {
        let item = readers[0].next().now_or_never();
        assert!(matches!(item, Some(Ok(Some(_)))), "{item:?}");
    }
    let replacement = Contradicting(1, 1);
    let parent = writer.find(&replacement).now_or_never();
    let parent = parent
        .expect("no replacement should be under way")
        .expect("there should be a reader")
        .expect("the anchor should be the parent");
    let replaced = parent.replace(vec![(replacement, None)]).now_or_never();
    assert!(matches!(replaced, Some(Ok(()))));

    //* When
    let result = readers[0].next().now_or_never();

    //* Then
    assert_eq!(result, Some(Err(BrokenLinks)));
    let again = readers[0].next().now_or_never();
    assert_eq!(again, Some(Err(BrokenLinks)), "it should not go on");
}
