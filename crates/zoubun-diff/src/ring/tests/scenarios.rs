//! Known hard cases, each with the exact output of every reader.
//!
//! The notation is that of [`read`]: `+A` and `-A` are rows added and taken back, and `|A<S` closes
//! `A` with `S` released.

use futures::FutureExt as _;

use super::fixtures::{
    append,
    entry,
    full,
    read,
    read_all,
    replace,
    resumed,
};
use crate::ring::{
    ReplaceError,
    ReplaceRefused,
    Settled,
};

/// Two readers at different places through three replacements. The slow one is given A104 only to
/// give it back, and the last rewind goes around the end of the array of slots.
#[test]
fn next_with_slow_reader_and_three_replacements_retracts_what_each_was_given() {
    //* Given
    let (mut writer, mut readers) = resumed(8, 2, "100");
    let mut slow = readers.pop().expect("there should be a second reader");
    let mut fast = readers.pop().expect("there should be a first reader");
    append(
        &mut writer,
        &[("101", "100"), ("102", "101"), ("A103", "102")],
    );
    let slow_before = read_all(&mut slow);
    append(&mut writer, &[("A104", "A103")]);
    let fast_before = read_all(&mut fast);

    //* When
    let first = vec![full("B103", "102"), full("B104", "B103")];
    assert!(replace(&mut writer, first), "the first should have room");
    let fast_first = read_all(&mut fast);

    let second = vec![
        full("C102", "101"),
        full("C103", "C102"),
        full("C104", "C103"),
    ];
    assert!(replace(&mut writer, second), "the second should have room");
    let fast_second = read_all(&mut fast);

    // C105 needs the slot of 102, which the slow reader has and has not taken back.
    let (link, rows) = full("C105", "C104");
    let mut appended = Box::pin(writer.append(link, rows));
    assert!(appended.as_mut().now_or_never().is_none());
    let mut slow_second = Vec::new();
    for _ in 0..3 {
        slow_second.push(read(&mut slow, 1));
        assert!(
            appended.as_mut().now_or_never().is_none(),
            "102 should be kept until the slow reader took it back"
        );
    }
    slow_second.push(read(&mut slow, 1));
    let stored = appended.now_or_never();
    let slow_rest = read_all(&mut slow);
    let fast_rest = read_all(&mut fast);

    let third = vec![full("D102", "101"), full("D103", "D102")];
    assert!(replace(&mut writer, third), "the third should have room");

    //* Then
    let before = "+101 |101<100 +102 |102<100 +A103 |A103<100";
    assert_eq!(slow_before, before);
    assert_eq!(fast_before, format!("{before} +A104 |A104<100"));
    assert_eq!(fast_first, "-A104 -A103 +B103 |B103<100 +B104 |B104<100");
    assert_eq!(
        fast_second,
        "-B104 -B103 -102 +C102 |C102<101? +C103 |C103<101? +C104 |C104<101?"
    );
    assert_eq!(
        slow_second,
        [
            "+A104 |A104<101?",
            "-A104 -A103 +B103 |B103<101?",
            "+B104 |B104<101?",
            "-B104 -B103 -102 +C102 |C102<101?",
        ]
    );
    assert!(matches!(stored, Some(Ok(()))), "C105 should be stored");
    assert_eq!(
        slow_rest,
        "+C103 |C103<101? +C104 |C104<101? +C105 |C105<101?"
    );
    assert_eq!(fast_rest, "+C105 |C105<101?");
    let last = "-C105 -C104 -C103 -C102 +D102 |D102<101? +D103 |D103<101?";
    assert_eq!(read_all(&mut slow), last);
    assert_eq!(read_all(&mut fast), last);
}

/// The regression that the ring exists for: the replacement of a delivered block is already final
/// when it is first seen.
#[test]
fn settle_with_final_replacement_waits_until_it_is_stored() {
    //* Given
    let (mut writer, mut readers) = resumed(3, 1, "101");
    let reader = &mut readers[0];
    append(&mut writer, &[("102", "101"), ("A103", "102")]);
    let before = read_all(reader);

    //* When
    writer.settle(entry("B104", "B103"), Settled::Reported);
    let untouched = writer.live();
    // B104 needs the slot of 102, and nobody has to take that back.
    let replacement = vec![full("B103", "102"), full("B104", "B103")];
    assert!(replace(&mut writer, replacement), "it should have room");

    //* Then
    assert_eq!(untouched.anchor.name, "101", "the call should wait");
    assert_eq!(writer.live().anchor.name, "B104", "the call should apply");
    // B105 needs the slot of A103: final or not, it is kept until the reader took it back.
    let (link, rows) = full("B105", "B104");
    let mut appended = Box::pin(writer.append(link, rows));
    assert!(appended.as_mut().now_or_never().is_none());
    assert_eq!(before, "+102 |102<101 +A103 |A103<101");
    assert_eq!(read(reader, 1), "-A103 +B103 |B103<102?");
    assert!(matches!(appended.now_or_never(), Some(Ok(()))));
    assert_eq!(read_all(reader), "+B104 |B104<B104 +B105 |B105<B104");
}

#[test]
fn next_with_replaced_entry_without_rows_retracts_its_link() {
    //* Given
    let (mut writer, mut readers) = resumed(4, 1, "101");
    let reader = &mut readers[0];
    append(&mut writer, &[("102", "101")]);
    let empty = writer.append(entry("A103", "102"), None).now_or_never();
    assert!(matches!(empty, Some(Ok(()))));
    let before = read_all(reader);
    writer.settle(entry("B104", "B103"), Settled::Reported);
    let replacement = vec![full("B103", "102"), full("B104", "B103")];
    assert!(replace(&mut writer, replacement), "it should have room");

    //* When
    let output = read_all(reader);

    //* Then
    assert_eq!(before, "+102 |102<101 +A103() |A103<101");
    assert_eq!(output, "-A103() +B103 |B103<101 +B104 |B104<B104");
}

#[test]
fn replace_with_first_entry_in_slot_it_orphans_retracts_nothing() {
    //* Given
    let (mut writer, mut readers) = resumed(3, 1, "100");
    let reader = &mut readers[0];
    append(
        &mut writer,
        &[("A101", "100"), ("A102", "A101"), ("A103", "A102")],
    );
    let before = read_all(reader);
    let (link, rows) = full("B101", "100");
    let parent = writer.find(&link).now_or_never();
    let parent = parent
        .expect("no replacement should be under way")
        .expect("there should be a reader")
        .expect("the anchor should be the parent");

    //* When
    let result = parent.replace(vec![(link, rows)]).now_or_never();

    //* Then
    let result = result.expect("a refusal should not wait");
    assert!(
        matches!(
            result,
            Err(ReplaceError::Refused(ReplaceRefused::OutOfReach))
        ),
        "{result:?}"
    );
    assert_eq!(before, "+A101 |A101<100 +A102 |A102<100 +A103 |A103<100");
    assert_eq!(read_all(reader), "", "nothing should be retracted");
    append(&mut writer, &[("A104", "A103")]);
    drop(writer);
    assert_eq!(read_all(reader), "+A104 |A104<A101? end");
}

#[test]
fn append_with_no_finality_slides_the_window() {
    //* Given
    let (mut writer, mut readers) = resumed(2, 1, "0");
    let reader = &mut readers[0];
    let entries = [("1", "0"), ("2", "1"), ("3", "2"), ("4", "3"), ("5", "4")];

    //* When
    let output = entries.map(|entry| {
        append(&mut writer, &[entry]);
        read_all(reader)
    });

    //* Then
    let expected = ["+1 |1<0", "+2 |2<0", "+3 |3<1?", "+4 |4<2?", "+5 |5<3?"];
    assert_eq!(output, expected);
}

#[test]
fn replace_with_branch_that_returns_stores_new_entries() {
    //* Given
    let (mut writer, mut readers) = resumed(8, 2, "0");
    append(&mut writer, &[("1", "0"), ("A2", "1"), ("A3", "A2")]);
    let before = read_all(&mut readers[0]);
    let other = vec![full("B2", "1")];
    assert!(replace(&mut writer, other), "it should have room");

    //* When
    let back = vec![full("A2", "1"), full("A3", "A2")];
    assert!(replace(&mut writer, back), "it should have room");

    //* Then
    let first = "+1 |1<0 +A2 |A2<0 +A3 |A3<0";
    let rest = "-A3 -A2 +B2 |B2<0 -B2 +A2 |A2<0 +A3 |A3<0";
    assert_eq!(before, first);
    assert_eq!(read_all(&mut readers[0]), rest);
    assert_eq!(read_all(&mut readers[1]), format!("{first} {rest}"));
}
