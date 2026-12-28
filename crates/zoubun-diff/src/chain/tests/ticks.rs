//! What a tail makes of each head, with the exact output of its reader.

use futures::FutureExt as _;
use zoubun_schema::block::BlockNum;

use super::fixtures::{
    Chain,
    FakeNode,
    read,
    resume,
    tick,
};
use crate::chain::{
    Finality,
    ForkPointer,
    TailError,
};

const A: Chain = &[(100, "a"), (102, "b"), (103, "c"), (105, "d")];

#[test]
fn tick_with_head_above_appends_across_skipped_slots() {
    //* Given
    let node = FakeNode::serving(&[(100, "a"), (102, "b"), (103, "empty"), (107, "d")]);
    let (tail, mut reader) = resume(&node, 8, 100, "a");

    //* When
    let result = tick(tail);

    //* Then
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(read(&mut reader), "+b |b<a? +empty() |empty<a? +d |d<a?");
}

#[test]
fn tick_with_lagging_head_changes_nothing() {
    //* Given
    let node = FakeNode::serving(A);
    let (tail, mut reader) = resume(&node, 2, 100, "a");
    let mut tail = tail;
    for chain in [&A[..2], &A[..3]] {
        node.script().serve(chain);
        tail = tick(tail).expect("the chain should be followed");
    }
    let before = read(&mut reader);
    node.script().serve(A);
    tail = tick(tail).expect("the chain should be followed");
    let last = read(&mut reader);
    node.script().reads.clear();

    //* When
    // Heads that are stored, that are the anchor, and that the ring has forgotten.
    for chain in [&A[..3], &A[..2], &A[..1]] {
        node.script().serve(chain);
        tail = tick(tail).expect("a node that is behind should be waited for");
    }

    //* Then
    assert_eq!(before, "+b |b<a? +c |c<a?");
    assert_eq!(last, "+d |d<b?");
    assert_eq!(read(&mut reader), "");
    assert!(node.script().reads.is_empty(), "no block should be read");
}

#[test]
fn tick_with_other_head_at_same_slot_replaces_it() {
    //* Given
    let node = FakeNode::serving(A);
    let (tail, mut reader) = resume(&node, 8, 100, "a");
    let tail = tick(tail).expect("the chain should be followed");
    let before = read(&mut reader);
    node.script()
        .serve(&[(100, "a"), (102, "b"), (103, "c"), (105, "d2")]);

    //* When
    let result = tick(tail);

    //* Then
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(before, "+b |b<a? +c |c<a? +d |d<a?");
    assert_eq!(read(&mut reader), "-d +d2 |d2<a?");
}

#[test]
fn tick_with_shorter_branch_replaces_the_longer_one() {
    //* Given
    let node = FakeNode::serving(A);
    let (tail, mut reader) = resume(&node, 8, 100, "a");
    let tail = tick(tail).expect("the chain should be followed");
    read(&mut reader);
    // The new branch has a block where the old one skipped a slot, and none where it had one.
    node.script().serve(&[(100, "a"), (101, "b2"), (104, "c2")]);

    //* When
    let result = tick(tail);

    //* Then
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(read(&mut reader), "-d -c -b +b2 |b2<a? +c2 |c2<a?");
}

/// One look at the chain finds the delivered block replaced and the replacement final.
#[test]
fn tick_with_delivered_block_replaced_and_final_retracts_it_first() {
    //* Given
    let node = FakeNode::serving(&[(101, "a"), (102, "b"), (103, "A103")]);
    let start = node.script().link("a");
    node.script().finality = Some(Finality::Reported(start));
    let (tail, mut reader) = resume(&node, 4, 101, "a");
    let tail = tick(tail).expect("the chain should be followed");
    let before = read(&mut reader);
    {
        let mut script = node.script();
        script.serve(&[(101, "a"), (102, "b"), (103, "B103"), (104, "B104")]);
        script.finality = Some(Finality::Reported(script.link("B104")));
    }

    //* When
    let result = tick(tail);

    //* Then
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(before, "+b |b<a +A103 |A103<a");
    assert_eq!(read(&mut reader), "-A103 +B103 |B103<a +B104 |B104<B104");
}

#[test]
fn tick_with_assumed_finality_releases_the_newest_old_block() {
    //* Given
    let node = FakeNode::serving(A);
    let (tail, mut reader) = resume(&node, 8, 100, "a");
    node.script().finality = Some(Finality::Assumed(BlockNum::new(104)));

    //* When
    let result = tick(tail);

    //* Then
    let tail = result.expect("the chain should be followed");
    // The boundaries of the blocks before the released one do not name it.
    assert_eq!(read(&mut reader), "+b |b<a? +c |c<c? +d |d<c?");
    drop(tail);
}

#[test]
fn tick_with_branch_deeper_than_the_ring_retracts_nothing() {
    //* Given
    let old: Chain = &[
        (100, "100"),
        (101, "A101"),
        (102, "A102"),
        (103, "A103"),
        (104, "A104"),
        (105, "A105"),
        (106, "A106"),
        (107, "A107"),
    ];
    let node = FakeNode::serving(&old[..5]);
    let (tail, mut reader) = resume(&node, 4, 100, "100");
    let mut tail = tick(tail).expect("the chain should be followed");
    let mut before = read(&mut reader);
    for length in 6..=8 {
        node.script().serve(&old[..length]);
        tail = tick(tail).expect("the chain should be followed");
        before = read(&mut reader);
    }
    node.script().serve(&[
        (100, "100"),
        (101, "A101"),
        (102, "A102"),
        (103, "B103"),
        (104, "B104"),
        (105, "B105"),
        (106, "B106"),
        (107, "B107"),
        (108, "B108"),
    ]);

    //* When
    let result = tick(tail);

    //* Then
    let error = result.expect_err("the ring should not reach the fork point");
    let TailError::ForkBeyondRing { length: 4, pointer } = &error else {
        panic!("expected ForkBeyondRing, got {error:?}");
    };
    let deepest = ForkPointer {
        position: BlockNum::new(104),
        identity: "B104",
    };
    assert_eq!(*pointer, deepest);
    assert_eq!(before, "+A107 |A107<A103?");
    assert_eq!(read(&mut reader), "end", "nothing should be retracted");
}

#[test]
fn tick_with_first_block_in_slot_it_orphans_retracts_nothing() {
    //* Given
    let node = FakeNode::serving(&[(0, "0"), (1, "A1"), (2, "A2"), (3, "A3")]);
    let (tail, mut reader) = resume(&node, 3, 0, "0");
    let tail = tick(tail).expect("the chain should be followed");
    let before = read(&mut reader);
    node.script().serve(&[(0, "0"), (1, "B1"), (2, "B2")]);

    //* When
    let result = tick(tail);

    //* Then
    let error = result.expect_err("the first block should have no slot");
    let TailError::ForkBeyondRing { pointer, .. } = &error else {
        panic!("expected ForkBeyondRing, got {error:?}");
    };
    assert_eq!(pointer.identity, "B1");
    assert_eq!(before, "+A1 |A1<0? +A2 |A2<0? +A3 |A3<0?");
    assert_eq!(read(&mut reader), "end");
}

#[test]
fn tick_with_chain_that_moves_under_the_descent_starts_over() {
    //* Given
    let node = FakeNode::serving(&[(0, "0"), (1, "A1"), (2, "A2")]);
    let (tail, mut reader) = resume(&node, 8, 0, "0");
    let tail = tick(tail).expect("the chain should be followed");
    let before = read(&mut reader);
    node.script().serve(&[(0, "0"), (1, "B1"), (2, "B2")]);
    // Between the read of B2 and that of the block below it.
    let last: Chain = &[(0, "0"), (1, "C1"), (2, "C2")];
    node.script().moves.push_back((1, last));

    //* When
    let first = tick(tail);

    //* Then
    let tail = first.expect("a chain that moved should be read again");
    assert_eq!(before, "+A1 |A1<0? +A2 |A2<0?");
    assert_eq!(read(&mut reader), "", "nothing should be written yet");
    let _tail = tick(tail).expect("the new chain should be followed");
    assert_eq!(read(&mut reader), "-A2 -A1 +C1 |C1<0? +C2 |C2<0?");
}

#[test]
fn tick_after_unfinished_descent_with_assumed_finality_replaces_the_branch() {
    //* Given
    let node = FakeNode::serving(&[(0, "0"), (1, "A1"), (2, "A2")]);
    let (tail, mut reader) = resume(&node, 8, 0, "0");
    let tail = tick(tail).expect("the chain should be followed");
    let before = read(&mut reader);
    // The head is so far ahead that every block of the old branch is as old as a final one.
    let new: Chain = &[
        (0, "0"),
        (1, "B1"),
        (2, "B2"),
        (3, "B3"),
        (4, "B4"),
        (5, "B5"),
    ];
    node.script().serve(new);
    node.script().finality = Some(Finality::Assumed(BlockNum::new(3)));
    // Between the read of B3 and that of the block below it.
    let last: Chain = &[
        (0, "0"),
        (1, "C1"),
        (2, "C2"),
        (3, "C3"),
        (4, "C4"),
        (5, "C5"),
    ];
    node.script().moves.push_back((1, last));
    let tail = tick(tail).expect("a chain that moved should be read again");
    let between = read(&mut reader);

    //* When
    let result = tick(tail);

    //* Then
    let tail = result.expect("no block of the old branch should be final");
    assert_eq!(before, "+A1 |A1<0? +A2 |A2<0?");
    assert_eq!(between, "", "nothing should be written yet");
    assert_eq!(
        read(&mut reader),
        "-A2 -A1 +C1 |C1<0? +C2 |C2<0? +C3 |C3<0?"
    );
    // Only this tick reaches the head, so only this one takes C3 for final.
    let _tail = tick(tail).expect("the new chain should be followed");
    assert_eq!(read(&mut reader), "+C4 |C4<C3? +C5 |C5<C3?");
}

#[test]
fn tick_with_block_that_never_follows_the_one_below_fails() {
    //* Given
    let node = FakeNode::serving(&[(0, "0"), (1, "A1"), (2, "A2")]);
    let (tail, mut reader) = resume(&node, 8, 0, "0");
    let tail = tick(tail).expect("the chain should be followed");
    read(&mut reader);
    let wrong: Chain = &[(0, "0"), (1, "B1"), (2, "B2")];
    let other: Chain = &[(0, "0"), (1, "C1"), (2, "C2")];
    node.script().serve(wrong);
    node.script().moves.push_back((1, other));
    let tail = tick(tail).expect("a chain that moved should be read again");
    node.script().serve(wrong);
    node.script().moves.push_back((1, other));

    //* When
    let result = tick(tail);

    //* Then
    let error = result.expect_err("the same block should not fail twice");
    let TailError::InvalidBlock { pointer } = &error else {
        panic!("expected InvalidBlock, got {error:?}");
    };
    assert_eq!(pointer.identity, "B2");
    assert_eq!(read(&mut reader), "end");
}

#[test]
fn tick_with_block_that_was_not_found_reads_it_the_next_time() {
    //* Given
    let node = FakeNode::serving(&[(0, "0"), (1, "a"), (2, "b")]);
    let (tail, mut reader) = resume(&node, 8, 0, "0");
    node.script().missing.push(1);

    //* When
    let result = tick(tail);

    //* Then
    let tail = result.expect("nothing should be wrong");
    assert_eq!(read(&mut reader), "");
    node.script().missing.clear();
    let _tail = tick(tail).expect("the chain should be followed");
    assert_eq!(read(&mut reader), "+a |a<0? +b |b<0?");
}

#[test]
fn tick_with_failing_node_ends_the_stream() {
    //* Given
    let node = FakeNode::serving(A);
    let (tail, mut reader) = resume(&node, 8, 100, "a");
    node.script().fails = true;

    //* When
    let result = tick(tail);

    //* Then
    let error = result.expect_err("the node should be down");
    assert!(matches!(error, TailError::Block(_)), "{error:?}");
    assert_eq!(read(&mut reader), "end");
}

#[test]
fn tick_without_readers_fails() {
    //* Given
    let node = FakeNode::serving(A);
    let (tail, reader) = resume(&node, 8, 100, "a");
    drop(reader);

    //* When
    let result = tail.tick().now_or_never();

    //* Then
    let error = result.expect("it should not wait").map(drop);
    assert!(matches!(error, Err(TailError::NoReaders(_))), "{error:?}");
}
