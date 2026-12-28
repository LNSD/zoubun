//! Where a tail may start.

use futures::FutureExt as _;
use zoubun_schema::block::BlockNum;

use super::fixtures::{
    FakeNode,
    open_at,
    read,
    tick,
};
use crate::chain::{
    Finality,
    ForkPointer,
    OpenError,
    StartAt,
};

const CHAIN: super::fixtures::Chain = &[(100, "a"), (103, "b"), (104, "c")];

fn fresh(slot: u64) -> StartAt<&'static str> {
    StartAt::Fresh(BlockNum::new(slot))
}

fn pointer(slot: u64, identity: &'static str) -> ForkPointer<&'static str> {
    ForkPointer {
        position: BlockNum::new(slot),
        identity,
    }
}

#[test]
fn open_with_fresh_start_delivers_the_start_block() {
    //* Given
    let node = FakeNode::serving(CHAIN);
    let last = node.script().link("b");
    node.script().finality = Some(Finality::Reported(last));

    //* When
    let result = open_at(&node, 4, fresh(100));

    //* Then
    let (_tail, mut reader) = result.expect("the block should be final");
    assert_eq!(read(&mut reader), "+a |a<a");
}

#[test]
fn open_with_recorded_block_delivers_only_what_follows() {
    //* Given
    let node = FakeNode::serving(CHAIN);
    let start = StartAt::Resumed {
        position: BlockNum::new(103),
        identity: "b",
    };

    //* When
    let result = open_at(&node, 4, start);

    //* Then
    let (tail, mut reader) = result.expect("the block should be on the chain");
    assert_eq!(read(&mut reader), "");
    let _tail = tick(tail).expect("the chain should be followed");
    assert_eq!(read(&mut reader), "+c |c<b?");
}

#[test]
fn open_with_other_block_at_recorded_position_fails() {
    //* Given
    let node = FakeNode::serving(CHAIN);
    let start = StartAt::Resumed {
        position: BlockNum::new(103),
        identity: "b-old",
    };

    //* When
    let result = open_at(&node, 4, start);

    //* Then
    let error = result.expect_err("the block should have been replaced");
    let OpenError::OtherBlock { pointer: found } = &error else {
        panic!("expected OtherBlock, got {error:?}");
    };
    assert_eq!(*found, pointer(103, "b"));
}

#[test]
fn open_at_skipped_position_fails() {
    //* Given
    let node = FakeNode::serving(CHAIN);

    //* When
    let result = open_at(&node, 4, fresh(101));

    //* Then
    let error = result.expect_err("there should be no block");
    assert!(matches!(error, OpenError::NoBlock { .. }), "{error:?}");
}

#[test]
fn open_above_what_is_final_fails() {
    //* Given
    let reported = FakeNode::serving(CHAIN);
    let last = reported.script().link("b");
    reported.script().finality = Some(Finality::Reported(last));
    let assumed = FakeNode::serving(CHAIN);
    assumed.script().finality = Some(Finality::Assumed(BlockNum::new(103)));

    //* When
    let results = [&reported, &assumed].map(|node| open_at(node, 4, fresh(104)));

    //* Then
    for result in results {
        let error = result.expect_err("the block should not be final");
        assert!(matches!(error, OpenError::NotFinal { .. }), "{error:?}");
    }
}

#[test]
fn open_at_last_assumed_position_starts_there() {
    //* Given
    let resumed = StartAt::Resumed {
        position: BlockNum::new(103),
        identity: "b",
    };
    let node = FakeNode::serving(CHAIN);
    node.script().finality = Some(Finality::Assumed(BlockNum::new(103)));

    //* When
    let results = [resumed, fresh(103)].map(|start| open_at(&node, 4, start));

    //* Then
    let outputs = results.map(|result| {
        let (tail, mut reader) = result.expect("the last final block should do");
        let _tail = tick(tail).expect("the chain should be followed");
        read(&mut reader)
    });
    assert_eq!(outputs, ["+c |c<b?", "+b |b<b? +c |c<b?"]);
}

#[test]
fn open_at_reported_position_with_other_block_fails() {
    //* Given
    let node = FakeNode::serving(&[(100, "a"), (103, "b-new")]);
    let last = node.script().link("b-new");
    node.script().serve(CHAIN);
    node.script().finality = Some(Finality::Reported(last));

    //* When
    let result = open_at(&node, 4, fresh(103));

    //* Then
    let error = result.expect_err("another block should be the final one");
    assert!(matches!(error, OpenError::NotFinal { .. }), "{error:?}");
}

#[test]
fn next_after_failed_open_has_no_reader() {
    //* Given
    let node = FakeNode::serving(CHAIN);
    node.script().fails = true;

    //* When
    let result = open_at(&node, 4, fresh(100));

    //* Then
    let error = result.map(|(_, mut reader)| reader.next().now_or_never().is_some());
    let error = error.expect_err("the node should be down");
    assert!(matches!(error, OpenError::Block(_)), "{error:?}");
}
