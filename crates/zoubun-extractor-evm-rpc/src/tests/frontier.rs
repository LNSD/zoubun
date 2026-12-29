//! What a table has read, step by step, and the bytes that remember it.

use zoubun_schema::block::{
    BlockHash,
    BlockNum,
};

use crate::{
    frontier::{
        Frontier,
        Position,
        SeamError,
        Stretch,
        origin,
        stretches,
    },
    link::Link,
};

/// The hash of block `number` on the chain of these tests.
fn hash(number: u64) -> BlockHash {
    BlockHash::new([(number as u8).wrapping_add(1); 32])
}

fn link(number: u64) -> Link {
    Link {
        number: BlockNum::new(number),
        hash: hash(number),
        parent_hash: hash(number.wrapping_sub(1)),
    }
}

/// The ranges `[0, 5)` and `[5, 10)`, and a tail that starts at block 10.
fn planned() -> Frontier {
    Frontier::plan(BlockNum::new(0), BlockNum::new(10), 2, 1)
}

/// A frontier as the next process finds it.
fn stored(frontier: &Frontier) -> Frontier {
    let read = Frontier::read(&frontier.boundary());
    let read = read.expect("the token should be readable");
    read.expect("there should be a token")
}

/// Reads the blocks `from` to `last` of the range that ends at `end`, and stores that.
fn blocks(frontier: &Frontier, end: u64, from: u64, last: u64) -> Result<Frontier, SeamError> {
    let parent = link(from).parent_hash;
    let after = frontier.after_blocks(BlockNum::new(end), parent, &link(last))?;
    Ok(stored(&after))
}

fn tail(frontier: &Frontier, last: u64) -> Result<Frontier, SeamError> {
    frontier.after_tail(&link(last)).map(|after| stored(&after))
}

#[test]
fn plan_with_a_history_cuts_it_without_a_gap() {
    let cases = [
        (0, 10, 2, 1, vec![(0, 5), (5, 10)]),
        (3, 13, 3, 1, vec![(3, 7), (7, 10), (10, 13)]),
        // Fewer than there could be, because each should fill a commit.
        (0, 10, 4, 6, vec![(0, 5), (5, 10)]),
        (0, 2, 8, 1, vec![(0, 1), (1, 2)]),
        (0, 3, 8, 100, vec![(0, 3)]),
        (7, 7, 8, 1, vec![]),
    ];
    for (start, end, partitions, least, expected) in cases {
        //* Given
        let (start, end) = (BlockNum::new(start), BlockNum::new(end));

        //* When
        let frontier = Frontier::plan(start, end, partitions, least);

        //* Then
        let ranges = frontier.ranges().iter();
        let ranges: Vec<_> = ranges
            .map(|range| (range.next.get(), range.end.get()))
            .collect();
        assert_eq!(ranges, expected, "for {start} to {end}");
        let first = Position::Unread {
            at: end,
            below: None,
        };
        assert_eq!(
            frontier.tail(),
            first,
            "the tail starts where the history ends"
        );
    }
}

/// Tables that exist hold these bytes.
#[test]
fn boundary_with_a_finished_history_is_the_tail_alone() {
    //* Given
    let frontier = Frontier::plan(BlockNum::new(7), BlockNum::new(7), 2, 1);
    let frontier = frontier
        .after_tail(&link(7))
        .expect("nothing is below block 7");

    //* When
    let boundary = frontier.boundary();

    //* Then
    assert_eq!(boundary.position, 8, "block 8 is unread");
    let mut expected = vec![1, 1, 0, 0, 0, 0, 0, 0, 0, 7];
    expected.extend([[8; 32], [7; 32]].concat());
    let token = boundary.token.expect("there should be a token");
    assert_eq!(
        token[..],
        expected[..],
        "version, tail, number, hash and parent"
    );
}

#[test]
fn boundary_with_unfinished_ranges_names_the_lowest_unread_block() {
    //* Given
    let frontier = blocks(&planned(), 10, 5, 7).expect("nothing is below block 5");
    let frontier = tail(&frontier, 10).expect("block 9 is not read");

    //* When
    let boundary = frontier.boundary();

    //* Then
    assert_eq!(boundary.position, 0, "the first range has read nothing");
    let frontier = blocks(&frontier, 5, 0, 4).expect("block 4 should lead to block 5");
    assert_eq!(frontier.boundary().position, 8, "the second range is next");
    let frontier = blocks(&frontier, 10, 8, 9).expect("block 9 should lead to block 10");
    assert_eq!(frontier.boundary().position, 11, "only the tail is left");
}

#[test]
fn after_blocks_with_a_foreign_block_on_either_side_fails() {
    let foreign = BlockHash::new([0xee; 32]);
    let seam = |number, parent, below| SeamError {
        number: BlockNum::new(number),
        parent,
        below,
    };

    //* Given
    let lower_first = blocks(&planned(), 5, 0, 4).expect("nothing is above block 4");
    let upper_first = blocks(&planned(), 10, 5, 5).expect("nothing is below block 5");
    let begun = blocks(&planned(), 5, 0, 2).expect("nothing is below block 0");
    let strange = Link {
        hash: foreign,
        ..link(4)
    };
    let (five, ten) = (BlockNum::new(5), BlockNum::new(10));

    //* When
    let results = [
        lower_first.after_blocks(ten, foreign, &link(5)),
        upper_first.after_blocks(five, hash(9), &strange),
        begun.after_blocks(five, foreign, &link(4)),
    ];

    //* Then
    let expected = [
        seam(5, foreign, hash(4)),
        seam(5, hash(4), foreign),
        seam(3, foreign, hash(2)),
    ];
    assert_eq!(
        results,
        expected.map(Err),
        "each seam is compared once both sides are read"
    );
}

#[test]
fn after_tail_with_a_first_block_that_does_not_follow_the_history_fails() {
    //* Given
    let history_first = blocks(&planned(), 10, 5, 9).expect("nothing is above block 9");
    let strange = Link {
        parent_hash: BlockHash::new([0xee; 32]),
        ..link(10)
    };

    //* When
    let result = history_first.after_tail(&strange);

    //* Then
    let err = result.expect_err("the tail should not fit");
    assert_eq!(
        (err.number, err.below),
        (BlockNum::new(10), hash(9)),
        "it names the seam"
    );
    // The other way round, the history finds out.
    let tail_first = planned().after_tail(&strange).expect("nothing is below it");
    let result = blocks(&stored(&tail_first), 10, 5, 9);
    assert!(result.is_err(), "the history should not fit");
}

#[test]
fn read_with_a_token_that_no_frontier_has_fails() {
    //* Given
    let boundary = tail(&planned(), 10)
        .expect("nothing is below it")
        .boundary();
    let token = boundary.token.clone().expect("there should be a token");
    let changed = |place: usize, byte| {
        let mut token = token.to_vec();
        token[place] = byte;
        token
    };
    let tokens = [
        Vec::new(),
        token[..token.len() - 1].to_vec(),
        [&token[..], &[0]].concat(),
        // Another version, another kind of tail, and a range that is empty.
        changed(0, 2),
        changed(1, 2),
        changed(74 + 15, 0),
    ];
    for token in tokens {
        let mut boundary = boundary.clone();
        boundary.token = Some(token.into());

        //* When
        let result = Frontier::read(&boundary);

        //* Then
        assert!(result.is_err(), "{boundary} should be refused");
    }
    let start = Frontier::read(&origin(BlockNum::new(7))).expect("an origin should be readable");
    assert_eq!(start, None, "nothing is read at the origin");
}

#[test]
fn stretches_with_tables_that_stopped_apart_reads_what_any_of_them_lacks_once() {
    //* Given
    // Of the ranges [0, 5) and [5, 10), one table has nothing, one has blocks 0 to 2 and all of the
    // second, and one was cut at 7 only.
    let ahead = blocks(&planned(), 5, 0, 2).expect("nothing is below block 0");
    let ahead = blocks(&ahead, 10, 5, 9).expect("block 4 is not read");
    let other = Frontier::plan(BlockNum::new(0), BlockNum::new(7), 1, 1);
    let mut frontiers = [planned(), ahead, other];

    //* When
    let result = stretches(frontiers.iter_mut().collect());

    //* Then
    let expected = [
        (5, [Some(0), Some(3), Some(0)]),
        (7, [Some(5), None, Some(5)]),
        (10, [Some(7), None, None]),
    ];
    let expected = expected.map(|(end, tables)| Stretch {
        end: BlockNum::new(end),
        tables: tables.map(|next| next.map(BlockNum::new)).into(),
    });
    assert_eq!(result, expected, "each block belongs to one stretch");
    let [whole, ..] = frontiers;
    let cut = blocks(&whole, 7, 5, 6).expect("nothing is below block 5");
    let strange = BlockHash::new([0xee; 32]);
    let seam = cut.after_blocks(BlockNum::new(10), strange, &link(7));
    assert!(seam.is_err(), "a new cut is a seam that is compared");
}
