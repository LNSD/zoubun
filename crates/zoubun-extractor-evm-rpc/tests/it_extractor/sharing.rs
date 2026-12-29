//! One request per block for all tables, and what the tables may not share.

use std::{
    collections::BTreeMap,
    time::Duration,
};

use zoubun_extractor_evm_rpc::Table;
use zoubun_extractor_evm_rpc_testing::node::Ask;

use crate::world::{
    World,
    size,
};

/// How often each block and its receipts were asked for.
fn times_asked(world: &World) -> BTreeMap<u64, (usize, usize)> {
    let mut times: BTreeMap<_, (usize, usize)> = BTreeMap::new();
    for ask in world.node.asked() {
        match ask {
            Ask::Block(number) => times.entry(number).or_default().0 += 1,
            Ask::Receipts(number) => times.entry(number).or_default().1 += 1,
            _ => {}
        }
    }
    times
}

#[tokio::test(start_paused = true)]
async fn run_with_three_tables_asks_for_each_block_once() {
    //* Given
    let world = World::new(&[1; 23]);
    world.node.change(|chain| chain.finalize(20));

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let expected = (0..=23).map(|number| (number, (1, 1))).collect();
    assert_eq!(
        times_asked(&world),
        expected,
        "in the history and in the tail"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_between_two_rounds_reads_each_new_block_once() {
    //* Given
    let world = World::new(&[1; 6]);
    let fork = async {
        tokio::time::sleep(Duration::from_millis(10_500)).await;
        world.node.forget();
        world.node.change(|chain| chain.fork(2, &[2, 2, 2]));
    };

    //* When
    tokio::join!(world.run_to_head_of(7), fork);

    //* Then
    world.assert_equals_chain().await;
    let expected = (5..=7).map(|number| (number, (1, 1))).collect();
    assert_eq!(times_asked(&world), expected, "nothing comes out of memory");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_within_a_round_reads_the_replaced_block_again() {
    //* Given
    let world = World::new(&[1, 2, 3, 1, 1]);
    // Every table has block 2 when it is replaced, and is given block 3 of the new branch.
    world.node.change_at(Ask::Block(3), |chain| {
        chain.fork(4, &[1, 1, 1, 2, 1]);
    });

    //* When
    world.run_to_head_of(6).await;

    //* Then
    world.assert_equals_chain().await;
    let asked = times_asked(&world);
    assert_eq!(
        asked[&2],
        (2, 2),
        "the second look reaches the node, once for all"
    );
    assert_eq!(asked[&3], (1, 1), "the block that showed the fork is kept");
}

#[tokio::test(start_paused = true)]
async fn run_with_tables_at_different_blocks_reads_what_is_missing_once() {
    //* Given
    let mut world = World::new(&[1; 40]);
    world.config.backfill.partitions = size(2);
    world.node.change(|chain| chain.finalize(40));
    let stall = async {
        tokio::task::yield_now().await;
        world.store.stall(&["logs"]);
        tokio::time::sleep(Duration::from_secs(5)).await;
    };
    tokio::select! {
        err = world.run() => panic!("the extractor should go on: {err:?}"),
        () = stall => {}
    }
    world.store.stall(&[]);
    let before = world.read_all().await;
    let first_missing = before.each_ref().map(|stored| stored.position);
    assert!(first_missing[0] > first_missing[2], "got {first_missing:?}");
    world.node.forget();

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let mut asked = times_asked(&world);
    // The tail compares its last block, without receipts, before it asks for it as every start does.
    assert_eq!(
        asked.remove(&40),
        Some((2, 1)),
        "the last block is compared"
    );
    assert!(
        asked.values().all(|times| *times == (1, 1)),
        "got {asked:?}"
    );
    let lowest = asked.keys().next().copied();
    assert_eq!(
        lowest,
        Some(first_missing[2]),
        "nothing that all tables have"
    );
    // The genesis block has no transaction. Every other has one, with two logs.
    let rows = [41, 40, 80];
    for ((before, stored), rows) in before.iter().zip(world.read_all().await).zip(rows) {
        assert_eq!(stored.inserted, rows, "no row is stored twice");
        assert_eq!(stored.retracted, 0, "and none is taken back");
        assert!(stored.head > before.head, "each table went on");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_one_table_stalled_keeps_the_others_near_it() {
    //* Given
    let world = World::new(&[1; 200]);
    let stall = async {
        world.store.stall(&["logs"]);
        tokio::time::sleep(Duration::from_secs(60)).await;
        let read = world.read(Table::Blocks).await.position;
        let asked = times_asked(&world).into_keys().last();
        world.store.stall(&[]);
        (read, asked)
    };

    //* When
    let ((), (read, asked)) = tokio::join!(world.run_to_head(), stall);

    //* Then
    // The stalled ring takes 16 blocks, and the others go on to the end of the round.
    let two_rounds = 2 * 16;
    assert!(read > 1, "the others go on: {read}");
    assert!(read <= two_rounds + 1, "but not to the head: {read}");
    assert!(
        asked <= Some(two_rounds),
        "nor is more held for it: {asked:?}"
    );
    world.assert_equals_chain().await;
}
