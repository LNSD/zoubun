//! A chain that goes on and forks while it is followed.

use std::time::Duration;

use zoubun_diff::chain::TailError;
use zoubun_extractor_evm_rpc::{
    FinalitySource,
    TableError,
};
use zoubun_extractor_evm_rpc_testing::node::{
    Ask,
    ScriptedNode,
};
use zoubun_schema::block::BlockNum;
use zoubun_table_zail::entry::FIRST;

use crate::world::World;

/// Changes the chain some time after the extractor has started.
async fn later(node: &ScriptedNode, change: impl FnOnce(&ScriptedNode)) {
    tokio::time::sleep(Duration::from_secs(10)).await;
    change(node);
}

#[tokio::test(start_paused = true)]
async fn run_with_every_kind_of_transaction_stores_the_rows_of_the_chain() {
    //* Given
    let world = World::new(&[0, 6, 0, 13]);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    for table in &world.config.tables {
        let table = table.name.as_ref();
        let stored = world.read(table).await;
        assert_eq!(stored.retracted, 0, "nothing was replaced");
        assert_eq!(
            stored.head.get(),
            6,
            "{table} has a commit per block, and its creation"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_later_start_block_stores_nothing_before_it() {
    //* Given
    let mut world = World::new(&[1, 1, 1, 1]);
    world.node.change(|chain| chain.finalize(3));
    world.config.start_block = BlockNum::new(2);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let stored = world.read("blocks").await;
    assert_eq!(stored.inserted, 3, "blocks 2 to 4 are stored");
}

#[tokio::test(start_paused = true)]
async fn run_with_an_unchanged_head_reads_each_block_once() {
    //* Given
    let world = World::new(&[1, 2]);
    world.run_to_head().await;
    let before = world.read_all().await;

    //* When
    world.run_for(Duration::from_secs(60)).await;

    //* Then
    let undone = world.read_all().await;
    world.assert_equals_chain().await;
    for (before, after) in before.iter().zip(&undone) {
        // Block 0 is final, so the start takes 1 and 2 back in one commit and reads them again.
        assert_eq!(
            after.head.get(),
            before.head.get() + 3,
            "one undo and two blocks"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_takes_back_each_replaced_row_once() {
    //* Given
    let world = World::new(&[1, 2, 3]);
    let replaced = world.node.chain(|chain| {
        let blocks = [2, 3].map(|number| chain.now().block(number).cloned());
        blocks.map(|block| block.expect("the block should be there"))
    });
    let fork = later(&world.node, |node| {
        node.change(|chain| chain.fork(2, &[2, 0, 1]));
    });

    //* When
    tokio::join!(world.run_to([5; 3]), fork);

    //* Then
    world.assert_equals_chain().await;
    let [blocks, transactions, logs] = world.read_all().await;
    let rows = replaced.iter().map(|block| block.transactions.len() as i64);
    assert_eq!(blocks.retracted, -2, "two blocks were replaced");
    assert_eq!(
        transactions.retracted,
        -rows.sum::<i64>(),
        "with their transactions"
    );
    let rows = replaced.iter().map(|block| block.logs.len() as i64);
    assert_eq!(logs.retracted, -rows.sum::<i64>(), "and their logs");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_during_the_fetch_ends_equal_to_the_chain() {
    //* Given
    let world = World::new(&[1, 2, 3, 1, 1]);
    // The head was read, and blocks up to 2, when the upper three go.
    world.node.change_at(Ask::Block(3), |chain| {
        chain.fork(3, &[1, 1, 1, 2]);
    });

    //* When
    world.run_to([7; 3]).await;

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_below_the_ring_stops_and_the_next_run_repairs() {
    //* Given
    let mut world = World::new(&[1; 9]);
    world.config.ring_length = 3.try_into().expect("3 slots should do");
    world.run_to_head().await;
    let next = world.node.chain(|chain| chain.now().head()) + 1;
    let fork = async {
        // The run first takes back what is not final, and reads it again.
        tokio::time::sleep(Duration::from_secs(10)).await;
        let before = world.read_all().await;
        assert!(
            before.iter().all(|stored| stored.position == next),
            "it should be at the head"
        );
        world.node.change(|chain| chain.fork(6, &[2; 6]));
        before
    };

    //* When
    let (err, before) = tokio::join!(world.run(), fork);

    //* Then
    let err = err.table_error();
    assert!(
        matches!(
            err,
            TableError::Tail(TailError::ForkBeyondRing { length: 3, .. })
        ),
        "the fork should be too deep, not {err:?}"
    );
    assert_eq!(
        world.read_all().await,
        before,
        "nothing is written for the fork"
    );
    world.run_to_head().await;
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_reported_finality_settles_up_to_the_finalized_block() {
    //* Given
    let world = World::new(&[1; 6]);
    let finalize = later(&world.node, |node| {
        node.change(|chain| {
            chain.finalize(4);
            chain.mine(1);
        });
    });

    //* When
    tokio::join!(world.run_to([8; 3]), finalize);

    //* Then
    for table in &world.config.tables {
        let table = table.name.as_ref();
        let stored = world.read(table).await;
        // Commit 2 is block 0.
        assert_eq!(stored.settled.get(), 6, "{table} has settled block 4");
        assert_eq!(stored.head.get(), 9, "{table} has a commit for block 7");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_released_by_depth_settles_nothing() {
    //* Given
    let mut world = World::new(&[1; 9]);
    world.config.finality = FinalitySource::Depth(2);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    for table in &world.config.tables {
        let table = table.name.as_ref();
        let settled = world.read(table).await.settled;
        assert_eq!(settled, FIRST, "{table} settles only what is reported");
    }
    assert!(
        !world.node.asked().contains(&Ask::Finalized),
        "a depth needs no other finality"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_blocks_released_by_a_full_ring_settles_nothing_more() {
    //* Given
    let mut world = World::new(&[1; 9]);
    world.config.ring_length = 3.try_into().expect("3 slots should do");

    //* When
    world.run_to_head().await;

    //* Then
    for table in &world.config.tables {
        let table = table.name.as_ref();
        let settled = world.read(table).await.settled;
        assert_eq!(settled.get(), 2, "{table} settles only block 0");
    }
}
