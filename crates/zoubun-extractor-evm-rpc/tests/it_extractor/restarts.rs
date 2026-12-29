//! What a new extractor makes of the tables that another one left.

use std::time::Duration;

use zoubun_extractor_evm_rpc::{
    FinalitySource,
    PrepareError,
    ResumePointError,
    Table,
};
use zoubun_schema::block::BlockNum;

use crate::world::{
    Stop,
    World,
};

fn resume_error(stop: Stop) -> ResumePointError {
    match stop.prepare_error() {
        PrepareError::ResumePoint(err) => err,
        err => panic!("there should be no point to resume at, not {err:?}"),
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_the_last_two_blocks_replaced_while_stopped_equals_the_new_chain() {
    //* Given
    let world = World::new(&[2, 1, 3, 2, 4]);
    world.node.change(|chain| chain.finalize(2));
    world.run_to_head().await;
    world.node.change(|chain| chain.fork(2, &[3, 1, 2]));

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_everything_settled_takes_nothing_back() {
    //* Given
    let world = World::new(&[1, 2, 3]);
    world.run_to_head().await;
    world.node.change(|chain| chain.finalize(3));
    let before = world.read_all().await;

    //* When
    world.run_for(Duration::from_secs(60)).await;

    //* Then
    assert_eq!(world.read_all().await, before, "nothing is written");
    world.node.change(|chain| chain.mine(2));
    world.run_to_head().await;
    world.assert_equals_chain().await;
    for stored in world.read_all().await {
        assert_eq!(stored.retracted, 0, "no row was written twice");
        assert_eq!(
            stored.head.get(),
            before[0].head.get() + 1,
            "only the new block"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_newer_block_final_resumes_at_the_newest_final_commit() {
    //* Given
    let world = World::new(&[1; 8]);
    world.run_to_head().await;
    // More became final while nothing ran, so the table does not know it.
    world.node.change(|chain| chain.finalize(6));
    let before = world.read(Table::Blocks).await;
    assert_eq!(before.settled.get(), 2, "only block 0 is settled");

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let after = world.read(Table::Blocks).await;
    assert_eq!(after.retracted, -2, "only blocks 7 and 8 are taken back");
    assert_eq!(
        after.head.get(),
        before.head.get() + 3,
        "one undo and two blocks"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_tables_stopped_at_different_blocks_brings_each_to_the_chain() {
    //* Given
    let world = World::new(&[1; 3]);
    world.node.change(|chain| chain.finalize(3));
    world.run_to_head().await;
    world
        .node
        .change(|chain| (4..=8).for_each(|_| chain.mine(1)));
    world.store.stall(&["transactions", "logs"]);
    world.run_to([9, 4, 4]).await;
    world.store.stall(&[]);
    world.node.change(|chain| {
        chain.finalize(5);
        chain.fork(2, &[2, 2, 2]);
    });

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let [blocks, transactions, logs] = world.read_all().await;
    assert_eq!(blocks.retracted, -3, "blocks 6 to 8 are taken back");
    assert_eq!(transactions.retracted, 0, "it had only final blocks");
    assert_eq!(logs.retracted, 0, "it had only final blocks");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_settled_block_off_the_chain_stops_before_it_writes() {
    //* Given
    let world = World::new(&[1; 6]);
    world.node.change(|chain| chain.finalize(5));
    world.run_to_head().await;
    let before = world.read_all().await;
    world
        .node
        .change(|chain| chain.fork_below_finalized(4, &[2; 5]));

    //* When
    let err = world.run().await;

    //* Then
    let err = resume_error(err);
    assert!(
        matches!(&err, ResumePointError::OffChain { number, .. } if number.get() == 5),
        "block 5 should be off the chain, not {err:?}"
    );
    assert_eq!(world.read_all().await, before, "nothing is written");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_node_behind_the_settled_block_stops_before_it_writes() {
    //* Given
    let mut world = World::new(&[1; 6]);
    world.node.change(|chain| chain.finalize(5));
    world.run_to_head().await;
    let before = world.read_all().await;
    world.config.finality = FinalitySource::Depth(4);

    //* When
    let err = world.run().await;

    //* Then
    let err = resume_error(err);
    assert!(
        matches!(err, ResumePointError::Behind { .. }),
        "the settled block should be too new, not {err:?}"
    );
    assert_eq!(world.read_all().await, before, "nothing is written");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_below_the_depth_while_stopped_equals_the_new_chain() {
    //* Given
    let mut world = World::new(&[1; 8]);
    world.config.finality = FinalitySource::Depth(2);
    world.run_to_head().await;
    world.node.change(|chain| chain.fork(6, &[2; 7]));

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_another_extractor_on_the_tables_goes_on_after_a_conflict() {
    //* Given
    let world = World::new(&[1, 2]);
    let mine = async {
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_secs(7)).await;
            world.node.change(|chain| chain.mine(1));
        }
        world.node.change(|chain| chain.finalize(7));
        tokio::time::sleep(Duration::from_secs(20)).await;
    };

    //* When
    tokio::select! {
        err = world.run() => panic!("the first extractor should go on: {err:?}"),
        err = world.run() => panic!("the second extractor should go on: {err:?}"),
        () = mine => {}
    }

    //* Then
    world.run_to_head().await;
    world.assert_equals_chain().await;
    let retracted = world.read(Table::Blocks).await.retracted;
    assert!(
        retracted < 0,
        "one should have taken back what the other wrote"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_another_start_block_is_refused() {
    //* Given
    let mut world = World::new(&[1, 2]);
    world.run_to_head().await;
    let before = world.read_all().await;
    world.node.change(|chain| chain.finalize(2));
    world.config.start_block = BlockNum::new(1);

    //* When
    let err = world.run().await;

    //* Then
    let err = err.prepare_error();
    assert!(matches!(err, PrepareError::Create(_)), "got {err:?}");
    assert_eq!(world.read_all().await, before, "nothing is written");
}
