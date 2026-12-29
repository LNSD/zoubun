//! A node that fails, lags, or answers with what cannot be.

use std::{
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
};

use zoubun_diff::chain::{
    OpenError,
    TailError,
};
use zoubun_extractor_evm_rpc::{
    StartError,
    TableError,
    rpc::Inline,
};
use zoubun_extractor_evm_rpc_testing::node::{
    Ask,
    Fault,
};
use zoubun_schema::block::BlockNum;

use crate::world::World;

#[tokio::test(start_paused = true)]
async fn run_with_faults_that_pass_stores_each_row_once() {
    let passing = [
        Fault::Hang,
        Fault::Unreachable,
        Fault::Refuse(-32005),
        Fault::NoReceipts,
        Fault::ShortReceipts,
        Fault::OtherReceipts,
        Fault::NoBlock,
    ];
    for fault in passing {
        //* Given
        let world = World::new(&[1, 2, 3, 1]);
        world.node.fail(Ask::Receipts(2), 3, fault);
        world.node.fail(Ask::Block(3), 2, fault);
        world.node.fail(Ask::Latest, 1, fault);

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        for stored in world.read_all().await {
            assert_eq!(stored.retracted, 0, "nothing is taken back after {fault:?}");
            assert_eq!(
                stored.head.get(),
                6,
                "each block is one commit after {fault:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_that_stays_incomplete_stops_before_it() {
    let lasting = [
        (Fault::ShortReceipts, "3 transactions and 2 receipts"),
        (Fault::OtherReceipts, "is not that of the transaction"),
        (Fault::NoReceipts, "but not its receipts"),
    ];
    for (fault, message) in lasting {
        //* Given
        let world = World::new(&[1, 2, 3, 1]);
        world.node.fail(Ask::Receipts(3), usize::MAX, fault);

        //* When
        let err = world.run().await;

        //* Then
        assert!(err.describe().contains(message), "got {}", err.describe());
        let err = err.table_error();
        assert!(
            matches!(err, TableError::Tail(TailError::Block(_))),
            "got {err:?}"
        );
        let [_, transactions, logs] = world.read_all().await;
        assert!(transactions.position <= 3, "block 3 is not passed");
        assert!(logs.position <= 3, "block 3 is not passed");
        world.node.calm();
        world.run_to_head().await;
        world.assert_equals_chain().await;
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_reply_that_makes_no_sense_stops_at_once() {
    let senseless = [
        (Fault::Garbage, "is not JSON-RPC"),
        (Fault::NoHash, "is malformed"),
        (Fault::LostAnswer, "unanswered"),
        (Fault::Forbidden, "the connection broke"),
        (Fault::Refuse(-32601), "with code -32601: refused"),
    ];
    for (fault, message) in senseless {
        //* Given
        let world = World::new(&[1, 2, 3]);
        world.node.fail(Ask::Receipts(2), 1, fault);

        //* When
        let err = world.run().await;

        //* Then
        assert!(err.describe().contains(message), "got {}", err.describe());
        world.run_to_head().await;
        world.assert_equals_chain().await;
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_missing_below_the_head_leaves_no_gap() {
    //* Given
    let world = World::new(&[1; 6]);
    // Without receipts in the batch, the tail is told that there is no block, and reads on above it.
    world.node.fail(Ask::Block(2), 5, Fault::NoBlock);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_node_on_another_chain_creates_no_table() {
    //* Given
    let mut world = World::new(&[1]);
    world.config.chain_id = 10;

    //* When
    let err = world.run().await;

    //* Then
    let expected = StartError::OtherChain {
        reported: 1,
        configured: 10,
    };
    assert_eq!(
        err.describe(),
        expected.to_string(),
        "the chain should be refused"
    );
    assert_eq!(world.node.asked(), [Ask::ChainId], "nothing else is asked");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_start_block_that_is_not_final_stores_nothing() {
    //* Given
    let mut world = World::new(&[1; 4]);
    world.config.start_block = BlockNum::new(3);

    //* When
    let err = world.run().await;

    //* Then
    let err = err.table_error();
    assert!(
        matches!(err, TableError::Open(OpenError::NotFinal { .. })),
        "block 3 should not be final, not {err:?}"
    );
    for stored in world.read_all().await {
        assert_eq!(stored.head.get(), 1, "a table holds only its creation");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_limit_on_requests_never_has_more_open() {
    for limit in [1, 2, 7] {
        //* Given
        let mut world = World::new(&[1; 12]);
        world.options.max_requests = NonZeroUsize::new(limit).expect("the limit is non-zero");
        world.node.fail(Ask::Block(5), 1, Fault::Hang);
        world.node.change(|chain| chain.finalize(9));

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        assert_eq!(world.node.most_open(), limit, "the limit is used and kept");
    }
}

#[tokio::test(start_paused = true)]
async fn run_when_dropped_at_any_time_loses_nothing() {
    //* Given
    let mut world = World::new(&[2; 12]);
    // Turns say nothing of how far another thread is.
    world.options.decode_pool = Arc::new(Inline);
    world.node.change(|chain| chain.finalize(9));

    //* When
    for _ in 0..40 {
        // No clock runs while the extractor has something to do, so turns are counted instead.
        let turns = async {
            for _ in 0..60 {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            err = world.run() => panic!("the extractor should go on: {err:?}"),
            () = turns => {}
        }
    }

    //* Then
    world.run_for(Duration::from_secs(5)).await;
    world.run_to_head().await;
    world.assert_equals_chain().await;
}
