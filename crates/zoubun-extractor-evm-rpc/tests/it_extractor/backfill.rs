//! The history of a chain, read and committed beside its newest blocks.

use std::time::Duration;

use zoubun_extractor_evm_rpc::{
    BackfillError,
    Table,
    TableError,
};
use zoubun_extractor_evm_rpc_testing::node::{
    Ask,
    Fault,
};
use zoubun_schema::block::BlockNum;

use crate::world::{
    TABLES,
    World,
    size,
};

/// Long enough for everything that nothing holds back.
const A_WHILE: Duration = Duration::from_secs(10);

/// Blocks 0 to 19 in two ranges of 10, and a tail that starts at block 20. The head is at 23, and
/// block 20 is final. Each block but the first has one transaction, with two logs.
fn world_with_history() -> World {
    let world = World::new(&[1; 23]);
    world.node.change(|chain| chain.finalize(20));
    world
}

/// The numbers of the blocks that were asked for.
fn asked(world: &World) -> Vec<u64> {
    let asked = world.node.asked().into_iter();
    asked
        .filter_map(|ask| match ask {
            Ask::Block(number) => Some(number),
            _ => None,
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn run_with_a_late_block_commits_the_other_range_and_the_tail_before_it() {
    //* Given
    let world = world_with_history();
    world.node.delay(Ask::Block(5), Duration::from_secs(20));

    //* When
    let ((), early) = tokio::join!(world.run_to_head(), async {
        tokio::time::sleep(A_WHILE).await;
        world.read(Table::Blocks).await
    });

    //* Then
    assert_eq!(early.position, 4, "blocks 4 and 5 are one commit");
    assert_eq!(
        early.inserted,
        4 + 10 + 4,
        "the second range and the tail are stored"
    );
    world.assert_equals_chain().await;
    for stored in world.read_all().await {
        assert_eq!(stored.retracted, 0, "nothing was taken back");
        assert_eq!(
            stored.head.get(),
            1 + 10 + 4,
            "two blocks of history are one commit"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_during_the_backfill_changes_only_the_tail() {
    //* Given
    let world = world_with_history();
    world.node.delay(Ask::Block(5), Duration::from_secs(20));
    let fork = async {
        tokio::time::sleep(A_WHILE).await;
        world.node.change(|chain| chain.fork(2, &[2, 2, 2]));
        tokio::time::sleep(Duration::from_secs(5)).await;
        world.read(Table::Blocks).await
    };

    //* When
    let ((), forked) = tokio::join!(world.run_to_head_of(24), fork);

    //* Then
    assert_eq!(forked.position, 4, "the backfill is not done");
    assert_eq!(
        forked.retracted, -2,
        "blocks 22 and 23 are taken back beside it"
    );
    world.assert_equals_chain().await;
    let blocks = world.read(Table::Blocks).await;
    assert_eq!(blocks.retracted, -2, "no block of history is taken back");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_backfill_after_an_unsettled_tail_keeps_the_settled_mark() {
    //* Given
    let world = world_with_history();
    world.node.delay(Ask::Block(5), Duration::from_secs(20));

    //* When
    let ((), early) = tokio::join!(world.run_to_head(), async {
        tokio::time::sleep(A_WHILE).await;
        world.read_all().await
    });

    //* Then
    for (early, stored) in early.iter().zip(world.read_all().await) {
        assert!(
            early.head > early.settled,
            "the tail is ahead of what is final"
        );
        assert_eq!(stored.head.get(), early.head.get() + 3, "history went on");
        assert_eq!(stored.settled, early.settled, "and settled nothing");
    }
}

#[tokio::test(start_paused = true)]
async fn run_after_a_stop_during_the_backfill_reads_only_what_is_missing() {
    //* Given
    let world = world_with_history();
    // Nothing above the first block of the tail, so all is settled.
    world.node.change(|chain| chain.finalize(23));
    world.node.fail(Ask::Block(5), usize::MAX, Fault::Hang);
    world.run_for(A_WHILE).await;
    let before = world.read_all().await;
    world.node.calm();
    world.node.forget();

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    let mut asked = asked(&world);
    asked.sort_unstable();
    asked.dedup();
    // Ranges of 12 and 11 blocks. Of block 23 only the link is read again.
    assert_eq!(asked, (4..12).chain([23]).collect::<Vec<_>>());
    for (before, stored) in before.iter().zip(world.read_all().await) {
        assert_eq!(before.head, before.settled, "everything was settled");
        assert_eq!(stored.retracted, 0, "nothing is taken back");
        assert_eq!(
            stored.head.get(),
            before.head.get() + 4,
            "only blocks 4 to 11 are new"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_after_a_stop_and_a_fork_during_the_backfill_takes_back_the_unsettled_once() {
    //* Given
    let world = world_with_history();
    // The second range goes on after the tail has passed what is final.
    world.node.delay(Ask::Block(12), Duration::from_secs(3));
    world.node.fail(Ask::Block(5), usize::MAX, Fault::Hang);
    world.run_for(A_WHILE).await;
    let before = world.read_all().await;
    world.node.calm();
    world.node.change(|chain| chain.fork(2, &[2, 2, 2]));

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    for (before, stored) in before.iter().zip(world.read_all().await) {
        assert!(
            before.unsettled > 0,
            "there should be something to take back"
        );
        assert_eq!(
            stored.retracted, -before.unsettled,
            "each row is taken back once"
        );
    }
    assert!(
        before[0].unsettled > 3,
        "also history that came after the tail"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_history_that_does_not_lead_to_the_next_range_stops() {
    //* Given
    let mut world = world_with_history();
    // The tail would see the change first.
    world.config.poll_interval = Duration::from_secs(3600);
    (0..5).for_each(|number| world.node.fail(Ask::Block(number), 3, Fault::Unreachable));
    let change = async {
        // The first range is asked for again after that, and so is all from another chain.
        tokio::time::sleep(Duration::from_millis(600)).await;
        let read = world.read(Table::Blocks).await;
        assert_eq!(
            read.position, 0,
            "nothing of the first range should be read"
        );
        assert_eq!(read.inserted, 10 + 4, "all else should be");
        world
            .node
            .change(|chain| chain.fork_below_finalized(23, &[1; 23]));
    };

    //* When
    let (err, ()) = tokio::join!(world.run(), change);

    //* Then
    let err = err.table_error();
    assert!(matches!(err, TableError::Seam(_)), "got {err:?}");
    let blocks = world.read(Table::Blocks).await;
    assert!(
        blocks.position < 10,
        "the last commit of the range is not made"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_replies_in_reverse_order_commits_in_the_order_of_the_chain() {
    //* Given
    let mut world = world_with_history();
    world.config.backfill.partitions = size(1);
    world.config.backfill.requests = size(8);
    world.config.backfill.reorder_blocks = 8;
    for number in 0..8 {
        let delay = Duration::from_secs(20 - number);
        world.node.delay(Ask::Block(number), delay);
    }

    //* When
    let ((), positions) = tokio::join!(world.run_to_head(), async {
        // Block 7 is answered after 13 seconds, and block 0 after 20.
        tokio::time::sleep(Duration::from_secs(19)).await;
        world.read_all().await.map(|stored| stored.position)
    });

    //* Then
    assert_eq!(positions, [0; 3], "nothing overtakes block 0");
    world.assert_equals_chain().await;
    for stored in world.read_all().await {
        assert_eq!(stored.retracted, 0, "each row is stored once");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_late_block_asks_for_those_after_it() {
    //* Given
    let mut world = world_with_history();
    world.config.backfill.partitions = size(1);
    world.node.delay(Ask::Block(2), Duration::from_secs(20));

    //* When
    let ((), (asked, blocks)) = tokio::join!(world.run_to_head(), async {
        tokio::time::sleep(A_WHILE).await;
        (asked(&world), world.read(Table::Blocks).await)
    });

    //* Then
    assert_eq!(blocks.position, 2, "blocks 0 and 1 are stored");
    assert!(asked.contains(&6), "4 blocks may wait for block 2");
    assert!(!asked.contains(&7), "and no more");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_faults_that_pass_in_the_history_stores_each_row_once() {
    let passing = [
        Fault::Hang,
        Fault::Unreachable,
        Fault::NoBlock,
        Fault::NoReceipts,
        Fault::ShortReceipts,
        Fault::OtherReceipts,
    ];
    for fault in passing {
        //* Given
        let world = world_with_history();
        world.node.fail(Ask::Block(3), 3, fault);
        world.node.fail(Ask::Receipts(14), 3, fault);

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        for stored in world.read_all().await {
            assert_eq!(stored.retracted, 0, "nothing is taken back after {fault:?}");
            assert_eq!(
                stored.head.get(),
                15,
                "no commit is made twice after {fault:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_of_history_that_stays_incomplete_stops_before_it() {
    //* Given
    let world = world_with_history();
    world
        .node
        .fail(Ask::Receipts(3), usize::MAX, Fault::ShortReceipts);

    //* When
    let err = world.run().await;

    //* Then
    let err = err.backfill_error();
    assert!(matches!(err, BackfillError::Read(_)), "got {err:?}");
    for stored in world.read_all().await {
        assert!(stored.position <= 3, "block 3 is not passed");
    }
    world.node.calm();
    world.run_to_head().await;
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_request_that_fails_in_its_middle_stops_before_that_block() {
    //* Given
    let mut world = world_with_history();
    world.config.backfill.request_blocks = size(3);
    // One request asks for blocks 3 to 5.
    world
        .node
        .fail(Ask::Receipts(4), usize::MAX, Fault::ShortReceipts);

    //* When
    let err = world.run().await;

    //* Then
    let err = err.backfill_error();
    assert!(matches!(err, BackfillError::Read(_)), "got {err:?}");
    for stored in world.read_all().await {
        assert!(stored.position <= 4, "block 4 is not passed");
    }
    world.node.calm();
    world.run_to_head().await;
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_stalled_store_stops_asking_and_loses_nothing() {
    //* Given
    let mut world = World::new(&[1; 120]);
    world.config.backfill.partitions = size(1);
    world.node.change(|chain| chain.finalize(120));
    let highest = || {
        asked(&world)
            .into_iter()
            .filter(|number| *number < 120)
            .max()
    };
    let stall = async {
        while asked(&world).len() < 20 {
            tokio::task::yield_now().await;
        }
        // One table is enough to hold back the reading that all share.
        world.store.stall(&["logs"]);
        tokio::time::sleep(A_WHILE).await;
        let early = highest();
        tokio::time::sleep(A_WHILE).await;
        let seen = (early, highest(), world.read(Table::Logs).await.position);
        world.store.stall(&[]);
        seen
    };

    //* When
    let ((), (early, late, committed)) = tokio::join!(world.run_to_head_of(120), stall);

    //* Then
    assert_eq!(early, late, "nothing new is asked for");
    let asked = late.expect("history should be asked for");
    // Three commits of 2 blocks: with the store, waiting for it, and being handed on. One that is
    // not full. A queue of 2, and the block that is due. Then the 4 that may wait for a lower one.
    let most = 3 * 2 + 1 + 2 + 1 + 4;
    assert!(
        asked <= committed + most,
        "block {asked} is asked for, {committed} is next"
    );
    assert!(asked < 119, "the history should not fit into the queues");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_start_block_at_the_final_one_has_no_history() {
    //* Given
    let mut world = world_with_history();
    world.config.start_block = BlockNum::new(20);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    for table in TABLES {
        let stored = world.read(table).await;
        assert_eq!(stored.head.get(), 1 + 4, "{table} has one commit per block");
    }
}
