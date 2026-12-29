//! A node that is out of reach for longer than a request is repeated.

use std::time::Duration;

use bytes::Bytes;
use zoubun_extractor_evm_rpc::{
    BackfillError,
    rpc::{
        Transport,
        TransportError,
    },
};
use zoubun_extractor_evm_rpc_testing::{
    node::{
        Ask,
        Fault,
        ScriptedNode,
    },
    tables::traces,
};

use crate::world::{
    World,
    size,
};

/// Longer than all retries of one request, and than several restarts.
const OUTAGE: Duration = Duration::from_secs(60);

/// Blocks 0 to 19 in two ranges of 10, and a tail that starts at block 20 and is at 23.
fn world_with_history() -> World {
    let world = World::new(&[1; 23]);
    world.node.change(|chain| chain.finalize(20));
    world
}

fn times_asked(world: &World, ask: Ask) -> usize {
    let asked = world.node.asked().into_iter();
    asked.filter(|asked| *asked == ask).count()
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_of_history_out_of_reach_goes_on_and_takes_nothing_back() {
    for fault in [Fault::Unreachable, Fault::Hang, Fault::Refuse(-32005)] {
        //* Given
        let world = world_with_history();
        // More than three rounds of retries.
        world.node.fail(Ask::Block(5), 25, fault);
        let later = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            world.node.change(|chain| chain.mine(1));
            tokio::time::sleep(Duration::from_secs(5)).await;
            world.read("blocks").await
        };

        //* When
        let run = async {
            tokio::select! {
                err = world.run() => panic!("the extractor should go on: {err:?}"),
                () = async {
                    tokio::time::sleep(OUTAGE).await;
                    while world.read("logs").await.position != 25 {
                        tokio::time::sleep(OUTAGE).await;
                    }
                } => {}
            }
        };
        let ((), during) = tokio::join!(run, later);

        //* Then
        // Block 4 is stored when the first request gives up, and no later.
        let below = during.position as i64;
        assert!((4..=5).contains(&below), "block 5 is not passed: {below}");
        assert_eq!(
            during.inserted,
            below + 10 + 5,
            "all else goes on, with {fault:?}"
        );
        world.assert_equals_chain().await;
        for stored in world.read_all().await {
            assert_eq!(stored.retracted, 0, "no row is taken back after {fault:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_node_out_of_reach_takes_back_the_unsettled_once() {
    //* Given
    let world = world_with_history();
    // Until the node is back.
    world.node.fail(Ask::Block(5), usize::MAX, Fault::Hang);
    let outage = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        let before = world.read_all().await;
        world.node.cut_off();
        tokio::time::sleep(OUTAGE).await;
        world.node.calm();
        before
    };

    //* When
    let ((), before) = tokio::join!(world.run_to_head(), outage);

    //* Then
    world.assert_equals_chain().await;
    for (before, stored) in before.iter().zip(world.read_all().await) {
        assert_eq!(before.position, 4, "the backfill should not be done");
        // The range that waits is not touched, and hands on block 4 when the node is gone.
        assert!(
            before.unsettled > 0,
            "there should be something to take back"
        );
        let undone = -stored.retracted;
        assert!(
            (before.unsettled..=before.unsettled + 1).contains(&undone),
            "{undone} rows are taken back, of {}",
            before.unsettled
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_the_head_out_of_reach_goes_on_from_the_newest_final_commit() {
    //* Given
    let world = World::new(&[1; 20]);
    world.node.change(|chain| chain.finalize(20));
    let outage = async {
        // The history is done by then, so nothing of it follows an unsettled block.
        tokio::time::sleep(Duration::from_secs(5)).await;
        world
            .node
            .change(|chain| (0..3).for_each(|_| chain.mine(1)));
        tokio::time::sleep(Duration::from_secs(5)).await;
        world.node.change(|chain| chain.finalize(22));
        world.node.fail(Ask::Latest, 30, Fault::Unreachable);
        tokio::time::sleep(Duration::from_secs(1)).await;
        world.node.change(|chain| chain.mine(1));
    };

    //* When
    tokio::join!(world.run_to_head_of(24), outage);

    //* Then
    world.assert_equals_chain().await;
    // One transaction with two logs.
    let retracted = world.read_all().await.map(|stored| stored.retracted);
    assert_eq!(retracted, [-1, -1, -2], "only block 23 is taken back, once");
}

/// Reaches nobody from second 20 to 80, and then `lagging` up to second 140. Else it is `node`.
struct Failover {
    begin: tokio::time::Instant,
    node: ScriptedNode,
    lagging: ScriptedNode,
}

/// The node is down
#[derive(Debug, thiserror::Error)]
#[error("the node is down")]
struct Down;

impl Transport for Failover {
    async fn send(&self, body: Bytes) -> Result<Bytes, TransportError> {
        match self.begin.elapsed().as_secs() {
            20..80 => Err(TransportError::transient(Down)),
            80..140 => self.lagging.send(body).await,
            _ => self.node.send(body).await,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_node_back_behind_the_settled_block_waits_until_it_caught_up() {
    //* Given
    let world = world_with_history();
    // The same chain up to block 21.
    let lagging = ScriptedNode::new(1, 7);
    lagging.change(|chain| (0..21).for_each(|_| chain.mine(1)));
    lagging.change(|chain| chain.finalize(18));
    let transport = Failover {
        begin: tokio::time::Instant::now(),
        node: world.node.clone(),
        lagging: lagging.clone(),
    };
    let watch = async {
        tokio::time::sleep(Duration::from_secs(79)).await;
        let before = world.read_all().await;
        tokio::time::sleep(Duration::from_secs(60)).await;
        let during = world.read_all().await;
        world.node.change(|chain| chain.mine(1));
        tokio::time::sleep(OUTAGE).await;
        (before, during)
    };

    //* When
    let (before, during) = tokio::select! {
        err = world.run_through(transport) => panic!("the extractor should wait: {err:?}"),
        seen = watch => seen,
    };

    //* Then
    assert!(
        lagging.asked().contains(&Ask::Finalized),
        "the node that is behind should be asked"
    );
    assert_eq!(before[0].position, 24, "all is read before the outage");
    assert_eq!(
        during, before,
        "nothing is written while the node is behind"
    );
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_late_block_keeps_asking_up_to_the_reorder_bound() {
    //* Given
    let mut world = world_with_history();
    world.config.backfill.partitions = size(1);
    world.config.backfill.requests = size(2);
    world.config.backfill.reorder_blocks = 7;
    world.node.delay(Ask::Block(2), Duration::from_secs(20));

    //* When
    let ((), asked) = tokio::join!(world.run_to_head(), async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        [9, 10].map(|number| times_asked(&world, Ask::Block(number)))
    });

    //* Then
    assert_eq!(asked, [1, 0], "7 blocks may wait for block 2");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_several_blocks_in_one_request_stores_each_row_once() {
    //* Given
    let mut world = world_with_history();
    world.config.backfill.request_blocks = size(3);
    world.config.backfill.reorder_blocks = 9;
    world.node.fail(Ask::Receipts(4), 10, Fault::Unreachable);
    world.node.fail(Ask::Receipts(13), 2, Fault::ShortReceipts);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
    for stored in world.read_all().await {
        assert_eq!(stored.retracted, 0, "nothing is taken back");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_lost_stage_stops_and_does_not_pass_the_block() {
    //* Given
    let world = world_with_history();
    world.node.fail(Ask::Block(5), 1, Fault::Panic);

    //* When
    let err = world.run().await;

    //* Then
    let err = err.backfill_error();
    assert!(matches!(err, BackfillError::Stage(_)), "got {err:?}");
    for stored in world.read_all().await {
        assert!(stored.position <= 5, "block 5 is not called read");
    }
    world.run_to_head().await;
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_reply_in_the_history_that_makes_no_sense_stops_at_once() {
    //* Given
    let world = world_with_history();
    world.node.delay(Ask::Block(2), OUTAGE);
    world.node.fail(Ask::Block(3), 1, Fault::Garbage);
    let begin = tokio::time::Instant::now();

    //* When
    let err = world.run().await;

    //* Then
    let err = err.backfill_error();
    assert!(matches!(err, BackfillError::Read(_)), "got {err:?}");
    assert_eq!(begin.elapsed(), Duration::ZERO, "nothing is waited for");
    assert_eq!(
        times_asked(&world, Ask::Block(3)),
        1,
        "it is not asked again"
    );
}

#[tokio::test(start_paused = true)]
async fn run_with_the_check_for_traces_out_of_reach_at_a_restart_goes_on() {
    //* Given
    let mut world = World::new(&[1, 2, 3]);
    world.config.tables.push(traces());
    let outage = async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        world.node.forget();
        // The poll fails with all its retries, so the tables are opened again. Then the check fails
        // for longer than its own retries.
        world.node.fail(Ask::Latest, 7, Fault::Unreachable);
        world.node.fail(Ask::TracesOfLatest, 10, Fault::Unreachable);
        world.node.change(|chain| chain.mine(1));
    };

    //* When
    tokio::join!(world.run_to([5; 4]), outage);

    //* Then
    world.assert_equals_chain().await;
    assert_eq!(
        times_asked(&world, Ask::TracesOfLatest),
        11,
        "the first answer comes after ten failures"
    );
}
