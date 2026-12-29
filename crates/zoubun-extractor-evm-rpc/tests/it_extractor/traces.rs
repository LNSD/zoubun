//! The table of traces: when it is asked for, what is in it, and which answers are refused.

use std::time::Duration;

use bytes::Bytes;
use zoubun_extractor_evm_rpc::{
    StartError,
    TableError,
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
    Stop,
    World,
    size,
};

/// Enough transactions for every kind of call tree of the scripted chain.
const EVERY_TREE: usize = 7;

/// A world with the default tables and `traces`.
fn with_traces(transactions: &[usize]) -> World {
    let mut world = World::new(transactions);
    world.config.tables.push(traces());
    world
}

fn times_asked(world: &World, ask: Ask) -> usize {
    let asked = world.node.asked().into_iter();
    asked.filter(|asked| *asked == ask).count()
}

#[tokio::test(start_paused = true)]
async fn run_with_traces_stores_every_kind_of_entry_beside_the_other_tables() {
    let default = with_traces(&[]).config.tables;
    for tables in [default, vec![traces()]] {
        //* Given
        let mut world = World::new(&[0, EVERY_TREE, 1, 13, EVERY_TREE, 2]);
        world.config.tables = tables;
        // Several blocks in one request, so an answer could be taken for that of another block.
        world.node.change(|chain| chain.finalize(5));
        world.config.backfill.request_blocks = size(3);

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        for number in 0..=6 {
            let times = times_asked(&world, Ask::Traces(number));
            assert_eq!(times, 1, "the traces of {number} are asked for once");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_traces_replaced_by_a_fork_takes_back_each_row_once() {
    //* Given
    let world = with_traces(&[1, EVERY_TREE, EVERY_TREE]);
    let replaced = world.node.chain(|chain| {
        let blocks = [2, 3].map(|number| chain.now().block(number).cloned());
        blocks.map(|block| block.expect("the block should be there"))
    });
    let fork = async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        let before = world.read("traces").await;
        world
            .node
            .change(|chain| chain.fork(2, &[EVERY_TREE, EVERY_TREE, 0]));
        // The node behind the same URL still has the traces of the old block.
        world.node.fail(Ask::Traces(2), 2, Fault::OtherTraces);
        world.node.forget();
        before
    };

    //* When
    let ((), before) = tokio::join!(world.run_to([5; 4]), fork);

    //* Then
    world.assert_equals_chain().await;
    let rows = replaced.iter().map(|block| block.traces.len() as i64);
    let after = world.read("traces").await;
    assert_eq!(before.position, 4, "the old branch was stored");
    assert_eq!(before.retracted, 0, "nothing was replaced yet");
    assert_eq!(
        after.retracted,
        -rows.sum::<i64>(),
        "each old row is taken back once"
    );
    assert_eq!(
        after.inserted + after.retracted,
        after.content.len() as i64,
        "no row was written for a refused answer"
    );
    let times = times_asked(&world, Ask::Traces(2));
    assert!(times >= 3, "both wrong answers are read again, not {times}");
    world.node.chain(|chain| {
        for number in [2, 3] {
            let block = chain.now().block(number);
            let traces = &block.expect("the block should be there").traces;
            let undone = traces
                .iter()
                .filter(|row| !row.status && row.error.is_none());
            assert_eq!(undone.count(), 4, "calls under a reverted one are compared");
        }
    });
}

#[tokio::test(start_paused = true)]
async fn run_without_a_table_of_traces_neither_asks_for_them_nor_creates_one() {
    //* Given
    let world = World::new(&[1, EVERY_TREE]);

    //* When
    world.run_to_head().await;

    //* Then
    let asked = world.node.asked().into_iter();
    let mut traces = asked.filter(|ask| matches!(ask, Ask::Traces(_) | Ask::TracesOfLatest));
    assert_eq!(traces.next(), None, "no traces are asked for");
    let mut names = world.table_names().await;
    names.sort();
    assert_eq!(names, ["blocks", "logs", "transactions"]);
}

#[tokio::test(start_paused = true)]
async fn run_with_a_node_that_refuses_traces_stops_before_any_table() {
    // The method is unknown, is not part of the plan of the user, and fails for another reason.
    for code in [-32601, -32600, -32000] {
        //* Given
        let world = with_traces(&[1, 2]);
        world
            .node
            .fail(Ask::TracesOfLatest, usize::MAX, Fault::Refuse(code));

        //* When
        let stop = world.run().await;

        //* Then
        let text = stop.describe();
        assert!(
            matches!(stop, Stop::AtStart(StartError::Traces(_))),
            "got {text}"
        );
        assert!(
            text.contains(&format!("refused 'trace_block' with code {code}")),
            "got {text}"
        );
        assert!(!world.has_tables().await, "no table is created");
        assert_eq!(
            world.node.asked(),
            [Ask::ChainId, Ask::TracesOfLatest],
            "no block is asked for"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_newest_block_without_traces_yet_starts() {
    //* Given
    let world = with_traces(&[1, 2]);
    world
        .node
        .fail(Ask::TracesOfLatest, usize::MAX, Fault::NoTraces);

    //* When
    world.run_to_head().await;

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_traces_that_are_wrong_for_a_moment_stores_each_row_once() {
    for fault in [Fault::OtherTraces, Fault::OnlyRewards, Fault::NoTraces] {
        //* Given
        let world = with_traces(&[1, 2, 3, 1]);
        world.node.fail(Ask::Traces(3), 3, fault);

        //* When
        world.run_to_head().await;

        //* Then
        world.assert_equals_chain().await;
        assert_eq!(
            times_asked(&world, Ask::Traces(3)),
            4,
            "each wrong answer is read again after {fault:?}"
        );
        for stored in world.read_every().await {
            assert_eq!(stored.retracted, 0, "nothing is taken back after {fault:?}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_traces_that_stay_wrong_stops_before_the_block() {
    let lasting = [
        (Fault::OtherTraces, "is of another block"),
        (Fault::OnlyRewards, "no trace is of one of them"),
        (Fault::NoTraces, "but not its traces"),
    ];
    for (fault, message) in lasting {
        //* Given
        let world = with_traces(&[1, 2, 3, 1]);
        world.node.fail(Ask::Traces(3), usize::MAX, fault);

        //* When
        let stop = world.run().await;

        //* Then
        let text = stop.describe();
        assert!(text.contains(message), "got {text}");
        let err = stop.table_error();
        assert!(matches!(err, TableError::Tail(_)), "got {err:?}");
        let stored = world.read("traces").await;
        assert!(stored.position <= 3, "block 3 is not passed");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_gone_before_it_is_read_goes_on_with_the_chain() {
    //* Given
    let world = with_traces(&[1, 2, 3, 1]);
    // The head was read when the upper two go. The node then has no block 3, and refuses its traces
    // where it answers `null` to the other calls.
    world.node.change_at(Ask::Block(3), |chain| {
        chain.fork(2, &[]);
    });
    let mine = async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        world.node.change(|chain| chain.mine(EVERY_TREE));
    };

    //* When
    tokio::join!(world.run_to([4; 4]), mine);

    //* Then
    world.assert_equals_chain().await;
}

/// The scripted node, except that it refuses the traces of a block it lacks with a general code and
/// not the one for what is not found.
struct GeneralRefusal(ScriptedNode);

impl Transport for GeneralRefusal {
    async fn send(&self, body: Bytes) -> Result<Bytes, TransportError> {
        let reply = self.0.send(body).await?;
        let reply = std::str::from_utf8(&reply).expect("a reply should be text");
        Ok(reply.replace("-32001", "-32000").into())
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_block_gone_and_its_traces_refused_by_a_general_code_goes_on() {
    //* Given
    let world = with_traces(&[1, 2, 3, 1]);
    // As above. Only the missing block tells that the refusal is about it.
    world.node.change_at(Ask::Block(3), |chain| {
        chain.fork(2, &[]);
    });
    let mine = async {
        tokio::time::sleep(Duration::from_secs(10)).await;
        world.node.change(|chain| chain.mine(EVERY_TREE));
    };
    let node = GeneralRefusal(world.node.clone());

    //* When
    tokio::join!(world.run_through_to(node, [4; 4]), mine);

    //* Then
    world.assert_equals_chain().await;
}
