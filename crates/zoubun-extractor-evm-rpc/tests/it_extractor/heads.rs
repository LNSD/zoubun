//! A subscription that tells of new heads, and one that fails to.

use std::{
    sync::Arc,
    time::Duration,
};

use tokio::time::Instant;
use zoubun_extractor_evm_rpc::rpc;
use zoubun_extractor_evm_rpc_testing::{
    heads::{
        Attempt,
        ScriptedHeads,
    },
    logs::Logs,
    node::{
        Ask,
        Fault,
    },
};

use crate::world::World;

/// Longer than any test waits, so that only a notification can end the wait.
const NEVER: Duration = Duration::from_secs(100_000);

/// Enough for the start, and for all there is to read.
const SETTLED: Duration = Duration::from_secs(10);

/// The longest wait between two attempts, without what is added at random.
const CEILING: Duration = Duration::from_secs(8);

/// Blocks 0 to 3, of which only the first is final.
fn world(heads: &ScriptedHeads, poll_interval: Duration) -> World {
    let mut world = World::new(&[1, 2, 3]);
    world.config.poll_interval = poll_interval;
    world.config.max_restart_delay = CEILING;
    world.options.new_heads = Some(Arc::new(heads.clone()));
    world
}

/// Runs the extractor for as long as `script` takes. It must not end before.
async fn run_during<T>(world: &World, script: impl Future<Output = T>) -> T {
    tokio::select! {
        err = world.run() => panic!("the extractor should go on: {err:?}"),
        result = script => result,
    }
}

/// How often the head was read.
fn looks(world: &World) -> usize {
    let asked = world.node.asked().into_iter();
    asked.filter(|asked| *asked == Ask::Latest).count()
}

fn gaps(attempts: &[Instant]) -> Vec<Duration> {
    attempts.windows(2).map(|pair| pair[1] - pair[0]).collect()
}

/// Replaces blocks 2 and 3 by three others.
fn fork(world: &World) {
    world.node.change(|chain| chain.fork(2, &[2, 0, 1]));
}

#[tokio::test(start_paused = true)]
async fn run_with_a_notification_stores_the_block_before_the_poll_is_due() {
    //* Given
    let heads = ScriptedHeads::new([], Attempt::Accept);
    let world = world(&heads, NEVER);
    let script = async {
        tokio::time::sleep(SETTLED).await;
        world.node.change(|chain| chain.mine(1));
        tokio::time::sleep(SETTLED).await;
        let before = world.read("blocks").await.position;
        heads.notify();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let after = world.read("blocks").await.position;
        fork(&world);
        heads.notify();
        tokio::time::sleep(Duration::from_secs(1)).await;
        (before, after)
    };

    //* When
    let (before, after) = run_during(&world, script).await;

    //* Then
    assert_eq!(before, 4, "nobody told of block 4 yet");
    assert_eq!(after, 5, "block 4 should not wait for the poll");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_silent_subscription_follows_a_fork_at_the_pace_of_the_poll() {
    for attempt in [Attempt::Accept, Attempt::Hang] {
        //* Given
        let heads = ScriptedHeads::new([], attempt);
        let world = world(&heads, Duration::from_secs(60));
        let script = async {
            tokio::time::sleep(SETTLED).await;
            fork(&world);
            tokio::time::sleep(SETTLED).await;
            let early = world.read("blocks").await;
            tokio::time::sleep(Duration::from_secs(45)).await;
            early
        };

        //* When
        let early = run_during(&world, script).await;

        //* Then
        assert_eq!(early.retracted, 0, "the poll is not due yet");
        world.assert_equals_chain().await;
        let blocks = world.read("blocks").await;
        assert_eq!(blocks.retracted, -2, "two blocks were replaced");
        assert_eq!(blocks.position, 5, "and three came");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_subscription_that_drops_again_and_again_follows_a_fork() {
    for attempt in [Attempt::AcceptAndClose, Attempt::Fail] {
        //* Given
        let heads = ScriptedHeads::new([], attempt);
        let world = world(&heads, Duration::from_secs(1));
        let script = async {
            tokio::time::sleep(SETTLED).await;
            fork(&world);
            tokio::time::sleep(SETTLED * 6).await;
        };

        //* When
        run_during(&world, script).await;

        //* Then
        world.assert_equals_chain().await;
        let blocks = world.read("blocks").await;
        assert_eq!(blocks.retracted, -2, "two blocks were replaced, once");
        let gaps = gaps(&heads.attempts());
        assert!(gaps.len() >= 5, "it should be tried again: {gaps:?}");
        // Each delay is doubled up to the ceiling, and up to as much again is added.
        for (gap, delay) in gaps.iter().zip([1, 2, 4, 8, 8]) {
            let delay = Duration::from_secs(delay);
            // A timer has the precision of a millisecond.
            let most = delay * 2 + Duration::from_millis(1);
            assert!(
                (delay..=most).contains(gap),
                "the delays should grow up to the ceiling: {gaps:?}"
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_notification_after_failures_begins_the_delays_anew() {
    //* Given
    let script = [Attempt::Fail; 4];
    let heads = ScriptedHeads::new(script, Attempt::Accept);
    let world = world(&heads, Duration::from_secs(1));
    let script = async {
        while heads.attempts().len() < 5 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        heads.notify();
        heads.break_off();
        let broken = Instant::now();
        tokio::time::sleep(SETTLED).await;
        broken
    };

    //* When
    let broken = run_during(&world, script).await;

    //* Then
    let attempts = heads.attempts();
    assert_eq!(attempts.len(), 6, "it should subscribe once more");
    let gap = attempts[5] - broken;
    assert!(gap <= Duration::from_millis(2001), "got {gap:?}");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_refused_subscription_warns_once_and_only_polls() {
    //* Given
    let (logs, _guard) = Logs::record();
    let heads = ScriptedHeads::new([], Attempt::Refuse);
    let world = world(&heads, Duration::from_secs(1));
    let script = async {
        tokio::time::sleep(SETTLED).await;
        // Long enough that all tables are opened again.
        world.node.fail(Ask::Latest, 12, Fault::Unreachable);
        tokio::time::sleep(SETTLED * 6).await;
        fork(&world);
        tokio::time::sleep(SETTLED * 6).await;
    };

    //* When
    run_during(&world, script).await;

    //* Then
    world.assert_equals_chain().await;
    let restarts = logs.with("starting it again");
    assert!(!restarts.is_empty(), "the tables should be opened again");
    assert_eq!(heads.attempts().len(), 1, "a refusal is final");
    let told = logs.with("new heads");
    assert_eq!(told.len(), 1, "and is told once: {told:?}");
    assert!(told[0].starts_with("WARN"), "got {told:?}");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_refusal_after_a_connection_subscribes_again() {
    //* Given
    let script = [Attempt::AcceptAndClose, Attempt::Refuse];
    let heads = ScriptedHeads::new(script, Attempt::Accept);
    let world = world(&heads, NEVER);
    let script = async {
        tokio::time::sleep(SETTLED).await;
        world.node.change(|chain| chain.mine(1));
        heads.notify();
        tokio::time::sleep(SETTLED).await;
    };

    //* When
    run_during(&world, script).await;

    //* Then
    assert_eq!(heads.attempts().len(), 3, "only the first refusal is final");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_subscription_that_never_answers_gives_the_attempt_up() {
    //* Given
    let heads = ScriptedHeads::new([Attempt::Hang], Attempt::Accept);
    let mut world = world(&heads, NEVER);
    world.options.timeout = Duration::from_secs(5);
    let script = async {
        tokio::time::sleep(SETTLED).await;
        world.node.change(|chain| chain.mine(1));
        heads.notify();
        tokio::time::sleep(SETTLED).await;
    };

    //* When
    run_during(&world, script).await;

    //* Then
    let gaps = gaps(&heads.attempts());
    assert_eq!(gaps.len(), 1, "the second attempt should be accepted");
    assert!(gaps[0] >= Duration::from_secs(6), "got {gaps:?}");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_many_notifications_during_a_tick_ticks_once_more() {
    //* Given
    let heads = ScriptedHeads::new([], Attempt::Accept);
    let world = world(&heads, NEVER);
    let script = async {
        tokio::time::sleep(SETTLED).await;
        world.node.delay(Ask::Latest, Duration::from_secs(5));
        world.node.forget();
        heads.notify();
        for _ in 0..20 {
            tokio::time::sleep(Duration::from_millis(100)).await;
            heads.notify();
        }
        let during = looks(&world);
        tokio::time::sleep(SETTLED * 10).await;
        during
    };

    //* When
    let during = run_during(&world, script).await;

    //* Then
    assert_eq!(during, 1, "one tick at a time");
    assert_eq!(looks(&world), 2, "all others make one tick");
}

#[tokio::test(start_paused = true)]
async fn run_with_a_notification_for_an_unserved_block_writes_nothing() {
    //* Given
    let heads = ScriptedHeads::new([], Attempt::Accept);
    let world = world(&heads, NEVER);
    let script = async {
        tokio::time::sleep(SETTLED).await;
        let before = world.read_all().await;
        world.node.forget();
        heads.notify();
        tokio::time::sleep(SETTLED).await;
        before
    };

    //* When
    let before = run_during(&world, script).await;

    //* Then
    assert_eq!(world.node.asked(), [Ask::Latest, Ask::Finalized]);
    assert_eq!(world.read_all().await, before, "there is no new block");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_the_default_options_only_polls() {
    //* Given
    let mut world = World::new(&[1, 2, 3]);
    world.config.poll_interval = Duration::from_secs(10);
    world.options = rpc::Options::default();
    let script = async {
        tokio::time::sleep(Duration::from_secs(5)).await;
        world.node.forget();
        tokio::time::sleep(Duration::from_secs(100)).await;
    };

    //* When
    run_during(&world, script).await;

    //* Then
    assert!(
        world.options.new_heads.is_none(),
        "there is nothing to connect to"
    );
    assert_eq!(looks(&world), 10, "the poll sets the pace");
}
