//! A chain that replaces blocks while the extractor runs.

use tests::fixtures::anvil::Tx;
use zoubun_diff::chain::TailError;
use zoubun_extractor_evm_rpc::{
    RunError,
    TableError,
};

use super::{
    expected::ExpectedBlock,
    extractor::{
        Extractor,
        Stop,
    },
    log,
    world::{
        Logs,
        TABLES,
        World,
        assert_stored,
        changes,
    },
};

/// Each table took back `old` with the values it had delivered, and then added `new`.
fn assert_replaced(before: &Logs, after: &Logs, old: &[ExpectedBlock], new: &[ExpectedBlock]) {
    for ((table, before), after) in TABLES.into_iter().zip(before).zip(after) {
        assert_eq!(
            log::changes(after.after(before.head())),
            changes(table, old, new),
            "{table:?} should take back the newest block first, and then add the new ones"
        );
        assert_eq!(after.undos().count(), 0, "{table:?}: the ring did it");
    }
}

/// Lets the tables get `old` after the present head, and replaces it with `new` while the extractor
/// waits. Returns what the tables held before, and the blocks of both branches.
async fn fork(
    world: &World,
    extractor: &Extractor,
    old: &[&[Tx]],
    new: &[&[Tx]],
) -> (Logs, Vec<ExpectedBlock>, Vec<ExpectedBlock>) {
    world.follow(extractor).await;
    let base = world.anvil.tagged("latest").await;
    let snapshot = world.anvil.snapshot().await;
    world.mine(old).await;
    let before = world.follow(extractor).await;
    world.assert_equal_chain(&before).await;
    let old = world.chain_from(base.number + 1).await;
    assert_stored(&before, &old);

    world.anvil.revert(snapshot).await;
    world.mine(new).await;
    let new = world.chain_from(base.number + 1).await;
    assert_ne!(old[0].id, new[0].id, "the first block should be another");
    (before, old, new)
}

#[tokio::test]
async fn run_with_a_block_replaced_at_its_height_takes_it_back_first() {
    //* Given
    let name = "run_with_a_block_replaced_at_its_height_takes_it_back_first";
    let world = World::new(name, 2, 16).await;
    world.mine(&[&[Tx::Transfer(1)], &[], &[], &[]]).await;
    let extractor = world.start();
    let (before, old, new) = fork(
        &world,
        &extractor,
        &[&[Tx::Emit(2), Tx::Transfer(3)]],
        &[&[Tx::Transfer(4), Tx::Emit(5), Tx::Emit(6)]],
    )
    .await;
    assert_eq!((old.len(), new.len()), (1, 1), "the height should stay");

    //* When
    let after = world.follow(&extractor).await;

    //* Then
    assert_replaced(&before, &after, &old, &new);
    world.assert_equal_chain(&after).await;
}

#[tokio::test]
async fn run_with_a_fork_shorter_than_the_ring_takes_back_the_newest_first() {
    //* Given
    let name = "run_with_a_fork_shorter_than_the_ring_takes_back_the_newest_first";
    let world = World::new(name, 4, 16).await;
    world.mine(&[&[Tx::Transfer(1)], &[Tx::Emit(2)], &[]]).await;
    let extractor = world.start();
    let (before, old, new) = fork(
        &world,
        &extractor,
        &[
            &[Tx::Emit(3)],
            &[Tx::Transfer(4), Tx::Emit(5)],
            &[],
            &[Tx::Emit(6), Tx::Emit(7)],
        ],
        &[
            &[Tx::Transfer(8)],
            &[],
            &[Tx::Emit(9), Tx::Transfer(10)],
            &[Tx::Emit(11)],
            &[],
        ],
    )
    .await;

    //* When
    let after = world.follow(&extractor).await;

    //* Then
    assert_replaced(&before, &after, &old, &new);
    world.assert_equal_chain(&after).await;
}

/// The block became final and was replaced between two looks. A ring that let go of what is below the
/// finalized block before it compared the branches could not take it back any more.
#[tokio::test]
async fn run_with_finality_past_a_fork_before_the_next_look_takes_the_block_back() {
    //* Given
    let name = "run_with_finality_past_a_fork_before_the_next_look_takes_the_block_back";
    let world = World::new(name, 2, 16).await;
    world.mine(&[&[Tx::Transfer(1)], &[], &[], &[]]).await;
    let extractor = world.start();
    let (before, old, new) = fork(
        &world,
        &extractor,
        &[&[Tx::Emit(2)]],
        &[
            &[Tx::Transfer(3)],
            &[Tx::Emit(4)],
            &[],
            &[],
            &[],
            &[Tx::Transfer(5)],
            &[],
        ],
    )
    .await;
    let finalized = world.anvil.tagged("finalized").await;
    assert!(
        finalized.number > new[0].id.number && new.iter().any(|block| block.id == finalized),
        "{finalized} should be on the new branch above its first block"
    );

    //* When
    let after = world.follow(&extractor).await;

    //* Then
    assert_replaced(&before, &after, &old, &new);
    world.assert_equal_chain(&after).await;
}

#[tokio::test]
async fn run_with_a_fork_deeper_than_the_ring_stops_and_the_next_start_repairs() {
    //* Given
    let name = "run_with_a_fork_deeper_than_the_ring_stops_and_the_next_start_repairs";
    let world = World::new(name, 8, 4).await;
    world.mine(&[&[Tx::Transfer(1)], &[Tx::Emit(2)]]).await;
    let extractor = world.start();
    let (before, old, _) = fork(
        &world,
        &extractor,
        &[
            &[Tx::Emit(3)],
            &[Tx::Transfer(4)],
            &[],
            &[],
            &[Tx::Emit(5)],
            &[],
        ],
        &[
            &[Tx::Emit(6)],
            &[],
            &[Tx::Transfer(7)],
            &[],
            &[],
            &[],
            &[Tx::Emit(8)],
        ],
    )
    .await;
    let finalized = world.anvil.tagged("finalized").await.number;
    assert!(finalized < old[0].id.number, "the fork should not be final");
    let stored = world.stored().await;

    //* When
    let stop = world.end_of(extractor).await;

    //* Then
    let Stop::Later(RunError::Table { source, .. }) = &stop else {
        panic!("a table should stop, not {stop:?}");
    };
    assert!(
        matches!(
            &**source,
            TableError::Tail(TailError::ForkBeyondRing { length: 4, .. })
        ),
        "the fork should reach below the ring, not {source:?}"
    );
    assert_eq!(world.stored().await, stored, "nothing should be written");
    let after = world.follow(&world.start()).await;
    world.assert_undone_once(&before, &after).await;
    world.assert_equal_chain(&after).await;
}
