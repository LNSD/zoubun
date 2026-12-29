//! A chain that only grows.

use tests::fixtures::anvil::Tx;

use super::world::{
    TABLES,
    World,
    changes,
};

#[tokio::test]
async fn run_from_history_into_live_blocks_equals_the_chain() {
    //* Given
    let world = World::new("run_from_history_into_live_blocks_equals_the_chain", 2, 16).await;
    world
        .mine(&[
            &[Tx::Transfer(1)],
            &[Tx::Emit(2), Tx::Transfer(3)],
            &[],
            &[],
            &[Tx::Emit(4)],
            &[],
            &[Tx::Transfer(5)],
            &[Tx::Emit(6)],
        ])
        .await;
    let finalized = world.anvil.tagged("finalized").await;
    assert_eq!(finalized.number, 5, "blocks 0 to 4 should be history");
    let extractor = world.start();
    let history = world.follow(&extractor).await;
    assert!(
        history[0]
            .commits
            .iter()
            .any(|commit| commit.changes.len() == 2),
        "history should be committed two blocks at a time"
    );
    let head = world.anvil.tagged("latest").await.number;
    world
        .mine(&[
            &[],
            &[Tx::Transfer(7), Tx::Transfer(8)],
            &[Tx::Emit(9), Tx::Transfer(10), Tx::Emit(11)],
            &[],
        ])
        .await;

    //* When
    let logs = world.follow(&extractor).await;

    //* Then
    world.assert_equal_chain(&logs).await;
    let live = world.chain_from(head + 1).await;
    for ((table, history), log) in TABLES.into_iter().zip(&history).zip(&logs) {
        let new = log.after(history.head());
        assert_eq!(
            new.len(),
            4,
            "{table:?} should have a commit for every block"
        );
        assert_eq!(
            super::log::changes(new),
            changes(table, &[], &live),
            "{table:?} should have the live blocks in their order"
        );
        let mut weights = log.commits.iter().flat_map(|commit| &commit.changes);
        assert!(
            weights.all(|(_, weight)| *weight == 1),
            "{table:?} should have nothing to take back"
        );
    }
}

#[tokio::test]
async fn run_with_an_unchanged_head_commits_nothing() {
    //* Given
    let world = World::new("run_with_an_unchanged_head_commits_nothing", 2, 16).await;
    world.mine(&[&[Tx::Emit(1)], &[], &[Tx::Transfer(2)]]).await;
    let extractor = world.start();
    world.follow(&extractor).await;
    let before = world.stored().await;
    let looks = extractor.wire.looks();

    //* When
    extractor.wire.release();
    world
        .until(
            "the head was read five more times",
            &extractor,
            async || extractor.wire.looks() >= looks + 5,
        )
        .await;

    //* Then
    assert_eq!(world.stored().await, before, "nothing should be written");
    let logs = world.logs().await;
    world.assert_equal_chain(&logs).await;
}
