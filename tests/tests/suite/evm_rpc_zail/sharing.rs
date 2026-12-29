//! Two extractors on the same tables.

use std::collections::BTreeSet;

use tests::fixtures::anvil::Tx;

use super::world::{
    TABLES,
    World,
};

#[tokio::test]
async fn run_with_a_second_extractor_goes_on_after_a_lost_commit() {
    //* Given
    let name = "run_with_a_second_extractor_goes_on_after_a_lost_commit";
    let world = World::new(name, 2, 16).await;
    world.mine(&[&[Tx::Transfer(1)], &[Tx::Emit(2)]]).await;
    let first = world.start();
    let second = world.start();
    for number in 3.. {
        world.mine(&[&[Tx::Emit(number)]]).await;
        assert!(number < 100, "two extractors should meet at a commit");
        assert!(!first.has_ended() && !second.has_ended(), "both should run");
        if first.store.lost() + second.store.lost() > 0 {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let (loser, winner) = match first.store.lost() > 0 {
        true => (first, second),
        false => (second, first),
    };
    winner.kill().await;
    world.mine(&[&[Tx::Transfer(100)]]).await;

    //* When
    let logs = world.follow(&loser).await;

    //* Then
    world.assert_equal_chain(&logs).await;
    for (table, log) in TABLES.into_iter().zip(&logs) {
        let writers = log.commits.iter().map(|commit| commit.entry.writer);
        let writers: BTreeSet<_> = writers.map(|writer| writer.to_string()).collect();
        assert!(writers.len() > 1, "{table:?} should be opened again");
    }
    let names = world.registered().await.into_iter().map(|(name, _)| name);
    let names: Vec<_> = names.map(|name| name.to_string()).collect();
    assert_eq!(names.len(), TABLES.len(), "one entry per table: {names:?}");
}
