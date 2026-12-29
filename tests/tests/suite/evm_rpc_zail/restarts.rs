//! An extractor that goes on from the tables of one that is gone.

use tests::fixtures::anvil::Tx;
use zoubun_extractor_evm_rpc::{
    PrepareError,
    ResumePointError,
    RowKind,
    StartError,
};
use zoubun_table_zail::Seq;

use super::{
    extractor::Stop,
    log,
    store::{
        StopAt,
        Stops,
    },
    world::{
        TABLES,
        World,
        assert_stored,
        changes,
    },
};

#[tokio::test]
async fn run_after_a_commit_that_was_not_acknowledged_counts_it_once() {
    //* Given
    let name = "run_after_a_commit_that_was_not_acknowledged_counts_it_once";
    let world = World::new(name, 2, 16).await;
    world
        .mine(&[&[Tx::Transfer(1)], &[Tx::Emit(2)], &[], &[], &[Tx::Emit(3)]])
        .await;
    let extractor = world.start();
    let known = world.follow(&extractor).await;
    let next = known[0].head() + 1;
    assert!(
        known.iter().all(|log| log.head() + 1 == next),
        "the tables should be at one commit"
    );
    extractor.store.stop(Stops {
        groups: None,
        from: Seq::new(next),
        at: StopAt::BeforeReply,
    });
    let head = world.anvil.tagged("latest").await.number;
    world.mine(&[&[Tx::Emit(4), Tx::Transfer(5)]]).await;
    extractor.wire.release();
    world
        .until("no table gets its reply", &extractor, async || {
            extractor.store.stopped().len() == TABLES.len()
        })
        .await;
    extractor.kill().await;
    let before = world.logs().await;
    assert!(
        before.iter().all(|log| log.head() == next),
        "the commit should be on disk"
    );
    assert_stored(&before, &world.chain_from(head + 1).await);

    //* When
    let after = world.follow(&world.start()).await;

    //* Then
    world.assert_undone_once(&before, &after).await;
    world.assert_equal_chain(&after).await;
}

#[tokio::test]
async fn run_after_a_fork_while_stopped_replaces_the_branch_without_reading_it() {
    //* Given
    let name = "run_after_a_fork_while_stopped_replaces_the_branch_without_reading_it";
    let world = World::new(name, 2, 16).await;
    world
        .mine(&[&[Tx::Transfer(1)], &[], &[Tx::Emit(2)], &[]])
        .await;
    let extractor = world.start();
    world.follow(&extractor).await;
    let base = world.anvil.tagged("latest").await.number;
    let snapshot = world.anvil.snapshot().await;
    world
        .mine(&[&[Tx::Emit(3)], &[Tx::Transfer(4), Tx::Emit(5)], &[]])
        .await;
    let before = world.follow(&extractor).await;
    let old = world.chain_from(base + 1).await;
    assert_stored(&before, &old);
    extractor.kill().await;
    world.anvil.revert(snapshot).await;
    world
        .mine(&[&[Tx::Transfer(6)], &[Tx::Emit(7)], &[], &[Tx::Emit(8)]])
        .await;
    let extractor = world.start();

    //* When
    let after = world.follow(&extractor).await;

    //* Then
    world.assert_undone_once(&before, &after).await;
    world.assert_equal_chain(&after).await;
    for (table, log) in TABLES.into_iter().zip(&after) {
        let undo = log.undos().next().expect("there should be an undo commit");
        let chain = world.chain_from(undo.entry.end.position).await;
        assert_eq!(
            log::changes(log.after(undo.seq)),
            changes(table, &[], &chain),
            "{table:?} should have the new branch in the order of the chain"
        );
    }
    let exchanges = extractor.wire.exchanges();
    assert!(!exchanges.is_empty(), "the new extractor should ask");
    for (request, reply) in exchanges {
        assert!(!request.contains("ByHash"), "a block was named: {request}");
        for block in &old {
            let hash = &block.id.hash;
            assert!(
                !request.contains(hash) && !reply.contains(hash),
                "{} was read again by {request}",
                block.id
            );
        }
    }
}

#[tokio::test]
async fn run_after_a_crash_in_settled_history_writes_nothing_twice() {
    //* Given
    // Every block is final at once.
    let name = "run_after_a_crash_in_settled_history_writes_nothing_twice";
    let world = World::new(name, 0, 16).await;
    for number in 0..7 {
        let transactions = [Tx::Emit(number), Tx::Transfer(number)];
        world.mine(&[&transactions, &[]]).await;
    }
    let head = world.anvil.tagged("latest").await;
    let extractor = world.start();
    extractor.store.stop(Stops {
        groups: None,
        from: Seq::new(5),
        at: StopAt::BeforeWrite,
    });
    world
        .until("every table is to commit entry 5", &extractor, async || {
            extractor.store.stopped().len() == TABLES.len()
        })
        .await;
    extractor.kill().await;
    let before = world.logs().await;
    for (table, log) in TABLES.into_iter().zip(&before) {
        assert_eq!((log.head(), log.settled()), (4, 4), "{table:?} is settled");
        let last = log.commits.last().expect("there should be a commit");
        assert!(
            last.entry.end.position < head.number,
            "{table:?} should lack a part of the history"
        );
    }

    //* When
    let after = world.follow(&world.start()).await;

    //* Then
    world.assert_equal_chain(&after).await;
    for ((table, before), after) in TABLES.into_iter().zip(&before).zip(&after) {
        assert_eq!(
            after.commits[..before.commits.len()],
            before.commits,
            "{table:?} should keep what it had"
        );
        assert_eq!(after.undos().count(), 0, "{table:?} has nothing to undo");
        let rows = log::changes(&after.commits);
        assert_eq!(
            rows.len(),
            after.sum().len(),
            "{table:?} should have every row once"
        );
    }
}

#[tokio::test]
async fn run_after_a_crash_between_the_commits_of_two_tables_completes_both() {
    //* Given
    let name = "run_after_a_crash_between_the_commits_of_two_tables_completes_both";
    let world = World::new(name, 2, 16).await;
    world
        .mine(&[&[Tx::Transfer(1)], &[Tx::Emit(2)], &[], &[], &[]])
        .await;
    let extractor = world.start();
    let known = world.follow(&extractor).await;
    let next = known[0].head() + 1;
    extractor.store.stop(Stops {
        groups: Some(world.groups(&[RowKind::Transaction, RowKind::Log]).await),
        from: Seq::new(next),
        at: StopAt::BeforeWrite,
    });
    world.mine(&[&[Tx::Emit(3), Tx::Transfer(4)]]).await;
    extractor.wire.release();
    world
        .until("only the blocks are committed", &extractor, async || {
            let [blocks, ..] = world.logs().await;
            blocks.head() == next && extractor.store.stopped().len() == 2
        })
        .await;
    extractor.kill().await;
    let before = world.logs().await;
    assert_eq!(
        before.each_ref().map(|log| log.head()),
        [next, next - 1, next - 1],
        "the tables should be apart"
    );

    //* When
    let after = world.follow(&world.start()).await;

    //* Then
    world.assert_undone_once(&before, &after).await;
    world.assert_equal_chain(&after).await;
}

#[tokio::test]
async fn run_after_a_fork_below_the_settled_block_stops_before_it_writes() {
    //* Given
    let name = "run_after_a_fork_below_the_settled_block_stops_before_it_writes";
    let world = World::new(name, 2, 16).await;
    world
        .mine(&[&[Tx::Transfer(1)], &[Tx::Emit(2)], &[], &[], &[], &[], &[]])
        .await;
    let extractor = world.start();
    world.follow(&extractor).await;
    extractor.kill().await;
    let settled = world.anvil.tagged("finalized").await;
    let stored = world.stored().await;
    world.anvil.reorg(6).await;
    let finalized = world.anvil.tagged("finalized").await;
    assert_eq!(finalized.number, settled.number, "the height should stay");
    assert_ne!(finalized.hash, settled.hash, "the block should not");

    //* When
    let stop = world.end_of(world.start()).await;

    //* Then
    let Stop::AtStart(StartError::Table { source, .. }) = &stop else {
        panic!("a table should not start, not {stop:?}");
    };
    let PrepareError::ResumePoint(ResumePointError::OffChain { number, hash }) = &**source else {
        panic!("the settled block should be off the chain, not {source:?}");
    };
    assert_eq!(
        (number.get(), hash.to_string()),
        (settled.number, settled.hash),
        "the error should name the settled block"
    );
    assert_eq!(world.stored().await, stored, "nothing should be written");
}
