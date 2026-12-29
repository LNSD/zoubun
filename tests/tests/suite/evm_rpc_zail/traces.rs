//! The optional table of traces, from a node that serves `trace_block`.

use tests::fixtures::anvil::Tx;
use zoubun_extractor_evm_rpc::RowKind;
use zoubun_extractor_evm_rpc_testing::tables::traces;

use super::{
    log::sum,
    world::{
        World,
        changes,
    },
};

#[tokio::test]
async fn run_with_traces_equals_the_answers_of_the_node_across_a_fork() {
    //* Given
    let name = "run_with_traces_equals_the_answers_of_the_node_across_a_fork";
    let mut world = World::new(name, 2, 16).await;
    world.config.tables.push(traces());
    world.mine(&[&[Tx::Transfer(1), Tx::Emit(2)], &[]]).await;
    let extractor = world.start();
    world.follow(&extractor).await;
    let base = world.anvil.tagged("latest").await.number;
    let snapshot = world.anvil.snapshot().await;
    world.mine(&[&[Tx::Emit(3), Tx::UndoneCall]]).await;
    world.follow(&extractor).await;
    let before = world.traces(&extractor).await;
    let old = world.chain_from(base + 1).await;
    world.anvil.revert(snapshot).await;
    world
        .mine(&[&[Tx::UndoneCall, Tx::Transfer(4)], &[Tx::Emit(5)]])
        .await;
    let new = world.chain_from(base + 1).await;

    //* When
    world.follow(&extractor).await;

    //* Then
    let after = world.traces(&extractor).await;
    let chain = world.chain_from(0).await;
    assert_eq!(
        after.sum(),
        sum(changes(RowKind::Trace, &[], &chain)),
        "the table should sum to the chain"
    );
    assert_eq!(
        super::log::changes(after.after(before.head())),
        changes(RowKind::Trace, &old, &new),
        "the old block goes first, and then the new ones come"
    );
    // The create, the call that it undid, and the transfer. The last column is the status.
    let ends = new[0].rows(RowKind::Trace).iter().map(|row| {
        let columns: Vec<_> = row.rsplit('|').take(2).collect();
        columns.join(" ")
    });
    let expected = ["false Reverted", "false null", "true null"];
    assert_eq!(ends.collect::<Vec<_>>(), expected, "the node says no less");
}
