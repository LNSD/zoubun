//! Claiming a name on a store that loses replies, and reading a registry that nobody should have
//! written.

use zoubun_file_store::{
    Vfs,
    meta::Seq,
};
use zoubun_file_store_testing::faults::{
    Fate,
    FaultStore,
};

use super::shared::{
    backend,
    chain,
    first_group,
    register,
    registered,
    registration,
};
use crate::{
    ClaimError,
    REGISTRY,
    claim::{
        catalog,
        claim,
        read,
    },
    entry::TableFormat::{
        Mast,
        Zail,
    },
    protocol::MAX_RETRIES,
};

#[tokio::test]
async fn claim_with_a_lost_reply_finds_its_own_entry() {
    //* Given
    let store = FaultStore::scripted();
    let registry = catalog(&Vfs::new(backend(&store)));
    let wanted = registration("logs", Zail, first_group(1));
    // The listing, and the publish.
    store.script(Fate::Answer);
    store.script(Fate::LostReply);

    //* When
    let claimed = claim(&registry, wanted.clone()).await;

    //* Then
    assert_eq!(claimed.expect("the name should be claimed"), wanted.group);
    assert_eq!(registered(&store), [(Seq::new(1), wanted)].into());
}

#[tokio::test]
async fn claim_with_a_publish_that_lands_late_registers_one_entry() {
    //* Given
    let store = FaultStore::scripted();
    let registry = catalog(&Vfs::new(backend(&store)));
    let wanted = registration("logs", Zail, first_group(1));
    store.script(Fate::Answer);
    store.script(Fate::Late);

    //* When
    let claimed = claim(&registry, wanted.clone()).await;

    //* Then
    assert_eq!(claimed.expect("the name should be claimed"), wanted.group);
    for write in store.in_flight() {
        store.land(write.request);
    }
    assert_eq!(registered(&store), [(Seq::new(1), wanted)].into());
}

#[tokio::test]
async fn claim_with_a_store_that_never_writes_gives_up() {
    //* Given
    let store = FaultStore::scripted();
    let registry = catalog(&Vfs::new(backend(&store)));
    store.script(Fate::Answer);
    for _ in 0..=MAX_RETRIES {
        store.script(Fate::FailBefore);
        store.script(Fate::Answer);
    }

    //* When
    let claimed = claim(&registry, registration("logs", Zail, first_group(1))).await;

    //* Then
    let err = claimed.expect_err("the claim should give up");
    assert!(
        matches!(err, ClaimError::Unresolved { seq, .. } if seq == Seq::new(1)),
        "it should be unresolved: {err:?}"
    );
    assert!(chain(err).contains("timed out"), "it should name the cause");
}

#[tokio::test]
async fn claim_with_reads_that_never_answer_gives_up() {
    //* Given
    let store = FaultStore::scripted();
    let registry = catalog(&Vfs::new(backend(&store)));
    store.script(Fate::Answer);
    store.script(Fate::LostReply);
    for _ in 0..=MAX_RETRIES {
        store.script(Fate::FailBefore);
    }

    //* When
    let claimed = claim(&registry, registration("logs", Zail, first_group(1))).await;

    //* Then
    let err = claimed.expect_err("the claim should give up");
    assert!(
        matches!(err, ClaimError::Unresolved { .. }),
        "it should be unresolved: {err:?}"
    );
}

#[tokio::test]
async fn claim_with_a_group_in_use_writes_nothing() {
    //* Given
    let groups = [first_group(1), REGISTRY];

    for group in groups {
        let store = FaultStore::scripted();
        let registry = catalog(&Vfs::new(backend(&store)));
        let blocks = registration("blocks", Zail, first_group(1));
        register(&store, 1, blocks.encode()).await;

        //* When
        let claimed = claim(&registry, registration("logs", Zail, group)).await;

        //* Then
        let err = claimed.expect_err("the group should be refused");
        assert!(matches!(err, ClaimError::GroupInUse), "not {err:?}");
        assert_eq!(registered(&store).len(), 1, "nothing should be written");
    }
}

#[tokio::test]
async fn read_with_a_corrupt_log_names_the_entry() {
    //* Given
    let first = registration("logs", Zail, first_group(1));
    let cases = [
        (
            registration("logs", Mast, first_group(2)),
            2,
            "Entry 2 of the table registry is corrupt: The name 'logs' is registered a second time",
        ),
        (
            registration("blocks", Zail, first_group(1)),
            2,
            "Entry 2 of the table registry is corrupt: The group",
        ),
        (
            registration("blocks", Zail, REGISTRY),
            2,
            "Entry 2 of the table registry is corrupt: The group",
        ),
        (
            registration("blocks", Zail, first_group(2)),
            3,
            "Failed to read entry 2 of the table registry",
        ),
    ];

    for (second, seq, expected) in cases {
        let store = FaultStore::scripted();
        register(&store, 1, first.encode()).await;
        register(&store, seq, second.encode()).await;
        let registry = catalog(&Vfs::new(backend(&store)));

        //* When
        let read = read(&registry).await;

        //* Then
        let message = chain(read.expect_err("the log should be refused"));
        assert!(message.contains(expected), "'{message}' lacks '{expected}'");
    }
}
