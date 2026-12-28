//! Reads of the fake chain through the seam: what each poll emits, and what a sum over it is.

use super::shared::{
    Refused,
    SharedChain,
    Values,
};
use crate::tail::{
    BlockId,
    BlockNumber,
    Delivery,
    LiveTail,
    PollError,
    invariants::content_is_canonical,
    model::FakeChain,
};

const FORK_A: u8 = 1;
const FORK_B: u8 = 2;
/// The first position that is read. The chain starts two blocks earlier.
const FROM: BlockNumber = BlockNumber::new(102);

/// What one poll emitted, in numbers: each row with its weight applied, and the boundary.
#[derive(Debug, PartialEq, Eq)]
struct Emitted {
    retracted: Vec<(u64, Values)>,
    appended: Option<(u64, Values)>,
    boundary: u64,
}

/// A tail on a shared chain, and the query over what it delivers.
struct Query {
    chain: SharedChain,
    tail: LiveTail<SharedChain>,
    held: Vec<BlockId>,
    sum: i64,
}

impl Query {
    /// A chain of 100, 101 and 102 on fork A, of which the tail has delivered nothing.
    fn start() -> Self {
        let mut chain = FakeChain::new(BlockNumber::new(100));
        for value in [1, 2, 4] {
            chain.mine(FORK_A, vec![value]);
        }
        let chain = SharedChain::new(chain);
        Self {
            tail: LiveTail::new(chain.clone(), FROM),
            chain,
            held: Vec::new(),
            sum: 0,
        }
    }

    /// The same, after the tail has delivered 102 and a 103 on fork A with these rows.
    async fn at_103(rows: Values) -> Self {
        let mut query = Self::start();
        query.chain.change(|chain| chain.mine(FORK_A, rows));
        let emitted = query.drain().await;
        assert_eq!(emitted.len(), 2, "102 and 103 should be delivered");
        query
    }

    /// One poll. At its boundary, the sum must be that of the chain up to there.
    async fn poll(&mut self) -> Result<Option<Emitted>, PollError<Refused>> {
        let Some(delivery) = self.tail.poll().await? else {
            return Ok(None);
        };
        let Delivery {
            retracted,
            appended,
            next,
        } = delivery;
        for block in &retracted {
            assert_eq!(
                self.held.pop(),
                Some(block.id),
                "the newest block should go first"
            );
            self.sum -= block.rows.iter().sum::<i64>();
        }
        if let Some(block) = &appended {
            self.held.push(block.id);
            self.sum += block.rows.iter().sum::<i64>();
        }

        let chain = self.chain.change(|chain| chain.blocks().to_vec());
        let ids: Vec<_> = chain.iter().map(|block| block.id).collect();
        assert!(
            content_is_canonical(&self.held, &ids, FROM, next),
            "the tail holds {:?} at boundary {next} of {ids:?}",
            self.held
        );
        let content = chain
            .iter()
            .filter(|block| (FROM..next).contains(&block.id.number));
        let expected: i64 = content.flat_map(|block| &block.rows).sum();
        assert_eq!(
            self.sum, expected,
            "the sum at boundary {next} should match"
        );

        let emitted = |block: crate::tail::Block<Values>| (block.id.number.get(), block.rows);
        Ok(Some(Emitted {
            retracted: retracted.into_iter().map(emitted).collect(),
            appended: appended.map(emitted),
            boundary: next.get(),
        }))
    }

    /// Polls until there is nothing to deliver.
    async fn drain(&mut self) -> Vec<Emitted> {
        let mut all = Vec::new();
        while let Some(emitted) = self.poll().await.expect("the read should go on") {
            all.push(emitted);
        }
        all
    }

    /// Replaces 103 with one on fork B, and finalizes a 104 on top of it.
    fn replace_103_and_finalize_104(&self, rows: Values) {
        self.chain.change(|chain| {
            chain.truncate(BlockNumber::new(103));
            chain.mine(FORK_B, rows);
            let last = chain.mine(FORK_B, vec![32]);
            chain.finalize(last.number);
        });
    }
}

fn appended(number: u64, rows: Values) -> Emitted {
    Emitted {
        retracted: Vec::new(),
        appended: Some((number, rows)),
        boundary: number + 1,
    }
}

/// 103 of fork A is withdrawn for that of fork B, and 104 follows.
fn replaced(fork_a: Values, fork_b: Values) -> Vec<Emitted> {
    let replacement = Emitted {
        retracted: vec![(103, fork_a)],
        ..appended(103, fork_b)
    };
    vec![replacement, appended(104, vec![32])]
}

#[tokio::test]
async fn poll_with_block_replaced_and_finalized_unseen_delivers_the_new_fork() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query.replace_103_and_finalize_104(vec![16]);

    //* When
    let emitted = query.drain().await;

    //* Then
    assert_eq!(emitted, replaced(vec![8], vec![16]));
    assert_eq!(query.sum, 4 + 16 + 32, "fork A's 8 should be gone");
}

#[tokio::test]
async fn poll_with_replaced_block_without_rows_delivers_the_new_fork() {
    //* Given
    let mut query = Query::at_103(vec![]).await;
    query.replace_103_and_finalize_104(vec![16]);

    //* When
    let emitted = query.drain().await;

    //* Then
    assert_eq!(emitted, replaced(vec![], vec![16]));
}

#[tokio::test]
async fn poll_with_replacement_without_rows_withdraws_the_old_fork() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query.replace_103_and_finalize_104(vec![]);

    //* When
    let emitted = query.drain().await;

    //* Then
    assert_eq!(emitted, replaced(vec![8], vec![]));
    assert_eq!(query.sum, 4 + 32, "fork A's 8 should be gone");
}

#[tokio::test]
async fn poll_with_ordinary_finalization_delivers_each_block_once() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    let mut emitted = Vec::new();

    //* When
    for number in 104..110 {
        query.chain.change(|chain| {
            chain.mine(FORK_A, vec![1]);
            chain.finalize(BlockNumber::new(number - 2));
        });
        emitted.extend(query.drain().await);
    }

    //* Then
    let expected: Vec<_> = (104..110).map(|n| appended(n, vec![1])).collect();
    assert_eq!(emitted, expected);
    assert_eq!(
        query.tail.revisable(),
        2,
        "only 108 and 109, which are not final, should still be held"
    );
}

#[tokio::test]
async fn poll_with_no_new_block_delivers_nothing() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;

    //* When
    let emitted = query.drain().await;

    //* Then
    assert_eq!(emitted, [], "nothing changed");
}

#[tokio::test]
async fn poll_with_only_finality_advanced_delivers_nothing() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query
        .chain
        .change(|chain| chain.finalize(BlockNumber::new(103)));

    //* When
    let emitted = query.drain().await;

    //* Then
    assert_eq!(emitted, [], "finality alone delivers nothing");
    assert_eq!(query.tail.revisable(), 0, "every block is final");
}

#[tokio::test]
async fn poll_with_new_block_after_idle_polls_delivers_it() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query
        .chain
        .change(|chain| chain.finalize(BlockNumber::new(103)));
    assert_eq!(query.drain().await, [], "finality alone delivers nothing");
    query.chain.change(|chain| chain.mine(FORK_A, vec![16]));

    //* When
    let emitted = query.drain().await;

    //* Then
    assert_eq!(emitted, [appended(104, vec![16])]);
}

#[tokio::test]
async fn poll_with_finality_past_the_tail_delivers_every_block_once() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query.chain.change(|chain| {
        for _ in 104..=110 {
            chain.mine(FORK_A, vec![1]);
        }
        chain.finalize(BlockNumber::new(110));
    });

    //* When
    let emitted = query.drain().await;

    //* Then
    let expected: Vec<_> = (104..=110).map(|n| appended(n, vec![1])).collect();
    assert_eq!(emitted, expected);
    assert_eq!(query.tail.revisable(), 0, "every block is final");
}

#[tokio::test]
async fn poll_with_shorter_chain_moves_the_boundary_back() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query
        .chain
        .change(|chain| chain.truncate(BlockNumber::new(103)));

    //* When
    let emitted = query.drain().await;

    //* Then
    let retracted = Emitted {
        retracted: vec![(103, vec![8])],
        appended: None,
        boundary: 103,
    };
    assert_eq!(emitted, [retracted]);
}

#[tokio::test]
async fn poll_after_failed_request_delivers_what_the_failed_poll_found() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query.replace_103_and_finalize_104(vec![16]);
    query.chain.refuse_blocks(true);
    let failed = query.poll().await;
    query.chain.refuse_blocks(false);

    //* When
    let emitted = query.drain().await;

    //* Then
    assert!(
        matches!(failed, Err(PollError::Block { number, .. }) if number.get() == 103),
        "the request for 103 should fail: {failed:?}"
    );
    assert_eq!(emitted, replaced(vec![8], vec![16]));
}

#[tokio::test]
async fn poll_with_final_block_replaced_ends_the_read() {
    //* Given
    let mut query = Query::at_103(vec![8]).await;
    query
        .chain
        .change(|chain| chain.finalize(BlockNumber::new(103)));
    assert_eq!(query.drain().await, [], "finality alone delivers nothing");
    // What no chain does: another history, in which 103 was never that of fork A.
    query.chain.change(|chain| {
        *chain = FakeChain::new(BlockNumber::new(100));
        for _ in 100..=104 {
            chain.mine(FORK_B, vec![64]);
        }
    });

    //* When
    let ended = query.poll().await;

    //* Then
    assert!(
        matches!(&ended, Err(PollError::Discontinuity(gap)) if gap.settled.number.get() == 103),
        "the read should end at 103: {ended:?}"
    );
    let again = query.poll().await;
    assert!(
        matches!(again, Err(PollError::Discontinuity(_))),
        "the read should stay ended: {again:?}"
    );
}
