//! One look at the chain, which the tails of all tables share.
//!
//! The tails tick together. A round reads the head once, and each block at most once: the first
//! table that asks for a number reads it, and the others are given the same answer. The answer is let
//! go when every table has it, and at the latest when the round ends. A later round never sees it, so
//! a block that the chain replaced cannot come out of memory then.
//!
//! Within a round the chain can move as well. A tail finds out, and reads downward from where it is.
//! When it asks for a number again, it gets a new answer and not the one that it already had.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
    },
    sync::{
        Arc,
        Mutex,
        MutexGuard,
        PoisonError,
    },
};

use tokio::sync::OnceCell;
use zoubun_diff::chain::{
    Block,
    Finality,
    Head,
};
use zoubun_schema::block::BlockNum;

use crate::{
    finality::FinalitySource,
    link::Link,
    plan::Plan,
    rpc::{
        Client,
        RpcError,
        Transport,
    },
    table::BlockRows,
};

/// The answer for one number, once somebody has waited for it.
type Answer = Arc<OnceCell<Option<BlockRows>>>;

/// What the tails see of the node, one round after the other.
#[derive(Debug)]
pub struct Round<'a, T> {
    client: &'a Client<T>,
    plan: &'a Arc<Plan>,
    finality: FinalitySource,
    // Never held across an await.
    state: Mutex<State>,
}

#[derive(Debug)]
struct State {
    head: Head<Link>,
    /// By number, what not every table has asked for yet.
    held: BTreeMap<BlockNum, Held>,
}

#[derive(Debug, Default)]
struct Held {
    answer: Answer,
    /// The tables that have asked, by their place in the plan.
    taken: BTreeSet<usize>,
}

impl<'a, T: Transport> Round<'a, T> {
    /// Begins the first round.
    pub async fn begin(
        client: &'a Client<T>,
        plan: &'a Arc<Plan>,
        finality: FinalitySource,
    ) -> Result<Self, RpcError> {
        let head = view(client, finality).await?;
        let state = Mutex::new(State {
            head,
            held: BTreeMap::new(),
        });
        Ok(Self {
            client,
            plan,
            finality,
            state,
        })
    }

    /// Ends the round and begins the next one, in which the tails read up to `limit` or to the head.
    /// Returns to where, or `None` if the node lost sight of that block meanwhile.
    ///
    /// The limit keeps the tables together. No round holds more blocks than lie between two limits,
    /// and one slow table makes the others wait at the end of the round.
    pub async fn next(&self, limit: BlockNum) -> Result<Option<BlockNum>, RpcError> {
        self.state().held.clear();
        let mut head = view(self.client, self.finality).await?;
        let mut held = BTreeMap::new();
        if head.link.number > limit {
            let Some(block) = self.client.block(self.plan, limit).await? else {
                return Ok(None);
            };
            head = Head {
                link: block.link,
                finality: head.finality.map(|finality| match finality {
                    // All before a final block is final.
                    Finality::Reported(last) if last.number > limit => {
                        Finality::Reported(block.link)
                    }
                    Finality::Assumed(up_to) => Finality::Assumed(up_to.min(limit)),
                    lower => lower,
                }),
            };
            let answer = Arc::new(OnceCell::new_with(Some(Some(block))));
            let taken = BTreeSet::new();
            held.insert(limit, Held { answer, taken });
        }
        let number = head.link.number;
        *self.state() = State { head, held };
        Ok(Some(number))
    }

    /// The newest block of the round and what is final.
    pub fn head(&self) -> Head<Link> {
        self.state().head.clone()
    }

    /// The block at `at` with its rows for the table at `table` in the plan, or `None` if the node has none there and the
    /// chain need not have one.
    pub async fn block(
        &self,
        table: usize,
        at: BlockNum,
        must_exist: bool,
    ) -> Result<Option<Block<Link>>, RpcError> {
        // Finality is one of the past, so the number of the head does not matter for it.
        let must_exist = must_exist || at <= final_number(&self.head());
        let answer = self.answer(table, at);
        let read = || async {
            if must_exist {
                self.client.existing_block(self.plan, at).await.map(Some)
            } else {
                self.client.block(self.plan, at).await
            }
        };
        let block = match answer.get_or_try_init(read).await? {
            // Read for a table that could do without it.
            None if must_exist => Some(self.client.existing_block(self.plan, at).await?.of(table)),
            block => block.as_ref().map(|block| block.of(table)),
        };
        Ok(block)
    }

    fn answer(&self, table: usize, at: BlockNum) -> Answer {
        let mut state = self.state();
        let held = state.held.entry(at).or_default();
        if !held.taken.insert(table) {
            *held = Held::default();
            held.taken.insert(table);
        }
        let all = held.taken.len() == self.plan.tables.len();
        let answer = Arc::clone(&held.answer);
        if all {
            state.held.remove(&at);
        }
        answer
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // Nothing panics between two changes that belong together.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Reads the newest block and what is final. Finality is always known: a tail takes a missing one for
/// a chain on which every block is final.
pub async fn view<T: Transport>(
    client: &Client<T>,
    finality: FinalitySource,
) -> Result<Head<Link>, RpcError> {
    let (link, finality) = match finality {
        FinalitySource::Reported => {
            let (latest, finalized) = client.latest_and_finalized().await?;
            (latest, Finality::Reported(finalized))
        }
        FinalitySource::Depth(depth) => {
            let latest = client.latest().await?;
            // Nothing replaces the genesis block, whatever the depth.
            let up_to = latest.number.get().saturating_sub(depth);
            (latest, Finality::Assumed(BlockNum::new(up_to)))
        }
    };
    let finality = Some(finality);
    Ok(Head { link, finality })
}

/// The highest number whose block is final.
pub fn final_number(head: &Head<Link>) -> BlockNum {
    match &head.finality {
        Some(Finality::Reported(last)) => last.number,
        Some(Finality::Assumed(up_to)) => *up_to,
        None => head.link.number,
    }
}
