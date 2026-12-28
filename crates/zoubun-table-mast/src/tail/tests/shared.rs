//! The fake chain behind the seam, changed by a test while a tail reads it.

use std::sync::{
    Arc,
    Mutex,
    MutexGuard,
};

use crate::tail::{
    Block,
    BlockHash,
    BlockNumber,
    Chain,
    model::FakeChain,
};

/// The rows of a block: the values that the query under test sums.
pub(super) type Values = Vec<i64>;

#[derive(Debug, Clone)]
pub(super) struct SharedChain(Arc<Mutex<Shared>>);

#[derive(Debug)]
struct Shared {
    chain: FakeChain<Values>,
    refuses_blocks: bool,
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
#[error("the request was refused")]
pub(super) struct Refused;

impl SharedChain {
    pub(super) fn new(chain: FakeChain<Values>) -> Self {
        Self(Arc::new(Mutex::new(Shared {
            chain,
            refuses_blocks: false,
        })))
    }

    /// Changes the chain between two requests.
    pub(super) fn change<T>(&self, change: impl FnOnce(&mut FakeChain<Values>) -> T) -> T {
        change(&mut self.lock().chain)
    }

    /// Makes every later request for a block fail, or succeed again.
    pub(super) fn refuse_blocks(&self, refuse: bool) {
        self.lock().refuses_blocks = refuse;
    }

    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.0
            .lock()
            .expect("no test panics while it changes the chain")
    }
}

impl Chain for SharedChain {
    type Rows = Values;
    type Error = Refused;

    async fn finalized(&self) -> Result<Option<BlockNumber>, Refused> {
        Ok(self.lock().chain.finalized())
    }

    async fn hash(&self, number: BlockNumber) -> Result<Option<BlockHash>, Refused> {
        Ok(self.lock().chain.hash(number))
    }

    async fn block(&self, number: BlockNumber) -> Result<Option<Block<Values>>, Refused> {
        let shared = self.lock();
        if shared.refuses_blocks {
            return Err(Refused);
        }
        Ok(shared.chain.block(number))
    }
}
