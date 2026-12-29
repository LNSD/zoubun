//! A chain in memory, and every block that was ever on it.

use std::{
    collections::BTreeMap,
    sync::Arc,
};

use arrow_array::RecordBatch;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use ruint::aliases::U256;
use zoubun_extractor_evm_rpc::{
    Link,
    RowKind,
    TableConfig,
    nested::{
        AccessListItem,
        Authorization,
    },
    numeric::{
        Quantity,
        Uint256,
    },
};
use zoubun_schema::{
    block::{
        BlockHash,
        BlockNum,
        FixedBytes,
        Timestamp,
    },
    typed_arrow::List,
};

use crate::{
    records::{
        Block,
        Log,
        Transaction,
        to_batch,
    },
    tables::project,
    zset::ZSet,
};

/// The rows of one block.
#[derive(Debug, Clone, PartialEq)]
pub struct BlockRows {
    pub header: Block,
    pub transactions: Vec<Transaction>,
    pub logs: Vec<Log>,
}

impl BlockRows {
    /// The link of the block.
    pub fn link(&self) -> Link {
        Link {
            number: self.header.block_num,
            hash: self.header.block_hash,
            parent_hash: self.header.parent_hash,
        }
    }

    /// The rows of one kind, with every column.
    pub fn batch(&self, rows: RowKind) -> RecordBatch {
        match rows {
            RowKind::Block => to_batch(vec![self.header.clone()]),
            RowKind::Transaction => to_batch(self.transactions.clone()),
            RowKind::Log => to_batch(self.logs.clone()),
        }
    }
}

/// The chain as a node sees it at one time: blocks from number 0 on, the last of which is the head.
#[derive(Debug, Clone, Default)]
pub struct View {
    canonical: Vec<Arc<BlockRows>>,
    finalized: usize,
}

impl View {
    /// The number of the newest block.
    pub fn head(&self) -> u64 {
        self.canonical.len() as u64 - 1
    }

    /// The number of the finalized block.
    pub fn finalized(&self) -> u64 {
        self.finalized as u64
    }

    /// The block at `number`.
    pub fn block(&self, number: u64) -> Option<&Arc<BlockRows>> {
        self.canonical.get(usize::try_from(number).ok()?)
    }

    /// Whether the block is on the chain.
    pub fn is_canonical(&self, link: &Link) -> bool {
        let there = self.block(link.number.get());
        there.is_some_and(|block| block.link() == *link)
    }
}

/// A chain that goes on and forks.
#[derive(Debug)]
pub struct Chain {
    rng: ChaCha8Rng,
    view: View,
    every: BTreeMap<BlockHash, Arc<BlockRows>>,
}

impl Chain {
    /// A chain with only its genesis block, which is final. `seed` decides the content of every
    /// block.
    pub fn new(seed: u64) -> Self {
        let mut chain = Self {
            rng: ChaCha8Rng::seed_from_u64(seed),
            view: View::default(),
            every: BTreeMap::new(),
        };
        chain.mine(0);
        chain
    }

    /// The chain as it is now.
    pub fn now(&self) -> &View {
        &self.view
    }

    /// Adds a block with this many transactions.
    pub fn mine(&mut self, transactions: usize) {
        let parent = self.view.canonical.last();
        let parent = parent.map_or(BlockHash::new([0; 32]), |parent| parent.header.block_hash);
        let number = self.view.canonical.len() as u64;
        let block = Arc::new(rows(&mut self.rng, number, parent, transactions));
        self.every
            .insert(block.header.block_hash, Arc::clone(&block));
        self.view.canonical.push(block);
    }

    /// Drops the last `depth` blocks, and mines one with each of these numbers of transactions.
    ///
    /// # Panics
    ///
    /// When a finalized block would go.
    pub fn fork(&mut self, depth: usize, transactions: &[usize]) {
        let kept = self.view.canonical.len() - depth;
        assert!(kept > self.view.finalized, "a finalized block should stay");
        self.replace_from(kept, transactions);
    }

    /// As [`fork`](Self::fork), for a network that breaks its own promise.
    pub fn fork_below_finalized(&mut self, depth: usize, transactions: &[usize]) {
        self.replace_from(self.view.canonical.len() - depth, transactions);
    }

    fn replace_from(&mut self, kept: usize, transactions: &[usize]) {
        self.view.canonical.truncate(kept);
        for count in transactions {
            self.mine(*count);
        }
    }

    /// Makes the block at `number` final, and all before it.
    ///
    /// # Panics
    ///
    /// When there is none, or a later one is final.
    pub fn finalize(&mut self, number: u64) {
        assert!((self.view.finalized()..=self.view.head()).contains(&number));
        self.view.finalized = number as usize;
    }

    /// The rows of `table` from block `start` to the head.
    pub fn content(&self, table: &TableConfig, start: u64) -> ZSet {
        let head = self
            .view
            .canonical
            .last()
            .expect("there should be a genesis block");
        self.content_up_to(table, |number| number >= start, &head.link())
    }

    /// The rows of `table` in the blocks that `read` selects by their number, up to `last` and along
    /// its parents. It need not be on the chain any more.
    ///
    /// # Panics
    ///
    /// When there never was such a block.
    pub fn content_up_to(
        &self,
        table: &TableConfig,
        read: impl Fn(u64) -> bool,
        last: &Link,
    ) -> ZSet {
        let mut content = ZSet::default();
        let mut next = self.every.get(&last.hash);
        assert!(next.is_some(), "{last:?} should be a block of the chain");
        while let Some(block) = next {
            next = self.every.get(&block.header.parent_hash);
            if !read(block.header.block_num.get()) {
                continue;
            }
            content.insert(&project(&block.batch(table.kind), table));
        }
        content
    }
}

/// A block whose rows cover every kind of transaction, given enough of them.
fn rows(
    rng: &mut ChaCha8Rng,
    number: u64,
    parent_hash: BlockHash,
    transactions: usize,
) -> BlockRows {
    let seconds = 1_700_000_000 + number * 12;
    let header = Block {
        block_num: BlockNum::new(number),
        timestamp: Timestamp::from_block_secs(seconds, BlockNum::new(number))
            .expect("the time should be in range"),
        block_hash: bytes(rng),
        parent_hash,
        ommers_hash: bytes(rng),
        miner: bytes(rng),
        state_root: bytes(rng),
        transactions_root: bytes(rng),
        receipt_root: bytes(rng),
        logs_bloom: data(rng, 256),
        difficulty: quantity(0),
        total_difficulty: rng.random_bool(0.5).then_some(Quantity::MAX),
        gas_limit: 30_000_000,
        gas_used: rng.random_range(0..30_000_000),
        extra_data: data(rng, 5),
        mix_hash: bytes(rng),
        nonce: rng.random(),
        base_fee_per_gas: Some(quantity(rng.random())),
        withdrawals_root: Some(bytes(rng)),
        blob_gas_used: Some(rng.random()),
        excess_blob_gas: Some(rng.random()),
        parent_beacon_root: Some(bytes(rng)),
        requests_hash: rng.random_bool(0.5).then(|| bytes(rng)),
        // By the number, so that the first few blocks have uncles and none, a size and none.
        size: (number % 4 != 3).then(|| rng.random()),
        ommers: (0..number % 3).map(|_| bytes(rng)).collect(),
        tx_count: transactions as u32,
    };
    let transactions: Vec<_> = (0..transactions)
        .map(|index| transaction(rng, &header, index as u32))
        .collect();
    let mut logs = Vec::new();
    for (index, transaction) in transactions.iter().enumerate() {
        // The first one has two, so a block with a transaction has logs.
        for _ in 0..(index + 2) % 3 {
            let topics = rng.random_range(0..5);
            let mut topic = |place| (place < topics).then(|| bytes(rng));
            logs.push(Log {
                block_hash: header.block_hash,
                block_num: header.block_num,
                timestamp: header.timestamp,
                tx_hash: transaction.tx_hash,
                tx_index: transaction.tx_index,
                log_index: logs.len() as u32,
                topic0: topic(0),
                topic1: topic(1),
                topic2: topic(2),
                topic3: topic(3),
                address: bytes(rng),
                data: data(rng, 40),
            });
        }
    }
    BlockRows {
        header,
        transactions,
        logs,
    }
}

fn transaction(rng: &mut ChaCha8Rng, block: &Block, tx_index: u32) -> Transaction {
    // One more kind than there are types: a legacy transaction is for one chain, or for any.
    let kind = tx_index % 6;
    let tx_type = kind.saturating_sub(1) as i32;
    let priced = tx_type >= 2;
    Transaction {
        block_hash: block.block_hash,
        block_num: block.block_num,
        timestamp: block.timestamp,
        tx_index,
        tx_hash: bytes(rng),
        to: (kind != 1).then(|| bytes(rng)),
        nonce: rng.random(),
        gas_price: Some(quantity(rng.random())),
        gas_limit: rng.random(),
        value: Uint256::new(U256::from_limbs(rng.random())),
        input: data(rng, 9),
        r: bytes(rng),
        // Leading zeros are not written in a number, and have to come back.
        s: FixedBytes::new(std::array::from_fn(|place| {
            if place < 3 { 0 } else { rng.random() }
        })),
        v_parity: rng.random(),
        chain_id: (kind != 0).then_some(1),
        gas_used: rng.random(),
        tx_type,
        max_fee_per_gas: priced.then(|| quantity(rng.random())),
        max_priority_fee_per_gas: priced.then(|| quantity(rng.random())),
        max_fee_per_blob_gas: (tx_type == 3).then(|| quantity(rng.random())),
        from: bytes(rng),
        status: (kind != 0).then(|| rng.random()),
        state_root: (kind == 0).then(|| bytes(rng)),
        // An empty list is a value, and not the same as none.
        access_list: (tx_type >= 1).then(|| {
            let items = (tx_type != 2).then(|| AccessListItem {
                address: bytes(rng),
                storage_keys: List::new(vec![bytes(rng), bytes(rng)]),
            });
            items.into_iter().collect()
        }),
        blob_versioned_hashes: (tx_type == 3).then(|| List::new(vec![bytes(rng)])),
        authorization_list: (tx_type == 4).then(|| {
            List::new(vec![Authorization {
                chain_id: Uint256::new(U256::MAX),
                address: bytes(rng),
                nonce: rng.random(),
                y_parity: u8::MAX,
                r: bytes(rng),
                s: bytes(rng),
            }])
        }),
        // Not the sum that it is on a chain, so that no other column has the same value.
        cumulative_gas_used: rng.random(),
        effective_gas_price: (kind != 0).then(|| quantity(rng.random())),
        contract_address: (kind == 1).then(|| bytes(rng)),
        blob_gas_used: (tx_type == 3).then(|| rng.random()),
        blob_gas_price: (tx_type == 3).then(|| quantity(rng.random())),
    }
}

fn bytes<const N: usize, K>(rng: &mut ChaCha8Rng) -> FixedBytes<N, K> {
    FixedBytes::new(std::array::from_fn(|_| rng.random()))
}

fn data(rng: &mut ChaCha8Rng, length: usize) -> Vec<u8> {
    (0..length).map(|_| rng.random()).collect()
}

fn quantity(number: u64) -> Quantity {
    let number = U256::from(number).try_into();
    number.expect("a u64 should be in range")
}
