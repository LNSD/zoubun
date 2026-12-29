//! Decodes that end late, in another order, or not at all.

use std::{
    collections::VecDeque,
    sync::{
        Arc,
        Mutex,
        MutexGuard,
        PoisonError,
    },
    time::Duration,
};

use zoubun_extractor_evm_rpc::{
    BackfillError,
    Table,
    rpc::{
        BlockingPool,
        Decode,
        DecodePool,
        RpcError,
    },
};
use zoubun_extractor_evm_rpc_testing::node::Ask;

use crate::world::{
    World,
    size,
};

/// Long enough for everything that nothing holds back.
const A_WHILE: Duration = Duration::from_secs(10);

/// What becomes of the decodes that come next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fate {
    Run,
    Hold,
    Panic,
}

struct State {
    fate: Fate,
    /// The oldest first.
    held: VecDeque<Decode>,
    most_held: usize,
}

/// Decodes when the test says so. Every clone is the same pool.
#[derive(Clone)]
struct TestPool(Arc<Mutex<State>>);

impl TestPool {
    fn new(fate: Fate) -> Self {
        Self(Arc::new(Mutex::new(State {
            fate,
            held: VecDeque::new(),
            most_held: 0,
        })))
    }

    fn set(&self, fate: Fate) {
        self.state().fate = fate;
    }

    fn held(&self) -> usize {
        self.state().held.len()
    }

    fn most_held(&self) -> usize {
        self.state().most_held
    }

    /// Runs the decode that came last. Returns whether one that came before it still waits.
    fn release_newest(&self) -> bool {
        let newest = self.state().held.pop_back();
        if let Some(decode) = newest {
            decode();
            return self.held() > 0;
        }
        false
    }

    /// Runs one decode after the other, always the newest, and counts those that overtook another.
    async fn release_in_reverse(&self, overtaken: &Mutex<usize>) {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            if self.release_newest() {
                *overtaken.lock().unwrap_or_else(PoisonError::into_inner) += 1;
            }
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // A panic elsewhere is the failure to report, not this one.
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl std::fmt::Debug for TestPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TestPool").finish_non_exhaustive()
    }
}

impl DecodePool for TestPool {
    fn run(&self, decode: Decode) {
        let fate = self.state().fate;
        match fate {
            Fate::Run => decode(),
            Fate::Hold => {
                let mut state = self.state();
                state.held.push_back(decode);
                state.most_held = state.most_held.max(state.held.len());
            }
            Fate::Panic => BlockingPool.run(Box::new(move || {
                let _lost = decode;
                panic!("the decode is told to panic");
            })),
        }
    }
}

/// Blocks 0 to 19 as one range of history, and a tail from block 20 to 23. As many decodes as the
/// pipeline has requests can wait.
fn world_with(pool: &TestPool) -> World {
    let mut world = World::new(&[1; 23]);
    world.node.change(|chain| chain.finalize(20));
    world.config.backfill.partitions = size(1);
    world.options.max_decodes = size(8);
    world.options.decode_pool = Arc::new(pool.clone());
    world
}

fn times_asked(world: &World, number: u64) -> usize {
    let asked = world.node.asked().into_iter();
    asked.filter(|ask| *ask == Ask::Block(number)).count()
}

#[tokio::test(start_paused = true)]
async fn run_with_decodes_in_reverse_order_commits_in_the_order_of_the_chain() {
    //* Given
    let pool = TestPool::new(Fate::Hold);
    let world = world_with(&pool);
    let overtaken = Mutex::new(0);

    //* When
    tokio::select! {
        () = world.run_to_head() => {}
        () = pool.release_in_reverse(&overtaken) => {}
    }

    //* Then
    let overtaken = overtaken.into_inner().expect("no release should panic");
    assert!(overtaken > 5, "only {overtaken} decodes overtook another");
    world.assert_equals_chain().await;
    for stored in world.read_all().await {
        assert_eq!(stored.retracted, 0, "each row is stored once");
    }
}

#[tokio::test(start_paused = true)]
async fn run_with_a_fork_while_the_tail_decodes_ends_equal_to_the_chain() {
    //* Given
    let pool = TestPool::new(Fate::Run);
    let world = world_with(&pool);
    let overtaken = Mutex::new(0);
    let fork = async {
        tokio::time::sleep(A_WHILE).await;
        pool.set(Fate::Hold);
        world.node.change(|chain| chain.mine(1));
        tokio::time::sleep(A_WHILE).await;
        assert_eq!(pool.held(), 1, "block 24 is read, and not decoded");
        // What waits for its decode is a block that the chain no longer has.
        world.node.change(|chain| chain.fork(3, &[2, 2, 2, 2]));
        pool.release_in_reverse(&overtaken).await;
    };

    //* When
    tokio::select! {
        () = world.run_to_head_of(25) => {}
        () = fork => {}
    }

    //* Then
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_one_decode_held_asks_for_the_blocks_after_it() {
    //* Given
    let pool = TestPool::new(Fate::Run);
    let world = world_with(&pool);
    // Block 20 opens the tail at once. Then block 0 comes alone, and the others after it.
    world.node.delay(Ask::Block(0), Duration::from_secs(1));
    for number in (1..20).chain(21..=23) {
        world.node.delay(Ask::Block(number), Duration::from_secs(3));
    }
    let hold = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        pool.set(Fate::Hold);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        pool.set(Fate::Run);
        tokio::time::sleep(A_WHILE).await;
        let asked = [1, 2, 3, 4, 5].map(|number| times_asked(&world, number));
        let seen = (pool.held(), asked, world.read(Table::Blocks).await);
        pool.release_newest();
        seen
    };

    //* When
    let ((), (held, asked, blocks)) = tokio::join!(world.run_to_head(), hold);

    //* Then
    assert_eq!(held, 1, "only block 0 is held");
    assert_eq!(asked, [1, 1, 1, 1, 0], "4 blocks may wait for block 0");
    assert_eq!(blocks.position, 0, "and none overtakes it");
    assert_eq!(blocks.inserted, 4, "the tail does not wait");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_every_decode_held_keeps_the_bound_and_stops_asking() {
    //* Given
    let pool = TestPool::new(Fate::Run);
    let mut world = world_with(&pool);
    // Nothing starts before block 20 has opened the tail.
    for number in (0..20).chain(21..=23) {
        world.node.delay(Ask::Block(number), Duration::from_secs(1));
    }
    world.config.backfill.requests = size(6);
    world.config.backfill.reorder_blocks = 8;
    world.options.max_decodes = size(3);
    // Fewer than wait for a decode, so one that waits is no open request.
    world.options.max_requests = size(2);
    let overtaken = Mutex::new(0);
    let hold = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        pool.set(Fate::Hold);
        tokio::time::sleep(A_WHILE).await;
        let history = (0..20).filter(|number| times_asked(&world, *number) > 0);
        let seen = (pool.held(), history.collect::<Vec<_>>());
        tokio::select! {
            () = pool.release_in_reverse(&overtaken) => {}
            () = tokio::time::sleep(Duration::from_secs(60)) => {}
        }
        seen
    };

    //* When
    let ((), (held, asked)) = tokio::join!(world.run_to_head(), hold);

    //* Then
    assert_eq!(held, 3, "the bound is used");
    assert_eq!(asked, (0..6).collect::<Vec<_>>(), "6 requests are not done");
    assert_eq!(pool.most_held(), 3, "and the bound is kept to the end");
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_with_a_decode_that_panics_stops_before_its_block() {
    //* Given
    let pool = TestPool::new(Fate::Run);
    let mut world = world_with(&pool);
    // All others are decoded by then.
    world.node.delay(Ask::Block(5), Duration::from_secs(5));
    let break_down = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        pool.set(Fate::Panic);
    };

    //* When
    let (err, ()) = tokio::join!(world.run(), break_down);

    //* Then
    let err = err.backfill_error();
    assert!(
        matches!(err, BackfillError::Read(RpcError::DecodeLost)),
        "got {err:?}"
    );
    assert_eq!(times_asked(&world, 5), 1, "it is not asked for again");
    for stored in world.read_all().await {
        assert!(stored.position <= 5, "block 5 is not called read");
    }
    world.options.decode_pool = Arc::new(BlockingPool);
    world.run_to_head().await;
    world.assert_equals_chain().await;
}

#[tokio::test(start_paused = true)]
async fn run_after_a_stop_during_a_decode_stores_each_row_once() {
    //* Given
    let pool = TestPool::new(Fate::Run);
    let mut world = world_with(&pool);
    // Nothing above the first block of the tail, so all is settled.
    world.node.change(|chain| chain.finalize(23));
    world.node.delay(Ask::Block(5), Duration::from_secs(5));
    let hold = async {
        tokio::time::sleep(Duration::from_secs(3)).await;
        pool.set(Fate::Hold);
    };
    tokio::join!(world.run_for(A_WHILE), hold);
    assert_eq!(pool.held(), 1, "block 5 is not decoded when all stops");
    world.options.decode_pool = Arc::new(BlockingPool);

    //* When
    tokio::join!(world.run_to_head(), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        pool.release_newest();
    });

    //* Then
    world.assert_equals_chain().await;
    for stored in world.read_all().await {
        assert_eq!(stored.retracted, 0, "no row is stored twice");
    }
}
