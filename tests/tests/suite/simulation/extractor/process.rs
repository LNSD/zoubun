//! One extractor, with a client and a manager of its own.

use std::{
    convert::Infallible,
    sync::{
        Arc,
        Mutex,
        PoisonError,
    },
    time::Duration,
};

use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use zoubun_extractor_evm_rpc::{
    Config,
    RunError,
    StartError,
    rpc::{
        Client,
        Inline,
        Options,
    },
};
use zoubun_extractor_evm_rpc_testing::node::ScriptedNode;
use zoubun_file_store_testing::faults::FaultStore;
use zoubun_table_manager::TableManager;
use zoubun_table_zail::{
    IdSource,
    WriterSetup,
    entry::WriterId,
    file::FileOptions,
};

#[derive(Debug)]
struct SeededIds(ChaCha8Rng);

impl IdSource for SeededIds {
    fn unix_millis(&mut self) -> u64 {
        self.0.random_range(0..1 << 47)
    }

    fn random(&mut self) -> [u8; 10] {
        self.0.random()
    }
}

/// A manager that knows nothing but the store.
pub fn tables(store: FaultStore, rng: &mut ChaCha8Rng) -> TableManager {
    TableManager::new(Arc::new(store), ids(rng))
}

fn ids(rng: &mut ChaCha8Rng) -> Box<dyn IdSource> {
    Box::new(SeededIds(ChaCha8Rng::seed_from_u64(rng.random())))
}

/// How an extractor ended.
pub enum Stop {
    AtStart(StartError),
    Later(RunError),
}

/// Runs until it fails.
pub async fn extract(
    config: Config,
    node: ScriptedNode,
    store: FaultStore,
    seed: u64,
) -> Result<Infallible, Stop> {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let options = Options {
        timeout: Duration::from_secs(2),
        // Few enough that a node can fail for good.
        retries: 2,
        jitter_seed: rng.random(),
        // No seed decides when another thread is done.
        decode_pool: Arc::new(Inline),
        ..Options::default()
    };
    let client = Arc::new(Client::new(node, options));
    let tables = tables(store, &mut rng);
    let rng = Mutex::new(rng);
    let new_writer = || {
        // A panic elsewhere is the failure to report, not this one.
        let mut rng = rng.lock().unwrap_or_else(PoisonError::into_inner);
        WriterSetup {
            id: WriterId::new(rng.random()),
            ids: ids(&mut rng),
            options: FileOptions::default(),
        }
    };
    let started = zoubun_extractor_evm_rpc::new(&config, &client, &tables, new_writer);
    let running = started.await.map_err(Stop::AtStart)?;
    running.await.map_err(Stop::Later)
}
