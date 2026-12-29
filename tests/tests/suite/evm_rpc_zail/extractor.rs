//! One running extractor, with a client, a manager and a store of its own.

use std::{
    path::Path,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering,
        },
    },
    time::Duration,
};

use tokio::task::JoinHandle;
use zoubun_extractor_evm_rpc::{
    Config,
    RunError,
    StartError,
    rpc::{
        Client,
        Options,
    },
};
use zoubun_table_manager::TableManager;
use zoubun_table_zail::{
    IdSource,
    WriterSetup,
    entry::WriterId,
    file::FileOptions,
};

use super::{
    store::Store,
    wire::Wire,
};

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// IDs that never repeat in this process.
#[derive(Debug)]
pub struct Ids;

impl IdSource for Ids {
    fn unix_millis(&mut self) -> u64 {
        0
    }

    fn random(&mut self) -> [u8; 10] {
        let mut random = [0; 10];
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        random[2..].copy_from_slice(&id.to_be_bytes());
        random
    }
}

fn new_writer() -> WriterSetup {
    let id = u128::from(NEXT_ID.fetch_add(1, Ordering::Relaxed));
    WriterSetup {
        id: WriterId::new(id.to_be_bytes()),
        ids: Box::new(Ids),
        options: FileOptions::default(),
    }
}

/// How an extractor ended by itself.
#[derive(Debug)]
pub enum Stop {
    AtStart(StartError),
    Later(RunError),
}

/// Runs in a task. Dropping it kills the extractor.
#[derive(Debug)]
pub struct Extractor {
    pub wire: Wire,
    pub store: Arc<Store>,
    task: JoinHandle<Stop>,
}

impl Extractor {
    /// Starts one between the node at `url` and the tables in `root`.
    pub fn start(config: &Config, url: &str, root: &Path) -> Self {
        let wire = Wire::new(url);
        let store = Arc::new(Store::new(root));
        let options = Options {
            // A look at the chain can be held for longer than a request usually takes.
            timeout: Duration::from_secs(300),
            ..Options::default()
        };
        let client = Arc::new(Client::new(wire.clone(), options));
        let tables = TableManager::new(Arc::clone(&store) as _, Box::new(Ids));
        let config = config.clone();
        let task = tokio::spawn(async move {
            let started = zoubun_extractor_evm_rpc::new(&config, &client, &tables, new_writer);
            match started.await {
                Err(err) => Stop::AtStart(err),
                Ok(running) => {
                    let Err(err) = running.await;
                    Stop::Later(err)
                }
            }
        });
        Self { wire, store, task }
    }

    pub fn has_ended(&self) -> bool {
        self.task.is_finished()
    }

    /// Waits until the extractor ends by itself.
    pub async fn ended(mut self) -> Stop {
        (&mut self.task)
            .await
            .expect("the extractor should not panic")
    }

    /// Ends the extractor wherever it is, and returns once nothing of it runs.
    pub async fn kill(mut self) {
        self.task.abort();
        let ended = (&mut self.task).await;
        assert!(
            ended.is_err_and(|err| err.is_cancelled()),
            "the extractor should have been running"
        );
    }
}

impl Drop for Extractor {
    fn drop(&mut self) {
        self.task.abort();
    }
}
