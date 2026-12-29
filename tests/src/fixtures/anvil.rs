//! A local Anvil node, whose chain a test controls block by block.
//!
//! It mines only when it is told to. What the tests rely on was checked on Anvil 1.8.6, the version of
//! the `e2e` shell:
//!
//! - With `--slots-in-an-epoch N`, the `finalized` block is 2N below the newest one, and the genesis
//!   block on a shorter chain. With 0, every block is final.
//! - After `evm_revert`, and after `anvil_reorg`, a replaced block is not found by its hash.
//! - `anvil_reorg` without transactions leaves the new blocks empty, and also replaces the block that
//!   is `finalized`.
//! - A snapshot can be taken back to once.
//! - Two blocks with the same parent, time and transactions are one block with one hash. So another
//!   branch has to hold other transactions.

use std::{
    path::Path,
    process::Stdio,
    time::Duration,
};

use anyhow::{
    Context as _,
    bail,
};
use bytes::Bytes;
use serde_json::{
    Value,
    json,
};
use tokio::process::{
    Child,
    Command,
};
use zoubun_extractor_evm_rpc::rpc::{
    HttpTransport,
    Transport as _,
};

use crate::journal::Journal;

/// The chain ID that Anvil reports unless it is given another.
pub const CHAIN_ID: u64 = 31_337;

/// The first of the accounts that Anvil creates with a balance and signs for.
const SENDER: &str = "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266";
const RECEIVER: &str = "0x70997970c51812dc3a010c7d01b50e0d17dc79c8";

/// Creates a contract that emits its call data twice: with its first word and the caller as topics,
/// and without a topic.
///
/// The contract is `CALLDATACOPY(0, 0, size); LOG2(0, size, calldata[0], caller); LOG0(0, size)`.
const EMITTER_CODE: &str = "0x6d365f5f37335f35365fa2365fa0005f52600e6012f3";

/// Creates nothing: it calls [`EMITTER`] and then reverts, which undoes the call.
///
/// The code is `CALL(gas, EMITTER, 0, 0, 0, 0, 0); REVERT(0, 0)`.
const UNDOING_CODE: &str = "0x5f5f5f5f5f735fbdb2315678afecb367f032d93f642f64180aa35af15f5ffd";

/// Where the first transaction of [`SENDER`] puts a contract.
const EMITTER: &str = "0x5fbdb2315678afecb367f032d93f642f64180aa3";

const START_DEADLINE: Duration = Duration::from_secs(20);

/// A transaction to mine.
#[derive(Debug, Clone, Copy)]
pub enum Tx {
    /// Creates the contract that [`Emit`](Self::Emit) calls. Only the first transaction of a chain
    /// can be this one.
    CreateEmitter,
    /// A legacy transaction that sends this much wei.
    Transfer(u64),
    /// A call with an access list that emits two logs, with this number in both.
    Emit(u64),
    /// A create that calls the contract of [`Emit`](Self::Emit) and then reverts.
    UndoneCall,
}

impl Tx {
    fn request(self) -> Value {
        // A fixed limit, because an estimate would run on the state before the pending transactions.
        let mut request = json!({ "from": SENDER, "gas": "0x30d40" });
        let fields = match self {
            Self::CreateEmitter => json!({ "data": EMITTER_CODE }),
            Self::Transfer(wei) => json!({
                "to": RECEIVER,
                "value": format!("{wei:#x}"),
                "gasPrice": "0x2540be400",
            }),
            Self::Emit(number) => json!({
                "to": EMITTER,
                "data": format!("0x{number:064x}07"),
                "accessList": [{
                    "address": EMITTER,
                    "storageKeys": [format!("0x{number:064x}")],
                }],
            }),
            Self::UndoneCall => json!({ "data": UNDOING_CODE }),
        };
        for (name, value) in fields.as_object().into_iter().flatten() {
            request[name] = value.clone();
        }
        request
    }
}

/// Names a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockId {
    pub number: u64,
    /// With the prefix `0x`, as the node writes it.
    pub hash: String,
}

impl std::fmt::Display for BlockId {
    /// Formats the number and the hash.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} ({})", self.number, self.hash)
    }
}

/// A state of the chain that it can be taken back to, once.
#[derive(Debug)]
pub struct Snapshot(Value);

/// A node of its own process and port. Dropping it kills the process.
#[derive(Debug)]
pub struct Anvil {
    _process: Child,
    url: String,
    http: HttpTransport,
    journal: Journal,
}

impl Anvil {
    /// Starts a node on a port that is free, with its files in `dir`.
    ///
    /// # Errors
    ///
    /// Fails if `anvil` is not on `PATH`, ends early or does not listen in time.
    pub async fn start(
        dir: &Path,
        slots_in_an_epoch: u64,
        journal: Journal,
    ) -> anyhow::Result<Self> {
        let log_path = dir.join("anvil.log");
        let log = std::fs::File::create(&log_path).context("no file for the output of Anvil")?;
        let errors = log.try_clone().context("no file for the errors of Anvil")?;
        let mut process = Command::new("anvil")
            .args(["--port", "0", "--no-mining", "--slots-in-an-epoch"])
            .arg(slots_in_an_epoch.to_string())
            // It keeps states of old blocks there.
            .env("HOME", dir)
            .stdin(Stdio::null())
            .stdout(log)
            .stderr(errors)
            .kill_on_drop(true)
            .spawn()
            .context("`anvil` did not start: run the tests in `nix develop .#e2e`")?;

        let read_log = || std::fs::read_to_string(&log_path).context("no output of Anvil");
        let listening = async {
            loop {
                let log = read_log()?;
                // The line is complete once its end is there.
                let address = log.split_once("Listening on ").map(|(_, rest)| rest);
                if let Some((address, _)) = address.and_then(|rest| rest.split_once('\n')) {
                    return Ok(address.trim().to_owned());
                }
                if let Some(status) = process.try_wait()? {
                    bail!("Anvil ended with {status}: {log}");
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        let address = tokio::time::timeout(START_DEADLINE, listening).await;
        let address = address.context("Anvil did not listen in time")??;
        let url = format!("http://{address}");
        let http = HttpTransport::create(&url)?;
        let anvil = Self {
            _process: process,
            url,
            http,
            journal,
        };
        let version = anvil.call("web3_clientVersion", json!([])).await;
        anvil.journal.note(format_args!("{version} at {address}"));
        Ok(anvil)
    }

    /// Where the node listens.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Asks the node, past the extractor and its decoder.
    ///
    /// # Panics
    ///
    /// When the node does not answer, or refuses. So does every method below.
    pub async fn call(&self, method: &str, params: Value) -> Value {
        let request = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
        let reply = self.http.send(Bytes::from(request.to_string())).await;
        let reply = reply.expect("Anvil should answer");
        let mut reply: Value = serde_json::from_slice(&reply).expect("a reply should be JSON");
        assert!(reply.get("error").is_none(), "{request} failed: {reply}");
        reply["result"].take()
    }

    /// The block with this tag, such as `latest`.
    pub async fn tagged(&self, tag: &str) -> BlockId {
        id_of(&self.call("eth_getBlockByNumber", json!([tag, false])).await)
    }

    /// The block at this number.
    pub async fn at(&self, number: u64) -> BlockId {
        self.tagged(&format!("{number:#x}")).await
    }

    /// Mines one block with exactly these transactions.
    ///
    /// # Panics
    ///
    /// When the block lacks one of them.
    pub async fn mine(&self, transactions: &[Tx]) -> BlockId {
        for transaction in transactions {
            let request = json!([transaction.request()]);
            self.call("eth_sendTransaction", request).await;
        }
        self.call("evm_mine", json!([])).await;
        let block = self
            .call("eth_getBlockByNumber", json!(["latest", false]))
            .await;
        let mined = block["transactions"].as_array().map(Vec::len);
        assert_eq!(
            mined,
            Some(transactions.len()),
            "the block should have what was sent"
        );
        let block = id_of(&block);
        self.journal
            .note(format_args!("mined {block} with {transactions:?}"));
        block
    }

    /// Notes the present state of the chain.
    pub async fn snapshot(&self) -> Snapshot {
        Snapshot(self.call("evm_snapshot", json!([])).await)
    }

    /// Takes the chain back to `snapshot`. The blocks after it are gone.
    ///
    /// # Panics
    ///
    /// When there was no block after it, or the node still knows the newest one.
    pub async fn revert(&self, snapshot: Snapshot) {
        let orphan = self.tagged("latest").await;
        let reverted = self.call("evm_revert", json!([snapshot.0])).await;
        assert_eq!(reverted, json!(true), "the snapshot should be unused");
        let head = self.tagged("latest").await;
        self.journal.note(format_args!("reverted to {head}"));
        self.assert_orphaned(&orphan).await;
    }

    /// Replaces the newest `depth` blocks with empty ones, whatever is final.
    ///
    /// # Panics
    ///
    /// When the chain gets another length, or the node still knows the old newest block.
    pub async fn reorg(&self, depth: u64) {
        let orphan = self.tagged("latest").await;
        self.call("anvil_reorg", json!([depth, []])).await;
        let head = self.tagged("latest").await;
        self.journal
            .note(format_args!("replaced {depth} blocks up to {head}"));
        assert_eq!(head.number, orphan.number, "the chain should be as long");
        self.assert_orphaned(&orphan).await;
    }

    /// The node does not know `block` any more, so nobody can read it from there.
    async fn assert_orphaned(&self, block: &BlockId) {
        let found = self
            .call("eth_getBlockByHash", json!([block.hash, false]))
            .await;
        assert_eq!(found, Value::Null, "{block} should be gone");
    }
}

fn id_of(block: &Value) -> BlockId {
    let text = |field: &str| block[field].as_str().expect("a block should have an ID");
    let digits = text("number").trim_start_matches("0x");
    BlockId {
        number: u64::from_str_radix(digits, 16).expect("a number should be hexadecimal"),
        hash: text("hash").to_owned(),
    }
}
