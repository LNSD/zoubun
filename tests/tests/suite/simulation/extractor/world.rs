//! The extractors, their node, their store and what the oracle knows, advanced one step at a time.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::poll_fn,
    num::NonZeroUsize,
    ops::Range,
    pin::Pin,
    task::Poll,
    time::Duration,
};

use futures::executor::block_on;
use rand::{
    RngExt as _,
    SeedableRng as _,
    rngs::ChaCha8Rng,
};
use tokio::runtime::Runtime;
use zoubun_diff::chain::{
    OpenError,
    TailError,
};
use zoubun_extractor_evm_rpc::{
    Backfill,
    BackfillError,
    Config,
    FinalitySource,
    Link,
    PrepareError,
    ResumePointError,
    RunError,
    StartError,
    Table,
    TableError,
    TableNames,
};
use zoubun_extractor_evm_rpc_testing::{
    chain::Chain,
    node::ScriptedNode,
    zset::ZSet,
};
use zoubun_file_store::{
    GroupId,
    meta::Seq,
};
use zoubun_file_store_testing::{
    calls::Object,
    faults::{
        Effect,
        Fate,
        FaultStore,
        Operation,
    },
    snapshot::{
        Named,
        read_key,
    },
};
use zoubun_schema::block::{
    BlockHash,
    BlockNum,
};
use zoubun_table_manager::{
    REGISTRY,
    TableName,
    Zail,
};
use zoubun_table_zail::entry::{
    Boundary,
    Commit,
    Entry,
    FIRST,
};

use super::process::{
    self,
    Stop,
};

const EXTRACTORS: usize = 2;

const TABLES: [Table; 3] = [Table::Blocks, Table::Transactions, Table::Logs];

const FORK: &str = "a running extractor takes back a replaced block";
const FORK_WHILE_STOPPED: &str = "a restart takes back a replaced block";
const BEYOND_RING: &str = "a fork reaches below the ring";
const NODE_FAILED: &str = "an extractor stops because the node fails too often";
const STORE_FAILED: &str = "an extractor stops because the store fails";
const TAKEN: &str = "a commit is refused, because another extractor was first";
const AFTER_CRASH: &str = "a commit lands after its extractor is gone";
const APART: &str = "an extractor starts on tables that end at different blocks";
const NO_ROWS: &str = "a commit without rows moves the boundary";
const NEWER_FINAL: &str = "a restart keeps a commit that no commit has settled";
const BESIDE: &str = "history is committed after a block of the tail";
const AMID_HISTORY: &str = "an extractor starts on a table whose history is not complete";
const AGAIN: &str = "an extractor opens a table again that it has written to";

/// Every situation that the default seeds must reach.
pub const SCENARIOS: [&str; 13] = [
    FORK,
    FORK_WHILE_STOPPED,
    BEYOND_RING,
    NODE_FAILED,
    STORE_FAILED,
    TAKEN,
    AFTER_CRASH,
    APART,
    NO_ROWS,
    NEWER_FINAL,
    BESIDE,
    AMID_HISTORY,
    AGAIN,
];

struct Extractor {
    number: usize,
    future: Pin<Box<dyn Future<Output = Result<Infallible, Stop>>>>,
}

/// What is stored of one table.
struct Stored {
    table: Table,
    /// The commits, from entry 2 on.
    commits: Vec<Commit>,
    /// Who made them.
    writers: Vec<usize>,
    /// The sum of all of them.
    content: ZSet,
}

/// One request to the store.
struct Sent {
    extractor: usize,
    /// `None` for a listing.
    object: Option<Object>,
    fate: Fate,
}

/// One run.
pub struct World {
    rng: ChaCha8Rng,
    // The extractors hold timers of it, and are dropped first.
    extractors: [Option<Extractor>; EXTRACTORS],
    runtime: Runtime,
    config: Config,
    node: ScriptedNode,
    backend: FaultStore,
    started: usize,
    sent: Vec<Sent>,
    effects: usize,
    tables: BTreeMap<GroupId, Stored>,
    /// How often the run was in each scenario.
    pub reached: BTreeMap<&'static str, usize>,
    /// Everything that happened, one line each.
    pub events: Vec<String>,
}

impl World {
    /// A short chain, an empty store and no extractor. `seed` decides everything that follows.
    pub fn new(seed: u64) -> Self {
        let mut rng = ChaCha8Rng::seed_from_u64(seed);
        let node = ScriptedNode::new(1, rng.random());
        let start = rng.random_range(0..3);
        // Some tables begin without a history.
        let first_of_tail = start + rng.random_range(0..12);
        node.change(|chain| {
            (0..first_of_tail + 3).for_each(|_| chain.mine(1));
            chain.finalize(first_of_tail);
        });
        let mut size = |up_to| NonZeroUsize::MIN.saturating_add(rng.random_range(0..up_to));
        let backfill = Backfill {
            partitions: size(3),
            requests: size(3),
            request_blocks: size(2),
            reorder_blocks: size(4).get(),
            commit_blocks: size(3),
        };
        // Three failures in a row stop an extractor, so some runs need many.
        node.trouble([0, 50, 300][rng.random_range(0..3)]);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build();
        let name = |table: Table| {
            let name = table.to_string().parse::<TableName>();
            name.expect("a table should have a valid name")
        };
        Self {
            config: Config {
                chain_id: 1,
                start_block: BlockNum::new(start),
                backfill,
                finality: FinalitySource::Reported,
                ring_length: rng
                    .random_range(4..12)
                    .try_into()
                    .expect("4 slots should do"),
                poll_interval: Duration::from_secs(1),
                max_restart_delay: Duration::from_secs(4),
                names: TableNames {
                    blocks: name(Table::Blocks),
                    transactions: name(Table::Transactions),
                    logs: name(Table::Logs),
                },
            },
            node,
            // A store that fails ends most runs early. With one that does not, they live long enough
            // to lose the node and to come back.
            backend: match rng.random() {
                true => FaultStore::seeded(rng.random()),
                false => FaultStore::scripted(),
            },
            rng,
            extractors: [const { None }; EXTRACTORS],
            runtime: runtime.expect("a runtime should be built"),
            started: 0,
            sent: Vec::new(),
            effects: 0,
            tables: BTreeMap::new(),
            reached: BTreeMap::new(),
            events: Vec::new(),
        }
    }

    /// Lets one thing happen: mostly, an extractor goes on by one turn.
    pub fn step(&mut self) {
        // The second one is there for a part of the time only.
        let slot = usize::from(self.rng.random_ratio(1, 4));
        match self.rng.random_range(0..1000) {
            0..60 => self.wait(),
            60..85 => self.change_the_chain(),
            85..95 => self.land(),
            95..98 => self.crash(slot),
            _ if self.extractors[slot].is_some() => self.advance(slot),
            _ if slot == 0 || self.rng.random_ratio(1, 50) => self.start(slot),
            _ => {}
        }
    }

    /// Stops everything and applies what is in flight. Then one more extractor, between a node and a
    /// store that do not fail, has to bring the tables to the chain.
    pub fn settle(&mut self) {
        (0..EXTRACTORS).for_each(|slot| self.crash(slot));
        while !self.backend.in_flight().is_empty() {
            self.land();
        }
        self.backend.calm();
        self.node.calm();
        // The number alone may be that of a block that was replaced.
        let head = self.node.chain(|chain| {
            let now = chain.now();
            now.block(now.head()).map(|head| head.link())
        });
        self.start(0);
        for _ in 0..100_000 {
            self.advance(0);
            if self.extractors[0].is_none() {
                // Only a fork can end it, and none happens any more.
                panic!("the last extractor should go on: {:?}", self.events.last());
            }
            let mut reads = self.tables.values().map(Stored::read);
            let is_done = |read: Read| read.unfinished.is_empty() && read.tail == head;
            if self.tables.len() == TABLES.len() && reads.all(is_done) {
                break;
            }
            self.advance_the_clock(Duration::from_millis(10));
        }
        self.crash(0);
        let start = self.config.start_block.get();
        let found = process::tables(self.backend.without_faults(), &mut self.rng);
        for table in TABLES {
            let expected = self.node.chain(|chain| chain.content(table, start));
            let opened = block_on(found.open::<Zail>(name_of(&self.config, table)));
            let opened = opened.expect("the table should be found by its name");
            let mut content = ZSet::default();
            let files = opened.files(FIRST, opened.head());
            for file in files.expect("the head should be known") {
                let batches = block_on(opened.read(&file)).expect("a file should be read");
                batches.iter().for_each(|batch| content.add(batch));
            }
            assert_eq!(content, expected, "{table} should equal the chain");
        }
    }

    fn log(&mut self, event: impl std::fmt::Display) {
        self.events.push(event.to_string());
    }

    fn reach(&mut self, scenario: &'static str) {
        *self.reached.entry(scenario).or_default() += 1;
    }

    fn wait(&mut self) {
        let time = Duration::from_millis(self.rng.random_range(1..1500));
        self.log(format_args!("{time:?} pass"));
        self.advance_the_clock(time);
    }

    fn advance_the_clock(&mut self, time: Duration) {
        self.runtime.block_on(tokio::time::advance(time));
    }

    fn change_the_chain(&mut self) {
        let choice = self.rng.random_range(0..10);
        let counts: Vec<usize> = (0..8).map(|_| self.rng.random_range(0..3)).collect();
        let depth = self.rng.random_range(1..8);
        let event = self
            .node
            .change(|chain| change(chain, choice, depth, &counts));
        self.log(event);
    }

    fn start(&mut self, slot: usize) {
        let number = self.started;
        self.started += 1;
        let ends = self
            .tables
            .values()
            .map(|stored| stored.end().map(|end| end.position));
        let ends: Vec<_> = ends.collect();
        if ends.iter().any(|end| *end != ends[0]) {
            self.reach(APART);
        }
        let mut reads = self.tables.values().map(Stored::read);
        if reads.any(|read| !read.unfinished.is_empty()) {
            self.reach(AMID_HISTORY);
        }
        let (config, node) = (self.config.clone(), self.node.clone());
        let extract = process::extract(config, node, self.backend.clone(), self.rng.random());
        self.extractors[slot] = Some(Extractor {
            number,
            future: Box::pin(extract),
        });
        self.log(format_args!("extractor {number} starts"));
    }

    /// Drops an extractor in the middle of what it does. What it sent stays in flight.
    fn crash(&mut self, slot: usize) {
        if let Some(Extractor { number, .. }) = self.extractors[slot].take() {
            self.log(format_args!("extractor {number} crashes"));
        }
    }

    fn land(&mut self) {
        let in_flight = self.backend.in_flight();
        if in_flight.is_empty() {
            return;
        }
        let write = &in_flight[self.rng.random_range(0..in_flight.len())];
        self.backend.land(write.request);
        self.log(format_args!("lands {}", write.request));
        self.follow_the_effects();
    }

    /// Polls an extractor once, and lets the tasks that were started go on for a few turns.
    fn advance(&mut self, slot: usize) {
        let Some(extractor) = &mut self.extractors[slot] else {
            return;
        };
        let number = extractor.number;
        // The clock stands still, because something is always ready: only `advance_the_clock` moves
        // it.
        let turns = self.rng.random_range(0..4);
        let polled = self.runtime.block_on(async {
            let polled = poll_fn(|context| Poll::Ready(extractor.future.as_mut().poll(context)));
            let polled = polled.await;
            for _ in 0..turns {
                tokio::task::yield_now().await;
            }
            polled
        });
        self.follow_the_requests(number);
        self.follow_the_effects();
        if let Poll::Ready(result) = polled {
            self.extractors[slot] = None;
            let Err(err) = result;
            let text = match &err {
                Stop::AtStart(err) => describe(err),
                Stop::Later(err) => describe(err),
            };
            self.log(format_args!("extractor {number} stops: {text}"));
            self.judge_stop(number, &err, &text);
        }
    }

    fn follow_the_requests(&mut self, extractor: usize) {
        for request in self.backend.requests_from(self.sent.len()) {
            self.log(format_args!("extractor {extractor} sends {request:?}"));
            let object = match request.operation {
                Operation::List => None,
                _ => match read_key(&request.key) {
                    Named::Object(object) => Some(object),
                    Named::Foreign(name) => panic!("{name:?} should not be there"),
                },
            };
            self.sent.push(Sent {
                extractor,
                object,
                fate: request.fate,
            });
        }
    }

    /// Judges every write that was applied.
    fn follow_the_effects(&mut self) {
        let effects = self.backend.effects().split_off(self.effects);
        self.effects += effects.len();
        for (request, effect) in effects {
            self.log(format_args!("{request} is applied: {effect:?}"));
            let Some(Object::Entry(group, seq)) = self.sent[request].object else {
                continue;
            };
            if group == REGISTRY {
                continue;
            }
            match (effect, self.entry(group, seq)) {
                (Effect::Stored, Entry::Create(creation)) => {
                    let mut tables = TABLES.into_iter();
                    let table = tables.find(|table| table.to_string() == creation.table.name);
                    let stored = Stored {
                        table: table.expect("only the three tables should be created"),
                        commits: Vec::new(),
                        writers: Vec::new(),
                        content: ZSet::default(),
                    };
                    self.tables.insert(group, stored);
                }
                (Effect::Stored, Entry::Append(commit)) => {
                    self.judge_commit(group, seq, commit, self.sent[request].extractor);
                    if self.has_stopped(self.sent[request].extractor) {
                        self.reach(AFTER_CRASH);
                    }
                }
                (_, Entry::Append(_)) => self.note_refused(request),
                _ => {}
            }
        }
    }

    /// The entry that the store holds, past its faults.
    fn entry(&self, group: GroupId, seq: Seq) -> Entry {
        let mut objects = self.backend.objects().into_iter();
        let object = Named::Object(Object::Entry(group, seq));
        let stored = objects.find(|stored| read_key(&stored.key) == object);
        let stored = stored.expect("the entry should be stored");
        Entry::decode(&stored.content).expect("a stored entry should decode")
    }

    fn judge_commit(&mut self, group: GroupId, seq: Seq, commit: Commit, writer: usize) {
        let table = self.tables[&group].table;
        let found = process::tables(self.backend.without_faults(), &mut self.rng);
        let opened = block_on(found.open::<Zail>(name_of(&self.config, table)));
        let opened = opened.expect("the table should be found by its name");
        let files = opened
            .files(Seq::new(seq.get() - 1), seq)
            .expect("the commit should be known");
        let rows = files
            .iter()
            .flat_map(|file| block_on(opened.read(file)).expect("a file should be read"));
        let rows: Vec<_> = rows.collect();

        let stored = self
            .tables
            .get_mut(&group)
            .expect("the table should be created");
        let before = stored.read();
        let has_written = stored.writers.contains(&writer);
        rows.iter().for_each(|batch| stored.content.add(batch));
        let known_settled = stored.commits.last().map_or(FIRST, |last| last.settled);
        stored.commits.push(commit.clone());
        stored.writers.push(writer);
        let after = stored.read();

        // Entry 1 creates the table, so commit 2 is the first.
        let end_of = |seq: Seq| {
            let place = usize::try_from(seq.get())
                .expect("a run is short")
                .checked_sub(2)?;
            read(&stored.commits[place].end).tail
        };
        let start = self.config.start_block.get();
        let (expected, settled_is_final) = self.node.chain(|chain| {
            let is_read = |number: u64| {
                let mut unfinished = after.unfinished.iter();
                number >= start && !unfinished.any(|range| range.contains(&number))
            };
            // Below a tail that has not begun, every block is final, and so still on the chain.
            let below = after.first_of_tail.and_then(|first| first.checked_sub(1));
            let below = below.and_then(|below| chain.now().block(below));
            let last = after.tail.or(below.map(|block| block.link()));
            let expected = last.map(|last| chain.content_up_to(table, is_read, &last));
            let expected = expected.unwrap_or_default();
            let is_final = end_of(commit.settled).is_none_or(|settled| {
                let now = chain.now();
                now.is_canonical(&settled) && settled.number.get() <= now.finalized()
            });
            (expected, is_final)
        });
        assert_eq!(
            stored.content, expected,
            "{table} should hold the blocks up to its end at commit {seq}"
        );
        assert!(
            settled_is_final,
            "commit {seq} of {table} settles what is not final"
        );

        let kept_unsettled = commit
            .undoes
            .is_some_and(|undone| undone.from.get() > known_settled.get() + 1);
        let replaced = commit.undoes.is_some_and(|undone| {
            let undone = undone.from.get()..=undone.to.get();
            let mut ends = undone.filter_map(|seq| end_of(Seq::new(seq)));
            self.node
                .chain(|chain| ends.any(|end| !chain.now().is_canonical(&end)))
        });
        let number = |read: &Read| read.tail.map(|link| link.number);
        if commit.undoes.is_none()
            && before.tail != after.tail
            && before.tail.is_some()
            && number(&after) <= number(&before)
        {
            self.reach(FORK);
        }
        if commit.undoes.is_none() && before.tail.is_some() && before.tail == after.tail {
            self.reach(BESIDE);
        }
        if commit.undoes.is_some() && has_written {
            self.reach(AGAIN);
        }
        if replaced {
            self.reach(FORK_WHILE_STOPPED);
        }
        if kept_unsettled {
            self.reach(NEWER_FINAL);
        }
        if rows.is_empty() {
            self.reach(NO_ROWS);
        }
    }

    /// A commit met another entry at its number. Was that one of another extractor?
    fn note_refused(&mut self, request: usize) {
        let object = self.sent[request].object;
        let effects = self.backend.effects().into_iter();
        let mut holders = effects.filter(|(_, effect)| *effect == Effect::Stored);
        let holder = holders.find(|(holder, _)| self.sent[*holder].object == object);
        let (holder, _) = holder.expect("something should hold the number");
        if self.sent[holder].extractor != self.sent[request].extractor {
            self.reach(TAKEN);
        }
    }

    /// Whether an extractor is gone.
    fn has_stopped(&self, number: usize) -> bool {
        let mut running = self.extractors.iter().flatten();
        !running.any(|running| running.number == number)
    }

    fn judge_stop(&mut self, number: usize, stop: &Stop, text: &str) {
        for senseless in [
            "malformed",
            "is not JSON-RPC",
            "unanswered",
            "cannot be stored",
        ] {
            assert!(!text.contains(senseless), "the node makes sense: {text}");
        }
        let is_contradiction = text.contains("contradicts itself");
        let scenario = match stop {
            Stop::AtStart(err) => why_not_started(err),
            // An outage is waited out. What ends a run is a node that keeps contradicting itself.
            Stop::Later(RunError::Restart(err)) => {
                why_not_started(err).filter(|why| *why != NODE_FAILED || is_contradiction)
            }
            Stop::Later(RunError::Head(_) | RunError::Backfill(BackfillError::Read(_))) => {
                is_contradiction.then_some(NODE_FAILED)
            }
            Stop::Later(RunError::Backfill(_)) => None,
            Stop::Later(RunError::Table { source, .. }) => match &**source {
                TableError::Resume(_) | TableError::Append(_) => Some(STORE_FAILED),
                TableError::Tail(TailError::ForkBeyondRing { .. }) => Some(BEYOND_RING),
                // A node that lags may not have the start block for a moment.
                TableError::Open(OpenError::NoBlock { .. })
                | TableError::Tail(TailError::InvalidBlock { .. }) => Some(NODE_FAILED),
                TableError::Open(OpenError::Block(_)) | TableError::Tail(TailError::Block(_)) => {
                    is_contradiction.then_some(NODE_FAILED)
                }
                _ => None,
            },
        };
        let Some(scenario) = scenario else {
            panic!("extractor {number} should not stop for this: {text}");
        };
        if scenario == STORE_FAILED {
            let mut requests = self.sent.iter();
            let failed = requests.any(|sent| sent.extractor == number && sent.fate != Fate::Answer);
            assert!(
                failed || self.started > 1,
                "a store that answers should not stop an extractor: {text}"
            );
        }
        self.reach(scenario);
    }
}

fn why_not_started(err: &StartError) -> Option<&'static str> {
    match err {
        StartError::ReadChain(_) | StartError::Head(_) => Some(NODE_FAILED),
        StartError::OtherChain { .. } => None,
        StartError::Table { source, .. } => match &**source {
            PrepareError::Create(_) => Some(STORE_FAILED),
            PrepareError::ResumePoint(ResumePointError::Block(_)) => Some(NODE_FAILED),
            PrepareError::ResumePoint(_) => None,
        },
    }
}

/// What a boundary says that a table has read.
#[derive(Debug, Default, PartialEq, Eq)]
struct Read {
    /// The last block of the tail.
    tail: Option<Link>,
    /// Where a tail begins that has read nothing.
    first_of_tail: Option<u64>,
    /// The blocks below the tail that are missing.
    unfinished: Vec<Range<u64>>,
}

impl Stored {
    fn end(&self) -> Option<&Boundary> {
        self.commits.last().map(|last| &last.end)
    }

    fn read(&self) -> Read {
        self.end().map(read).unwrap_or_default()
    }
}

/// Mostly adds blocks. Returns what it did.
fn change(chain: &mut Chain, choice: u32, depth: usize, counts: &[usize]) -> String {
    let (head, finalized) = (chain.now().head(), chain.now().finalized());
    let open = (head - finalized) as usize;
    match choice {
        0..5 => {
            chain.mine(counts[0]);
            format!("block {} is mined", head + 1)
        }
        5..8 if open > 0 => {
            let depth = depth.min(open);
            chain.fork(depth, &counts[..depth]);
            format!("the last {depth} blocks are replaced")
        }
        _ => {
            let up_to = finalized + (depth as u64).min(open as u64 / 2);
            chain.finalize(up_to);
            format!("block {up_to} is final")
        }
    }
}

fn name_of(config: &Config, table: Table) -> &TableName {
    match table {
        Table::Blocks => &config.names.blocks,
        Table::Transactions => &config.names.transactions,
        Table::Logs => &config.names.logs,
    }
}

/// Reads the token of a boundary, from its written layout and not with the extractor's own code.
fn read(end: &Boundary) -> Read {
    let Some(token) = end.token.as_deref() else {
        return Read::default();
    };
    let mut rest = token;
    let mut take = |length: usize| {
        let (taken, after) = rest.split_at(length);
        rest = after;
        (taken, after.is_empty())
    };
    let number = |bytes: &[u8]| {
        let bytes = bytes.iter();
        bytes.fold(0, |number: u64, byte| number << 8 | u64::from(*byte))
    };
    let hash = |bytes: &[u8]| BlockHash::try_from(bytes).expect("a hash should have 32 bytes");
    assert_eq!(take(1).0, [1], "the version should be known");
    let mut read = Read::default();
    let mut is_last = if take(1).0 == [1] {
        let at = number(take(8).0);
        let (own, (parent, is_last)) = (hash(take(32).0), take(32));
        read.tail = Some(Link {
            number: BlockNum::new(at),
            hash: own,
            parent_hash: hash(parent),
        });
        is_last
    } else {
        read.first_of_tail = Some(number(take(8).0));
        let (has_hash, is_last) = take(1);
        if has_hash == [1] { take(32).1 } else { is_last }
    };
    while !is_last {
        let next = number(take(8).0);
        read.unfinished.push(next..number(take(8).0));
        for _ in 0..2 {
            let (has_hash, ends) = take(1);
            is_last = if has_hash == [1] { take(32).1 } else { ends };
        }
    }
    read
}

/// The message of an error and of everything that caused it.
fn describe(err: &dyn std::error::Error) -> String {
    let causes = std::iter::successors(Some(err), |cause| cause.source());
    causes
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}
