---
name: "test-simulation"
description: "Deterministic simulation tests: when one is owed, one seed for order, time, randomness, faults and restarts, a stated oracle, scenarios the seeds must reach, failing seeds kept as regressions. Load when writing or debugging a simulation or a fault-injecting store, or writing async code whose guarantees depend on the order of events across calls, actors or restarts, or that spawns tasks, waits or draws random numbers under a simulation"
type: "core"
scope: "global"
---

# Deterministic Simulation

A simulation runs production code in one process, from a single component to a whole query, and **one seed decides everything that could differ between two runs**: the order of execution, time, randomness, faults and the fake chain. A bug that needs a rare order of events is then found by trying seeds and replayed by repeating one.

It is owed by async code with a guarantee that depends on the order of events across calls, actors or restarts. A guarantee that one call can break on its own, such as how often a failed read is retried, needs only a test of that call.

A [model check](test-verification.md) of a protocol core does not replace it: the check never runs the shell, the encoding or the calls to the store.

## What Makes It a Simulation

- No wall clock, no real network, no disk, and no random number that does not come from the seed. Storage is an in-memory implementation of its seam.
- **It states its oracle:** what must hold on every seed. A simulation with no oracle is not a test.
- **A failing run prints its seed**, and that seed reproduces the run. A seed that found a bug is kept in the simulation's list of regressions, with a comment that names the bug.

A seed names a run of one version of the code. Every task and every request draws from the seed in turn, so a change that adds or removes one shifts every later choice, and an old seed may no longer reach its bug. Keep the schedule that matters as a fixed case as well.

## Faults of a Storage Seam

The backend under the seam takes its faults from the seed. A write can fail before it is applied, be applied with its reply lost, or be **applied late**: the caller has its error, and the write takes effect afterwards.

Without the late effect, a run never has this order: a writer times out, reads the name, finds nothing and gives up, and then its write appears.

```rust
// ❌ Bad — whatever the caller reads after the error stays true
Fate::Timeout => Err(timeout()),
```

```rust
// ✅ Good — the write stays in flight, and the seed decides when it lands
Fate::Late => {
    self.in_flight.push(write);
    Err(timeout())
}
```

A write that was sent and can still be applied is **in flight**, also when its fate is to succeed. It belongs to the store and not to the call, so it stays in flight when its caller is dropped.

## A Restart Is a Fault

The seed also decides when a process stops. A restart drops the clients of that process, in the middle of their calls, and starts new ones on the same store. Clients of other processes keep running. **The store and its writes in flight remain**, because a remote store does not know that its caller is gone.

```rust
// ❌ Bad — the restart takes back what the process had sent, so no old write can meet the new process
fn restart(&mut self, process: usize) {
    self.store.in_flight.retain(|write| write.process != process);
    self.clients[process] = start_clients(&self.store);
}
```

```rust
// ✅ Good — only the memory of one process is lost, and its old writes can still land
fn restart(&mut self, process: usize) {
    self.clients[process] = start_clients(&self.store);
}
```

## An Oracle Under Unknown Outcomes

While a write is in flight, more than one result is right. The oracle is then **permitted, and exact at quiescence**: during the run each result is one that some allowed order of the writes gives, and when nothing is in flight the state is the model's, exactly.

A create times out, and a read finds nothing. Both "absent" and "present" are permitted for the next read. After the create lands, only "present" is.

An oracle that demands one result during the run fails on correct code. It is then loosened until it passes, and checks nothing.

## The Seeds Reach Every Scenario

A simulation names the situations it exists for, such as a write that lands after a restart. It counts how often its runs were in each one, prints the counts, and **fails when the default seeds miss one**. It is what a `sometimes` property is to a model check.

```rust
// ❌ Bad — a change of the odds made late writes vanish, and every seed stayed green
run_seeds(0..DEFAULT_SEEDS, simulate);
```

```rust
// ✅ Good — a scenario that no seed reached fails the test by its name
let reached = count_scenarios(run_seeds(0..DEFAULT_SEEDS, simulate));
let missed = SCENARIOS.iter().filter(|name| !reached.contains_key(*name));
let missed = missed.collect::<Vec<_>>();
assert!(missed.is_empty(), "the seeds should reach every scenario: {missed:?}");
```

A scenario does not replace the fixed case of a bug. Seeds can reach the scenario and still miss the bug.

## How the Seed Decides the Order

What the code under test does decides which of two ways applies.

### Code That Spawns Nothing: Poll the Calls by Hand

When the code spawns no task and waits only for the seam, the simulation needs no runtime. It holds the future of each running call, and the seed picks the one to poll next. The seam gives up its turn between the request, its effect and its reply, as often as the seed says.

```rust
// ❌ Bad — each call ends before the next one starts, so two claims never overlap
for claim in claims {
    outcomes.push(block_on(claim));
}
```

```rust
// ✅ Good — the seed picks who goes on, so a claim can start between another's effect and its reply
let next = rng.random_range(0..running.len());
let mut context = Context::from_waker(Waker::noop());
if let Poll::Ready(outcome) = running[next].as_mut().poll(&mut context) {
    outcomes.push(outcome);
    drop(running.swap_remove(next));
}
```

### Code That Spawns or Waits: a Seeded Runtime

The runtime is a single-threaded tokio runtime with paused time. On its own it always runs tasks in the same order. DataFusion passes every task it spawns through a process-wide hook, `JoinSetTracer`, and the harness uses it to make a task give up its turn when the seed says so. That can produce any order of the runnable tasks.

This holds only while nothing else is random:

- **No `RepartitionExec` in the plan.** It walks a hash map whose hasher is seeded from memory addresses and the clock, so the same seed gives different runs. The harness's session turns repartitioning off. Several source partitions still run at once, and are merged by a `CoalescePartitionsExec`.
- **No blocking pool.** Its threads are outside the runtime, and no seed decides when they finish. The harness panics on a blocking task that DataFusion spawns.
- **No iteration over a `HashMap`** whose order can reach an output, a task or an event.

## Keeping Production Code Simulable

- Spawn through `datafusion::common::runtime` (`SpawnedTask`, `JoinSet`). It wraps tokio's types, and a task spawned with tokio's own is not under the seed.
- Wait and read the time through `tokio::time`. `std::time::Instant` and `chrono::Utc::now` keep running while the simulation's clock is paused.
- Reach storage and randomness through a seam that the caller passes in.

```rust
// ❌ Bad — invisible to the harness: the task runs whenever tokio picks it, and the wall clock
// makes the upload time out on a slow machine only
let deadline = std::time::Instant::now() + UPLOAD_LIMIT;
let upload = tokio::spawn(async move { store.put(run).await });
```

```rust
// ✅ Good — the seed decides when the upload runs, and paused time decides when it expires
let upload = SpawnedTask::spawn(async move { store.put(run).await });
let stored = tokio::time::timeout(UPLOAD_LIMIT, upload.join()).await;
```

## Placement

**The fault store lives in a test-support crate beside the crate that owns the seam**, `crates/<crate>-testing`, and is used only as a dev-dependency. The simulations, the replays and the tests of every crate on that seam share it. When each table format writes its own, one of them leaves out the late write, and its simulation passes without the case that loses data.

The harness and the simulations live in the top-level `tests/` package: the harness in its library, the simulations in the `simulation` module of its suite. A simulation of a single component is there too, because it shares the harness. The package puts them in the e2e tier, but they need no chain node, so they have a nextest profile of their own.

## Checklist

- [ ] Time, order, randomness, faults, restarts and the chain all come from the seed
- [ ] The faults of a storage seam include a write that is applied after its caller got an error
- [ ] A restart keeps the store and its writes in flight
- [ ] The fault store is the one of the crate that owns the seam
- [ ] The oracle allows only permitted results during the run, and is exact when nothing is in flight
- [ ] The simulation writes nothing to disk
- [ ] The oracle is stated in the test's doc comment and checked on every seed
- [ ] The same seed was run twice and gave the same events
- [ ] The default seeds reach every named scenario, and the counts are printed
- [ ] No plan holds a `RepartitionExec`, and no code under the simulation uses the blocking pool
- [ ] Each seed that found a bug is in the list of regressions

## References

- [test-organization](test-organization.md) - Related: The e2e tier
- [test-verification](test-verification.md) - Related: The exhaustive check of a protocol core, and who owns a seam's model
- [test-running](test-running.md) - Related: The commands, and how to replay a seed
- [rust-async](rust-async.md) - Related: Who owns a spawned task

## External References

- [SlateDB, `slatedb-dst`](https://github.com/slatedb/slatedb/tree/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-dst): a seeded simulation of the real database with a failing object store
- [SlateDB, `clock.rs`](https://github.com/slatedb/slatedb/blob/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-common/src/clock.rs) and [`rand.rs`](https://github.com/slatedb/slatedb/blob/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-common/src/rand.rs): clock and randomness behind seams
- [Using Lightweight Formal Methods to Validate a Key-Value Storage Node in Amazon S3](https://doi.org/10.1145/3477132.3483540): why determinism is needed to replay and shrink a failure (§4.3)
