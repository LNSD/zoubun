---
name: "test-simulation"
description: "Deterministic simulation tests: one seed decides scheduling, time, randomness, faults and the fake chain, with a stated oracle and no disk. Load when writing or debugging a simulation, or writing code that spawns tasks, waits or draws random numbers under one"
type: "core"
scope: "global"
---

# Deterministic Simulation

A simulation runs a real query in one process, and **one seed decides everything that could differ between two runs**: the order of tasks, time, randomness, faults and the fake chain. A bug that needs a rare order of events is then found by trying seeds and replayed by repeating one.

## What Makes It a Simulation

- No wall clock, no real network, no disk, and no random number that does not come from the seed. Storage is an in-memory implementation of its seam.
- **It states its oracle:** what must hold on every seed. A simulation with no oracle is not a test.
- **A failing run prints its seed**, and that seed reproduces the run. A seed that found a bug is kept in the simulation's list of regressions, with a comment that names the bug.

A seed names a run of one version of the code. A change that adds or removes a task shifts every later choice, so an old seed may no longer reach its bug. Keep the schedule that matters as a fixed case as well.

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

## An Oracle Under Unknown Outcomes

While a write is in flight, more than one result is right. The oracle is then **permitted, and exact at quiescence**: during the run each result is one that some allowed order of the writes gives, and when nothing is in flight the state is the model's, exactly.

A create times out, and a read finds nothing. Both "absent" and "present" are permitted for the next read. After the create lands, only "present" is.

An oracle that demands one result during the run fails on correct code. It is then loosened until it passes, and checks nothing.

## How the Seed Decides the Order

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

The harness and the simulations live in the top-level `tests/` package: the harness in its library, the simulations in the `simulation` module of its suite. They belong to the e2e tier because they span crates, but they need no chain node, so they have a nextest profile of their own.

## Checklist

- [ ] Time, tasks, randomness, faults and the chain all come from the seed
- [ ] The faults of a storage seam include a write that is applied after its caller got an error
- [ ] The oracle allows only permitted results during the run, and is exact when nothing is in flight
- [ ] The simulation writes nothing to disk
- [ ] The oracle is stated in the test's doc comment and checked on every seed
- [ ] The same seed was run twice and gave the same events
- [ ] The plan holds no `RepartitionExec`, and no code under the simulation uses the blocking pool
- [ ] Each seed that found a bug is in the list of regressions

## References

- [test-organization](test-organization.md) - Related: The e2e tier
- [test-running](test-running.md) - Related: The commands, and how to replay a seed
- [rust-async](rust-async.md) - Related: Who owns a spawned task

## External References

- [SlateDB, `slatedb-dst`](https://github.com/slatedb/slatedb/tree/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-dst): a seeded simulation of the real database with a failing object store
- [SlateDB, `clock.rs`](https://github.com/slatedb/slatedb/blob/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-common/src/clock.rs) and [`rand.rs`](https://github.com/slatedb/slatedb/blob/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-common/src/rand.rs): clock and randomness behind seams
- [Using Lightweight Formal Methods to Validate a Key-Value Storage Node in Amazon S3](https://doi.org/10.1145/3477132.3483540): why determinism is needed to replay and shrink a failure (§4.3)
