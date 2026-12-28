---
name: "pattern-protocol-core"
description: "Protocol logic as a pure core, a thin async shell and narrow seams, so that a checker runs the production code. Load when writing a protocol with several actors or a crash in the middle, or code that must run in a simulation"
type: "core"
scope: "global"
---

# Protocol Core (Pure State Machine, Thin Shell)

## Rule

Write a protocol once, in Rust, in three layers. A protocol needs them when it has more than one actor, or can crash halfway, and a bug in it would lose or corrupt stored state.

- **The core** is a pure, synchronous function from a state and an event to a new state and a list of actions. It does no I/O, reads no clock and draws no random number. Identifiers and times are given to it as data.
- **The shell** is thin and async. It performs the actions and feeds each result back as an event. It takes no protocol decision, so it has no branch on a protocol value.
- **The seams** are narrow traits for storage and randomness, each with an in-memory implementation. A test swaps the seam and nothing else. Time needs no trait: `tokio::time` is the seam, and a paused runtime replaces its clock.

The core's state, events and actions are plain data that is `Clone`, `Eq`, `Hash` and `Debug`. Their collections are ordered (`Vec`, `BTreeMap`, `BTreeSet`), because the iteration order of a `HashMap` differs between runs and breaks replay.

**Invariants are written once**, as predicates over the core's state, in one module. The model check, the model tests, the simulation oracle and the debug assertion before a durable write all call the same predicates.

**A fault is an event.** A lost reply, a crash and a pause are part of what can happen to the core. Never inject one with a test-only branch in protocol code.

**An operation whose result is unknown is never repeated blindly.** It may have succeeded. The core first learns what happened, unless the operation is idempotent.

**A write at a seam has three outcomes, and its type names each:** applied, not applied and unknown. A timeout is unknown.

## Examples

1. **Decide in the core, act in the shell**
A writer publishes a version with a conditional put, and the reply can be lost.

```rust
// ❌ Bad — the decision sits between two awaits, so no checker can reach it. The blind retry
// found its own first put, took it for another writer's, and gave up a lease it held.
async fn publish(store: &impl Store, version: Version) -> Result<(), PublishError> {
    if store.put_if_absent(version).await.is_err() {
        store.put_if_absent(version).await.map_err(PublishError::Fenced)?;
    }
    Ok(())
}
```

```rust
// ✅ Good — every order of events is a sequence of calls, so a checker can try them all
fn step(state: State, event: Event) -> (State, Vec<Action>) {
    match (state, event) {
        (State::Putting(version), Event::PutUnknown) => {
            (State::Checking(version), vec![Action::Get(version)])
        }
        // ...
    }
}
```

2. **Give the unknown outcome a variant**
A claim of a name times out, but the store applied it.

```rust
// ❌ Bad — a timeout reads as "not applied". The caller tried again, met its own first claim, and
// took it for another writer's.
async fn claim(&self, name: &Name) -> Result<(), ClaimFailed>;
```

```rust
// ✅ Good — the caller cannot handle the error without meeting the case
enum ClaimError {
    /// Not applied: the name was taken
    Taken,
    /// Applied, or not, or applied later: read the name before the next claim
    Unknown(StoreError),
}
```

## Why It Matters

A bug in such a protocol needs a rare order of events, and no hand-written test tries that order. A checker does, but only on code it can call without a runtime. A model written apart from the code would be checked in its place, and the two would drift.

## Pragmatism Caveat

A single-threaded data structure has no order of events to explore, so it needs no core and shell. It gets a model test. A single conditional write with no retry is also simpler as a plain function.

## Checklist

- [ ] The core is synchronous and has no I/O, clock or randomness
- [ ] The shell has no branch on a protocol value
- [ ] Each seam is a narrow trait with an in-memory implementation, and time goes through `tokio::time`
- [ ] State, events and actions are `Clone`, `Eq`, `Hash` and `Debug`, with ordered collections only
- [ ] The invariants are predicates in one module, and every check calls them
- [ ] Faults are events, with no test-only branch in the core
- [ ] The error type of each write at a seam tells "not applied" from "unknown"
- [ ] An unknown result leads to a read, or the operation is idempotent

## References

- [principle-inversion-of-control](principle-inversion-of-control.md) - Foundation: Collaborators are passed in
- [principle-idempotency](principle-idempotency.md) - Foundation: When repeating an operation is safe

## External References

- [Materialize persist, `state.rs`](https://github.com/MaterializeInc/materialize/blob/8a5905bce1a02fa53e73af74060f7b6e932a1d35/src/persist-client/src/internal/state.rs): state transitions as pure synchronous functions
- [Materialize persist, `apply.rs`](https://github.com/MaterializeInc/materialize/blob/8a5905bce1a02fa53e73af74060f7b6e932a1d35/src/persist-client/src/internal/apply.rs#L484-L488): the compare-and-set loop around them, and why an indeterminate result is not retried
- [SlateDB, `slatedb-txn-obj`](https://github.com/slatedb/slatedb/blob/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb-txn-obj/src/lib.rs): storage behind a trait
- [SlateDB, `invariants.rs`](https://github.com/slatedb/slatedb/blob/3ee33690c516a40a863cd693bd06d77d13de0f06/slatedb/src/manifest/invariants.rs): invariants as plain predicates, run before every compare-and-set
