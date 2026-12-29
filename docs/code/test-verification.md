---
name: "test-verification"
description: "Exhaustive model checks of a protocol core with Stateright: when one is owed, world and bounds, always and sometimes properties, what a result shows. Load when verifying a protocol, writing a Stateright model or reporting a model check"
type: "core"
scope: "global"
---

# Model Checks

A model check runs the production core through every order of events within stated bounds. It is owed by every protocol that needs a [protocol core](pattern-protocol-core.md). A single-threaded data structure gets a [model test](test-model.md) instead.

The checker is Stateright, pinned to an exact version in the manifest. Read the documentation of that version, because its `Model` trait changes between versions.

## The Checker Runs the Production Code

`Model::next_state` calls the core's transition function. What is written for the check is only the world: which events can occur, and a pure model of each seam. A protocol rule written again in the model would be checked in place of the one that ships.

```rust
// ❌ Bad — the model decides that a writer is fenced. The check passed for a month while the
// core, which nobody called, treated the same reply as a success.
fn next_state(&self, last: &World, event: Event) -> Option<World> {
    let mut next = last.clone();
    if last.store.newest() > last.writer.version {
        next.writer.phase = Phase::Fenced;
    }
    Some(next)
}
```

```rust
// ✅ Good — the world answers, the core decides
fn next_state(&self, last: &World, happening: Happening) -> Option<World> {
    let mut next = last.clone();
    let event = next.store.perform(happening);
    (next.writer, next.pending) = step(next.writer, event);
    Some(next)
}
```

- **The world answers only what the core asked for.** It keeps the actions that `step` returned and offers an outcome for those alone. An outcome derived from the core's state would hide an action that the core forgot.
- **Faults are events of the world:** a lost reply, a failed write, a crash with a restart. A pause needs no event, because the checker tries every order.
- **A model of a seam is tied to the in-memory implementation** by a conformance test, which runs the same random operations on both and compares each result. A seam whose in-memory implementation is itself a pure value needs no second model.
- **The crate that owns a seam owns its model.** A store has one model, in its own crate, and the check of each protocol on the store uses it. With a model per protocol, one lets a listing miss a new object and the other does not, and both pass their conformance tests, because neither test tries that case.

## Properties

- `Property::always` calls the shared invariant predicates.
- `Property::sometimes` names the states a useful check must reach, so that a check that explores nothing fails.
- **Each invariant is shown to fail** when the rule that protects it is removed. Remove it by hand, record the trace in the PR, and restore it.
- Do not limit the depth or the number of states of a check that asserts an invariant. A search that stops early finds no counterexample, and `assert_properties` then passes. Bound the world instead, for example by its number of writers.

## Say What Was Shown

A model check is exhaustive within its bounds. It is not a proof for every size, and no document or PR calls it one. Report the bounds, the number of states explored and the result.

## Other Tools

- **Kani** is allowed, not required, for a pure function over fixed-size data when its harness finishes in minutes. It needs very small bounds on heap data and an unwind bound on every loop, and it does not cover concurrency.
- **Verus** is not used, because the core would have to be written in its subset of Rust.
- **Quint** states what an outside system promises, or a design that has no core yet, beside the check and not in its place. [quint-spec](quint-spec.md) says when a specification is owed.

## Placement

A model check is an in-tree module named `check_<protocol>`. Small bounds, which finish in seconds, are a unit test. Larger bounds are the same check in a test marked `#[ignore = "large bound"]`.

## Checklist

- [ ] `next_state` calls the production core, and the model holds no protocol rule
- [ ] Every fault the protocol must survive is an event of the world
- [ ] Each separate model of a seam has a conformance test, and is in the crate that owns the seam
- [ ] Invariants are the shared predicates, and each was seen to fail without its rule
- [ ] There is a `sometimes` property for each outcome that matters
- [ ] The world is bounded, not the search
- [ ] The PR states bounds, states explored and result, and does not say "proof"

## References

- [pattern-protocol-core](pattern-protocol-core.md) - Related: The core, its seams and its invariants
- [test-model](test-model.md) - Related: Checks for data structures
- [test-running](test-running.md) - Related: The commands

## External References

- [Stateright](https://docs.rs/stateright)
- [Kani: Rust feature support](https://model-checking.github.io/kani/rust-feature-support.html)
- [Using Lightweight Formal Methods to Validate a Key-Value Storage Node in Amazon S3](https://doi.org/10.1145/3477132.3483540): failures and crashes as operations of the check (§4.4, §5)
