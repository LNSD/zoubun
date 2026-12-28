---
name: "quint-replay"
description: "Replaying traces of a Quint specification on the Rust core with quint-connect: a driver with no protocol rule, state compared after every step, stated seeds. Load when writing or debugging a quint-connect driver or a tests/quint-*.rs file"
type: "core"
scope: "global"
---

# Quint Trace Replay

**MANDATORY for ALL `tests/quint-*.rs` files in the workspace**

A replay runs traces of a [specification](quint-spec.md) on the production core, and fails at the first step where the two disagree. It is what stops the design and the code from drifting apart.

## The Driver

- **It calls the production core and holds no protocol rule.** Each action of the specification becomes one event of the core. The driver keeps the core's state and the in-memory seams.
- **It answers from the real seam.** When the specification says a write succeeded, the driver performs the write and fails if it did not.
- **It performs only what the core asked for.** The driver keeps the actions that `step` returned, and fails when the trace performs another one.
- **The whole state is compared after every step.** `from_driver` reads the core and the seams. It never copies a value from the trace.

```rust
// ❌ Bad — the driver decides the outcome itself, so the core could do anything here
putExists(w) => self.writers.insert(w, State::Fenced),
```

```rust
// ✅ Good — the core asked for the put, the seam confirms the trace, and the core decides what follows
putExists(w) => {
    self.perform(w, Action::Put)?;
    ensure!(!self.slot.put_if_absent(w), "the slot should be taken");
    self.deliver(w, Event::PutExists);
},
```

Every branch of the specification's `step` is a named action, because an anonymous one cannot be dispatched. Quint qualifies the variables of an instance module, so the compared struct renames its fields to `<instance>::<module>::<variable>`.

## A Component With No Core

A component that only translates calls to a seam has no `step` to drive. The driver calls its public API, and the specification has **one named action per permitted outcome** of each call it covers. The driver sets up the seam for that outcome, makes the call and fails when the component returned another one.

```rust
// ❌ Bad — the outcome comes from the trace, so the replay passes whatever the component does
claimTaken(name) => self.outcome = Outcome::Taken,
```

```rust
// ✅ Good — the action names the outcome that is expected, and the component gives the one that is compared
claimTaken(name) => {
    self.outcome = self.registry.claim(name);
    ensure!(self.outcome == Outcome::Taken, "the claim should be refused");
},
```

## Traces

- Sampled traces state their `seed`, `max_samples` and `max_steps` in the `#[quint_run]` attribute.
- A trace that failed is kept as a `run` in `<system>_test.qnt`, and replayed with `#[quint_test]`.
- A replay covers the traces it sampled. The exhaustive check of the core is the [model check](test-verification.md).

## Placement

A replay is `crates/<crate>/tests/quint-<suite>.rs`, in the crate that holds the core. It starts the `quint` program, so it has a nextest profile of its own and is in neither the unit nor the integration run.

## Checklist

- [ ] The driver has no branch that decides a protocol outcome
- [ ] The driver fails when the trace performs an action the core did not ask for
- [ ] Without a core, each permitted outcome is a named action, and the driver compares it with what the component returned
- [ ] Effects go through the in-memory seam, and the driver fails when the seam disagrees with the trace
- [ ] The comparison covers every variable of the specification
- [ ] Sampled traces state their seed, samples and steps
- [ ] Each trace that failed is a fixed `run`

## References

- [quint-spec](quint-spec.md) - Related: The specification that is replayed
- [pattern-protocol-core](pattern-protocol-core.md) - Related: The core that is driven
- [test-running](test-running.md) - Related: The command

## External References

- [Quint guidelines: drivers](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/model-based-testing/drivers.md)
- [quint-connect](https://docs.rs/quint-connect)
