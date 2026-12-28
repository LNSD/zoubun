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
- **The whole state is compared after every step.** `from_driver` builds it from [what the production code did](#where-each-variable-comes-from). It never copies a result from the trace.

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

## Where Each Variable Comes From

The trace gives **inputs**: which client acts, what it asks, which fault it meets, that a restart happens. Only the production code and the seam under it give **results**: an outcome, an effect, or a count of either.

| The variable holds | The driver derives it from |
|---|---|
| An input, such as who acted last or what a client asked | The step, recorded when the driver carries it out |
| The state of an actor | The core's state |
| What is stored, and the writes in flight | The seam, read directly, so that no injected fault can touch the reading |
| What a caller was told | The value that the call returned |
| A number the specification gives to something real, such as a version | The real identifiers, numbered in the order the driver first saw them |
| History, such as how often a claim was sent or confirmed | A record the driver keeps |
| The label of the step | Nothing: it is the step itself |

- **A result is never taken from the trace.** A history of results changes only on a value that Rust returned or an effect that the seam shows. The name of the action is not evidence.
- **The label of the step is the only variable left out of the comparison.** The compared struct says so in a comment.

In the example, `claim` makes the call and checks its outcome. That check does not see how often the registry sent the claim.

```rust
// ❌ Bad — the action's name moves the counter. A registry that sent the claim again after the lost
// reply still returned "unknown", and passed
claimLostReply(client, name) => {
    self.claim(client, name, Fate::LostReply, Outcome::Unknown)?;
    self.sent += 1;
},
```

```rust
// ✅ Good — the store says how many claims it got, so the second one shows as a difference
claimLostReply(client, name) => {
    let before = self.store.puts();
    self.claim(client, name, Fate::LostReply, Outcome::Unknown)?;
    self.sent += self.store.puts() - before;
},
```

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
- [ ] The comparison covers every variable of the specification, except one that only labels the step
- [ ] The trace supplies inputs only, and each compared result comes from the core, a returned value or the seam
- [ ] Sampled traces state their seed, samples and steps
- [ ] Each trace that failed is a fixed `run`

## References

- [quint-spec](quint-spec.md) - Related: The specification that is replayed
- [pattern-protocol-core](pattern-protocol-core.md) - Related: The core that is driven
- [test-running](test-running.md) - Related: The command

## External References

- [Quint guidelines: drivers](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/model-based-testing/drivers.md)
- [quint-connect](https://docs.rs/quint-connect)
