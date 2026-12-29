---
name: "quint-spec"
description: "Quint specifications: when one is owed, what they state, where files live, module and instance names, three layers, guarded actions, actors and messages, invariants and observations, language limits. Load when deciding whether a protocol owes a specification, or creating or editing a .qnt file"
type: "core"
scope: "global"
---

# Quint Specifications

**MANDATORY for ALL `.qnt` files in the workspace**

A Quint specification states a protocol at the level of its design: actors, messages, faults and invariants. The Rust core is the only implementation, and [replayed traces](quint-replay.md) tie the two together.

## When One Is Owed

A specification is owed in two cases:

- **The protocol depends on what an outside system promises**, such as a store or a chain. The specification states each promise as a constant, and an instance that switches it off shows what changes.
- **The design is explored before the core exists.** Once the core exists, the specification stays only if the first case holds too.

A protocol whose rules are all in the Rust core, with no outside promise, gets the [model check](test-verification.md) alone. No specification is written for it, because it would be a second copy of the core.

Whether to write, retain, reduce or remove one, and what its result shows, is decided with the `/code-test` skill.

## What a Specification States

**Only what an outside system promises, and what depends on it through interleaving, faults and restarts.** While there is no core yet, the design's own order of events belongs here too. A guarantee that one call can break on its own is a Rust predicate, checked on the crate by a test or a [simulation](test-simulation.md).

```quint
// ❌ Bad — an action per outcome of every call: a second model of the crate, which each change to
// the crate must repeat, and which finds nothing that a test of the call does not
action step = any { listOk, listEmpty, listFailed, sizeOk, sizeFailed, claimOk, claimTaken, claimLate }
```

```quint
// ✅ Good — the claims race and land late, and one read observes them
action step = any { claimOk, claimTaken, claimLate, landLate, restart, holderOk }
```

## Three Layers

Keep the state machine (`var`, `init`, actions), the functional logic (`pure def`) and the properties apart, in that order of dependence. Logic in a `pure def` can be tried on a hand-built state.

**An action is its guard and its assignments.** When the guard is false the action is disabled. A fallback that changes nothing adds a step the real system cannot take, and hides a state where nothing can happen. An action assigns every variable.

```quint
// ❌ Bad — the write "happens" when the slot is taken, so a stuck writer looks alive in every trace
action put(w: int): bool =
  if (slot == Free) all { slot' = HeldBy(w), writers' = writers.set(w, Owner) }
  else all { slot' = slot, writers' = writers }
```

```quint
// ✅ Good — a write that cannot succeed does not happen; its refusal is an action of its own
action putOk(w: int): bool = all {
  slot == Free,
  slot' = HeldBy(w),
  writers' = writers.set(w, Owner),
}
```

## State

- **A closed choice is a variant**, and absence is a variant of its own (`Free | HeldBy(int)`). No sentinel values.
- **A list where order or repetition matters**, a set only where neither does. A set of messages cannot hold the same message twice, so it hides a duplicate delivery.
- **State is grouped per actor**, as a map from its ID to a record. What the actor waits for is a variant in it. The network and the storage are separate variables.
- **A message in flight belongs to the network and not to its sender**, so it survives a restart. It is a variant that carries its data, counted in a map. Sending adds one, and an action of its own delivers it later.
- **`init` fills every map**, because `get` on a missing key is undefined.
- **Time is a round counter**, never a clock.

```quint
// ❌ Bad — the message is in the writer's record, so a restart of the writer takes back what it sent
type Writer = { phase: Phase, sent: Set[int] }
```

```quint
// ✅ Good — the writer can be gone when its message lands, and the same message can be there twice
type Message = Create({ key: int, content: int }) | Delete(int)
var writers: int -> Writer
var inFlight: Message -> int
```

## Assumptions, Properties and Tests

- Assumptions about communication, failures and time are `const`s, given values by an instance module. A `run` checks each, because `assume` is not enforced.
- **An invariant is declared with `invariant`**, under a comment that says it in words. At least one is a property of the protocol, not a bound on a type. What an actor was told is not in the state unless a variable records it.
- **Each major action has an `observation`**, a state that only it can reach, named `<action>Seen`. An observation seen in no trace means the check explored less than it seems.
- Fixed scenarios are `run`s. Their names end in `Test`, or `quint test` skips them.
- **A `run` pins each choice that it is about**, through an action that takes the choice as an argument. `quint test` does not check invariants by itself, so the `run` expects them.

```quint
// ❌ Bad — the read may also find the entry, and the run passes either way
run entryIsMissedTest = init.then(published(1)).then(readBack(1)).expect(not(conflictSeen))
```

```quint
// ✅ Good — what the listing shows writer 1 is the argument, and it leaves out the entry of writer 2
run entryIsMissedTest = init.then(published(1)).then(published(2)).then(listedAs(1, Set())).expect(not(isHighest))
```

## Names and Scope

| Module | File | Holds |
|---|---|---|
| `<system>` | `<system>.qnt` | The specification, with its constants open |
| `<system>_test` | `<system>_test.qnt` | The instance that keeps every promise, its fixed scenarios, and what is sampled and replayed |
| `without_<promise>` | `<system>_test.qnt` | An instance with one promise switched off, and a `run` that shows what changes |
| `<system>_small`, or `<system>_<part>` for each of several | `<system>.qnt` | An instance small enough to visit every state |

- `step` is every action the system can take. `weightedStep` has the same actions for sampling, with the rare ones made rarer.
- An instance is small: about three actors.
- An action has the name of the core's event, and an invariant the name and meaning of its Rust predicate, both in camel case.
- The header says what the specification covers, what it leaves out, and which core it belongs to. The two change in the same change.
- A specification lives at `crates/<crate>/specs/<system>.qnt`, in the crate whose behavior it states. A specification of another crate imports it by relative path, in the direction of the Cargo dependency. `.quint/` is for scratch output and is ignored.

## Language Limits

- A `match` takes one level. Match again inside the arm.
- Strings are compared and nothing else. Use a record for a composite identifier.
- There are no loops and no early return. Use `map`, `filter`, `fold` and `if`/`else`.
- An empty collection needs a type annotation.
- A definition cannot take the name of a built-in, such as `put` or `to`.

## Checklist

- [ ] The protocol depends on an outside promise, or its core does not exist yet
- [ ] Every action and invariant states an outside promise, or what depends on one through interleaving, a fault or a restart. Only with no core yet may it state the design's own order of events
- [ ] The file is in `crates/<crate>/specs/`
- [ ] Every action is a guard and assignments, with its logic in a `pure def`
- [ ] Choices are variants, and `init` fills every map
- [ ] Messages in flight are apart from their sender, and an action of its own delivers each
- [ ] Every assumption is a `const` with a `run` that checks it
- [ ] Every major action has an observation, and each was seen
- [ ] At least one invariant is a property of the protocol
- [ ] Actions and invariants carry the names used in the Rust core
- [ ] The header states what is covered and left out
- [ ] Modules and instances carry the names of the table, and each `run` pins the choices it is about

## References

- [quint-replay](quint-replay.md) - Related: Tying the specification to the core
- [test-verification](test-verification.md) - Related: The exhaustive check of the core itself
- [test-running](test-running.md) - Related: The commands

## External References

- [Quint modeling guidelines](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/modeling/index.md)
- [Quint language constraints](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/language/constraints.md)
- [Quint verification plans](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/verification/index.md)
- [Formal Methods Theater](https://buttondown.com/hillelwayne/archive/formal-methods-theater/)
