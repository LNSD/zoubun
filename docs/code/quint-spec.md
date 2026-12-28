---
name: "quint-spec"
description: "Quint specifications: what they state and where they live, three layers, guarded actions, variants, state per actor, observations, language limits, what a result shows. Load when creating or editing a .qnt file, or reporting a Quint check"
type: "core"
scope: "global"
---

# Quint Specifications

**MANDATORY for ALL `.qnt` files in the workspace**

A Quint specification states a protocol at the level of its design: actors, messages, faults and invariants. The Rust core is the only implementation. Every protocol that owes a [model check](test-verification.md) also owes a specification, and [replayed traces](quint-replay.md) tie the two together.

## What a Specification States

**Only what depends on interleaving, faults and restarts**, and what an outside system promises. It is what Rust and its types cannot hold. A guarantee that one call can break on its own is a Rust predicate, checked on the crate by a test or a [simulation](test-simulation.md).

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
- **State is grouped per actor**, as a map from its ID. The network and the storage are separate variables.
- **`init` fills every map**, because `get` on a missing key is undefined.
- **Time is a round counter**, never a clock.

## Assumptions, Properties and Tests

- Assumptions about communication, failures and time are `const`s, given values by an instance module. A `run` checks each, because `assume` is not enforced.
- **Each major action has an `observation`**, a state that only it can reach. An observation seen in no trace means the check explored less than it seems.
- At least one invariant is a property of the protocol, not a bound on a type.
- Instances are small: three actors.
- Fixed scenarios are `run`s in `<system>_test.qnt`, apart from the specification. Their names end in `Test`, or `quint test` skips them.

## Names and Scope

- An action has the name of the core's event, and an invariant the name and meaning of its Rust predicate, both in camel case.
- The header says what the specification covers, what it leaves out, and which core it belongs to. The two change in the same change.
- A specification lives at `crates/<crate>/specs/<system>.qnt`, in the crate whose behavior it states. A specification of another crate imports it by relative path, in the direction of the Cargo dependency. `.quint/` is for scratch output and is ignored.

## Say What Was Shown

| Check | Claim |
|---|---|
| `quint run` | No violation in N traces with seed S |
| `quint verify`, on an instance | Holds for this instance, up to the step bound if the backend has one |
| Induction or Lean, with the constants left open | Holds for every value |

## Language Limits

- A `match` takes one level. Match again inside the arm.
- Strings are compared and nothing else. Use a record for a composite identifier.
- There are no loops and no early return. Use `map`, `filter`, `fold` and `if`/`else`.
- An empty collection needs a type annotation.
- A definition cannot take the name of a built-in, such as `put` or `to`.

## Checklist

- [ ] Every action and invariant depends on interleaving, a fault or a restart, or observes one that does
- [ ] The file is in `crates/<crate>/specs/`
- [ ] Every action is a guard and assignments, with its logic in a `pure def`
- [ ] Choices are variants, and `init` fills every map
- [ ] Every assumption is a `const` with a `run` that checks it
- [ ] Every major action has an observation, and each was seen
- [ ] At least one invariant is a property of the protocol
- [ ] Actions and invariants carry the names used in the Rust core
- [ ] The header states what is covered and left out
- [ ] The reported result claims no more than its check shows

## References

- [quint-replay](quint-replay.md) - Related: Tying the specification to the core
- [test-verification](test-verification.md) - Related: The exhaustive check of the core itself
- [test-running](test-running.md) - Related: The commands

## External References

- [Quint modeling guidelines](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/modeling/index.md)
- [Quint language constraints](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/language/constraints.md)
- [Quint verification plans](https://github.com/informalsystems/quint/blob/2cc1e378af2d6099e952de647182488c54e7d4be/skills/quint/guidelines/verification/index.md)
