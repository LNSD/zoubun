# Deciding on a Quint Specification

How to answer the five questions of `/code-test`, and what to do with the answers. The answers go in the pull request or the review, not in the specification's header.

When one is owed and how to write it are rules of `docs/code/quint-spec.md`, and how to write its replay is in `docs/code/quint-replay.md`. The commands are in `docs/code/test-running.md`.

## The Questions

### 1. What design question are we answering?

Ask something that can turn out either way and would change the design: "can a writer be told that its commit counts when another writer is already ahead?" "Does the protocol work?" is too wide to answer.

### 2. What assumptions does the answer depend on?

Name what the design takes from outside: what a store or a chain promises, which faults can happen, who gets a turn. Each one is a constant that an instance can weaken. An assumption that no instance weakens is still only assumed.

### 3. What observable property would a wrong design violate?

Say what a caller or a reader would see, then name the invariant that states it. Keep two kinds apart:

- **Safety:** nothing wrong happens. An invariant can state it.
- **Progress:** something happens in the end. No invariant shows it, and neither does a state that was reached once. A claim of progress says what it assumes of scheduling, recovery and delivery.

### 4. Can we demonstrate the violation by weakening an assumption or removing a rule?

Weaken one thing at a time and follow the trace to the **first failure that someone could observe**. Two outcomes are useful:

- **The property breaks.** Record the counterexample and its first observable failure.
- **Safety holds in this trace.** Say what happens to progress and what remains unknown. One trace that stays safe does not show that the assumption is unnecessary.

Check that the scenario forces the step it is about. If a step can go two ways and the expectation accepts both, the run passes without showing either.

When there is a Rust core, first remove the rule in the Rust check, because that runs the code that ships.

### 5. What evidence does Quint provide beyond our Rust verification?

Find the closest Rust check and ask whether it can reach the same state. These are not answers:

- "It covers the protocol."
- "The replay passes." It shows that the two agree on the traces replayed.

If the answer is unclear, name the gap in the Rust checks or the open design decision before adding a model. Often the Rust check can close the gap itself:

| The guarantee is about | Closest Rust check |
|---|---|
| A state that must not exist | A type that cannot express it |
| One operation | A predicate, called by a test of that operation |
| Observable behavior over many operations | A model test against a simpler, independent reference |
| The order of events in a protocol | A model check of the production core, within explicit bounds |
| The order of events in async code around a core | A simulation |

## A Trace Worked Through: ZAIL

Read at commit `15fa521`, in `crates/zoubun-table-zail/specs/zail_test.qnt`. A writer publishes a numbered entry with an atomic create. It then lists the entries above its own, and reports success only if it sees none.

### An incomplete listing

`entryAboveIsMissedTest`, in `without_consistent_list`. Creates are atomic. Only the listing is weak.

1. Writer 1 publishes entry 2.
2. Writer 2 opens the table, goes on from entry 2 and publishes entry 3.
3. Writer 1 lists the entries above 2. The listing leaves out entry 3.
4. Writer 1 reports that its commit counts.

| Question | Answer |
|---|---|
| 1. Design question | Is an atomic create enough for a writer to know that nobody is ahead of it? |
| 2. Assumption | A listing shows every write that has returned: `CONSISTENT_LIST` |
| 3. Property | A commit that counts was the highest entry when its writer listed: `isHighest` |
| 4. Violation | Step 4 is the first observable failure: a superseded writer reports success. The log itself is sound here, because entry 2 is in it and entry 3 follows it |
| 5. Beyond Rust | The closest check is `src/tests/check_commit.rs`. It reaches the same order of events, but its store always lists completely, so the writer gets a conflict. It cannot show what depends on the listing |

### A missed read

`ownEntryIsMissedTest`, in `without_consistent_read`. The writer's entry is stored and the reply is lost. The writer reads the entry back, and the read may miss it.

The run expects only that there is no conflict, and stops right after the read. So safety holds as far as it goes, and this remains unknown:

- **Whether the writer recovers.** Its comment says that the writer publishes again, is refused and loses only time. The run stops before that retry.
- **What repeated misses do.** The second read may miss the entry too. The core gives up after a fixed number of retries and reports the commit as unresolved. The specification has no such limit.
- **Whether the read missed at all.** The read may also find the entry, and the expectation accepts both.

### What to keep and what to change

- **Keep** the incomplete listing. It forces its step, ends in a failure that a caller sees, and shows a dependency that the Rust check takes as given. Ask question 5 again if that check gains an incomplete listing.
- **Change** the missed read. Force the miss, go on through the refused publish and the next read, and state the outcome for a read that finds the entry and for one that misses again. Until then it supports "no conflict up to the first read" and nothing about recovery.

## What Each Kind of Check Shows

| Evidence | Claim |
|---|---|
| Fixed scenario | This order of events gives this result, for the choices that the scenario pins |
| Sampling: `quint run`, a model test, a simulation | No failure in N runs with these seeds |
| Replay | The core and the specification agree on the traces replayed |
| Exhaustive check: a model check, or `quint verify` on an instance | An invariant holds in every state within the stated bounds, and up to the step bound if there is one |
| Induction, with the constants left open | An invariant holds for every value |

- Say what the check leaves out: the faults, sizes and layers that no run of it can reach.
- In ZAIL, both weakened scenarios are fixed scenarios. The sampled and replayed traces keep every promise of the store, so they say nothing about a weak one.
- Stateright's `eventually` can miss a counterexample that ends in a cycle or passes through a state already visited. Its silence alone does not show progress.

## The Decision

If one of the first four answers is missing, write it before deciding. A missing answer is work to do and no reason to remove. Then:

| Decision | When |
|---|---|
| **Write** | A case of `docs/code/quint-spec.md` holds, and question 5 names what the Rust checks cannot show |
| **Retain** | A case of `docs/code/quint-spec.md` still holds, every answer is concrete, and the scenarios show what they claim |
| **Reduce** | A case still holds, but some actions or invariants only repeat the core's decisions. Keep those that the answers rest on |
| **Remove** | No case holds any more, or question 5 has no answer. First give each scenario that only the specification reached a Rust check, or state the loss in the pull request |

A protocol that has only a Rust model check is no reason to write one.
