# Before and after

Referenced from [SKILL.md](SKILL.md) section *Before and After*. Same distinction throughout: the
*before* line names what was edited, the *after* line names what changed for the project and for the
people and agents using it.

The examples are illustrative: they show the shape of a good message in zoubun's subject matter, not
commits that exist in its history.

## A whole message, from the user's seat

**A reorg left a running count too high.** The branch closed an issue that showed the query, its output,
and why the output was wrong. The first message was written from the diff anyway:

```
fix(zoubun): retract rows of a replaced block from the aggregate state

An aggregate's state is updated from the delta stream, so a retraction must reach every accumulator that consumed the retracted rows; the retraction path skipped groups created after the fork point.

- `DeltaAccumulator::retract` walks every group touched since the fork block, not only groups that existed before it
- Groups whose weight returns to zero are dropped from the state
- A block replaced twice in a row is retracted once per replacement
- Add `GroupIndex::touched_since`, a lookup of groups by the first block that wrote them
- State the rule in `docs/feat/`, and pin it with integration and end-to-end tests
```

Every sentence is true, and a reader still cannot say what went wrong for whom. The summary is the
mechanism in the abstract; two bullets name internal types; one lists the documents and tests the diff
already shows. Written from what the issue reported:

```
fix(zoubun): undo a replaced block's rows in every aggregate

After a one-block reorg at height 100, `SELECT sender, count(*) FROM transfers GROUP BY sender` kept counting the transfers of the replaced block for any sender first seen in it. The count stayed too high until restart. The cause: retractions reached only the groups that existed before the fork.

- A sender first seen in a replaced block disappears from the result, instead of lingering with a stale count
- A group whose rows are all retracted is dropped, so the result matches a fresh query over the canonical chain
- A block replaced twice in a row is undone once per replacement, because each replacement retracts what the previous one added
```

The symptom is reproducible from the summary alone, and each bullet is a query result and what it now
shows.

## Titles

**The RPC cache served blocks a reorg had replaced.**

| | |
|---|---|
| Before | `refactor(zoubun-source-evm-rpc): key the block cache by hash` |
| After | `fix(zoubun-source-evm-rpc): stop serving a reorged-out block from the cache` |

The first names a key change, which the diff shows in one line. The second names what the source
stopped doing to every query over a reorged range.

**The code rule corpus arrived from an existing setup, deliberately vendored.**

| | |
|---|---|
| Before | `docs(code): copy in 17 code rules` |
| After | `docs(code): give agents the code rules this workspace is held to` |

Counting files is the diff's job. The second says what the documents are for, which is why copying
rather than writing from scratch was correct.

**The repository gained CI running format, clippy and tests.**

| | |
|---|---|
| Before | `chore(ci): add ci.yml with six jobs` |
| After | `chore(ci): gate every change on clippy and the test tiers` |

The first describes a file. The second states the new guarantee: the checks are a gate, not a
suggestion written in prose.

**Block numbers stopped being plain integers in the source API.**

| | |
|---|---|
| Before | `refactor(zoubun-source-blockchain): replace u64 with a BlockNum newtype` |
| After | `refactor(zoubun-source-blockchain): stop a block range accepting a timestamp` |

The first is a type swap. The second is the caller mistake the swap made unrepresentable, which is the
part worth protecting from a well-meaning future edit.

**A SQL function that decodes event logs against an ABI signature.**

| | |
|---|---|
| Before | `feat(zoubun-udfs-evm): add an evm_decode_log UDF` |
| After | `feat(zoubun-udfs-evm): decode event logs into columns inside a query` |

The first describes a function. The second names what a user can now do without leaving SQL.

## Bullets

From the commit that made the EVM RPC source retry failed calls.

Before:

```
- Add `RetryPolicy` to `retry.rs`
- Call `with_backoff` around each RPC request
```

After:

```
- Retry an RPC call on rate limiting and timeouts with backoff, so a busy provider slows a query instead of failing it
- Fail a malformed request at once, because retrying it spends the provider's rate limit and fails the same way
```

## Full-message bodies

Keep each summary and bullet on one physical line. Do not hard-wrap the body; there is no body character
limit and GitHub wraps text to fit the display.

```
feat(zoubun-sql): reject an unknown setting when the statement is parsed

A `SET` with a misspelled key was accepted and silently ignored, so a user who meant to lower the confirmation depth kept the default and never learned why.

- Reject an unknown key before the statement runs, naming the key and the settings that exist
- Reject a value of the wrong type the same way, so a setting is either applied or refused, never dropped
- Leave known settings' defaults untouched, so existing queries behave as before
```

```
docs(code): let an error-handling task load the error conventions alone

The error conventions lived inside the module-layout code rule, so an agent that needed them also loaded unrelated layout conventions against a fixed context budget.

- Give errors their own code rule, which `/code-rules` loads on its own
- Leave the module document to layout and visibility, so neither answers questions about the other
- Cross-link both, so arriving at either one still leads to the convention actually wanted
```

```
chore(deps): bump async-trait floor to 0.1.89
```
