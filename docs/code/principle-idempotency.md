---
name: "principle-idempotency"
description: "Idempotency — make operations safe to retry and replay. Load when writing extraction jobs, database writes, API handlers, resource startup/teardown, or retry logic"
type: "principle"
scope: "global"
---

# Idempotency (Safe Retries and Replays)

**MANDATORY for ALL code in the workspace**

## Rule

Design state-altering operations so that running them twice has the same observable effect as running them
once. Whether explicit machinery is needed depends on who calls the operation:

1. **Stream consumers and extraction runs** → required. A run resumes from its last committed watermark after
   any crash; the same blocks _will_ be processed again.
2. **API handlers receiving external requests** → required, unless the operation is one of the genuinely
   non-idempotent cases below and says so in its docs. Clients retry on timeout, and a proxy that gives up at
   fifteen seconds does not cancel the work already committed behind it.
3. **Resource acquisition and release** (`connect`, `spawn`, `shutdown`, `close`) → required. Two concurrent
   callers must not open two pools; a double `shutdown()` must not error.
4. **Pure in-process functions** → nothing to do. `plan_segments(rows, target)` is idempotent by construction:
   same input, same output, no effects.

If re-running an operation produces a duplicate row, a second connection, a second revision, or a different
result, it is not idempotent. Key writes on a natural identity with `on conflict do nothing`, share the
in-flight future, and guard "already done" state.

## Examples

1. **Replay-safe commit**
   A run drains blocks into segments and records how far it got. A crash between the write and the watermark
   update means the same range is processed again.

```rust
// ❌ Bad — duplicates on every replay, and the watermark moves in a separate statement.
// Crash after the insert: the range is re-read and inserted a second time, and the table
// now double-counts every row in it. Crash after the watermark update but before the insert
// commits: the range is skipped forever, and the gap is invisible until a query returns short.
async fn commit_range(db: &Pool, table: TableId, segments: &[Segment], next: BlockNumber)
    -> Result<(), CommitError>
{
    for segment in segments {
        sqlx::query!("insert into segments (table_id, path, rows) values ($1, $2, $3)",
            table.get(), segment.path, segment.rows)
            .execute(db).await?;
    }
    sqlx::query!("update watermarks set next_block = $2 where table_id = $1",
        table.get(), next.get())
        .execute(db).await?;
    Ok(())
}
```

```rust
// ✅ Good — rows key on the segment's natural identity, and the watermark moves in the SAME
// transaction, so a replay after a crash (or a shifted batch boundary) is an exact no-op.
async fn commit_range(db: &Pool, table: TableId, segments: &[Segment], next: BlockNumber)
    -> Result<(), CommitError>
{
    let mut tx = db.begin().await?;
    for segment in segments {
        sqlx::query!(
            "insert into segments (table_id, first_block, last_block, path, rows)
             values ($1, $2, $3, $4, $5)
             on conflict (table_id, first_block, last_block) do nothing",
            table.get(), segment.first.get(), segment.last.get(), segment.path, segment.rows)
            .execute(&mut *tx).await?;
    }
    sqlx::query!(
        "insert into watermarks (table_id, next_block) values ($1, $2)
         on conflict (table_id) do update set next_block = excluded.next_block",
        table.get(), next.get())
        .execute(&mut *tx).await?;
    tx.commit().await?;
    Ok(())
}
```

The key must come from the data, not from the writer: the same block range maps to the same row, whichever
attempt produced it.

2. **Share the in-flight future, not just the result**
   A pool's `lease_for` can be called concurrently by several tasks before any connection has finished opening.

```rust
// ❌ Bad — two concurrent callers both find the map empty and both dial the endpoint.
// The second one wins the map; the first leaks a connection for the life of the process,
// and the endpoint counts two clients against a per-client rate limit.
pub async fn lease_for(&self, network: Network) -> Result<Arc<Client>, LeaseError> {
    if let Some(client) = self.clients.lock().await.get(&network) {
        return Ok(client.clone());
    }
    let client = Arc::new(Client::connect(spec_for(network)?).await?);
    self.clients.lock().await.insert(network, client.clone());
    Ok(client)
}
```

```rust
// ✅ Good — the cell is the synchronization point, so N concurrent callers await one connect.
// A failed connect leaves the cell empty, so the next call retries instead of caching the failure.
pub async fn lease_for(&self, network: Network) -> Result<Arc<Client>, LeaseError> {
    let cell = self.clients.entry(network).or_default();
    let client = cell
        .get_or_try_init(|| async { Client::connect(spec_for(network)?).await.map(Arc::new) })
        .await?;
    Ok(client.clone())
}
```

The same shape governs teardown, which runs from a cancellation, from a signal handler, and from the failure
path of startup: `shutdown()` takes its state (`std::mem::take`, `Option::take`) before awaiting, so the second
call has nothing left to do instead of awaiting already-joined handles and returning a `JoinError` that masks
the original failure. It joins all extractors so one hung task cannot block the rest. Wherever a resource guards
"already done" state the rule is the same: re-registering a registered table is a no-op, and a closed writer
drops the batch instead of erroring.

## Why It Matters

Every durable path here assumes retries. A run resumes from its committed watermark, so it _will_ re-process
blocks it already wrote; without a natural key and `on conflict do nothing`, the first crash silently doubles
every row in the table, and nothing surfaces it until a downstream aggregate is wrong by exactly one batch.

The same logic governs anything a client can call twice. A request a proxy gave up on is still running
server-side, so the client that retries must land on the same row rather than a second one. And a pool that
opens a second connection because two tasks raced holds it open for the life of the process, because nothing
holds a handle to it.

## Pragmatism Caveat

Some operations genuinely cannot be idempotent: dropping a table twice is not the same as dropping it once.
The response is not machinery but honesty — the operation says so in its docs, and the interface that exposes
it puts a confirmation or a dry run between the caller and the effect. An undocumented non-idempotent retry
path is always wrong.

Equally, do not bolt idempotency keys onto pure functions or onto in-process calls where the caller controls
execution. A planner, a formatter, and an encoder need nothing.

## Checklist

Before committing code, verify:

- [ ] Every write reachable from a run or a retried request keys on a natural identity and uses
      `on conflict do nothing` (or an equivalent upsert)
- [ ] Progress markers (watermarks, cursors, offsets) commit in the same transaction as the data they mark
- [ ] Lazily-created resources share one in-flight future, and a failed creation leaves nothing cached
- [ ] `shutdown()`/`close()` take their state before awaiting, and are safe to call twice
- [ ] Cleanup on a failure path joins all resources so one hung task cannot block the rest
- [ ] Deliberately non-idempotent operations say so in their docs

## References

- [principle-validate-at-edge](principle-validate-at-edge.md) - Related: The boundary that accepts a request is
  where its identity key is established
- [principle-least-surprise](principle-least-surprise.md) - Related: `connect`/`shutdown`, `start`/`stop` carry
  an implied "safe to call again" contract
- [principle-type-driven-design](principle-type-driven-design.md) - Related: Model "already done" as state the
  type carries, not as a fact the caller must remember

## External References

- [Idempotency in Depth (Luca Palmieri)](https://lpalmieri.com/posts/idempotency/)
- [Exactly-Once Semantics Are Possible (Confluent)](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)
