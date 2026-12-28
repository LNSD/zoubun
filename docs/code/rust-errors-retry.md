---
name: "rust-errors-retry"
description: "Retry with backon: only transient and idempotent failures, bounded budget, backoff with jitter, notify logging. Load when adding a retry or tuning a backoff"
type: "core"
scope: "global"
---

# Retry

**MANDATORY for ALL Rust code in the workspace**

Retrying is how a transient failure stops being a failure. It is also how a small outage becomes a large one,
so every retry answers four questions before it is written: **is this failure transient, is the operation safe
to repeat, what bounds the attempts, and who is told when they run out.**

Retries are built with [`backon`](https://docs.rs/backon), never with a hand-rolled loop.

## 1. Retry Only What Is Transient

A retry is a bet that the same call will behave differently. That bet is only sound for failures caused by
something outside the request: a connection reset, a timeout, a 503, a database still starting up, a
rate-limit response. A deterministic failure — a malformed payload, a constraint violation, an unauthorized
request — will fail identically every time, so retrying it converts one error into several and delays the
report.

Say which failures qualify with `.when()`, never by retrying everything:

```rust
// ❌ Bad — retries every failure. A 400 from a malformed request is attempted
// twenty times over ten seconds before the caller is told what was wrong with it,
// and the endpoint sees twenty copies of a request it already rejected.
let block = (|| client.block(number))
    .retry(ExponentialBuilder::default().with_max_times(20))
    .await?;
```

```rust
// ✅ Good — the predicate names what is worth repeating; everything else fails
// on the first attempt, with its own error intact.
let block = (|| client.block(number))
    .retry(ExponentialBuilder::default().with_max_times(RETRY_BUDGET))
    .when(FetchError::is_transient)
    .await?;
```

The predicate belongs on the error type as a method (`is_transient`), not inline at the call site: the
question "is this worth retrying" is a property of the failure, and every caller must answer it the same way.

## 2. Retry Only What Is Idempotent

A retried write that is not idempotent produces duplicates, and the duplicate is invisible — the first attempt
succeeded server-side and the response was lost, so the retry looks like a fresh request.

Before adding a retry to anything that mutates state, the operation must key on a natural identity or an
idempotency key, per [principle-idempotency](principle-idempotency.md). Reads are always safe.

## 3. Every Budget Is Bounded

`with_max_times` is mandatory, and a retry that must not exceed a wall-clock budget also carries a deadline.
Unbounded retry does not add resilience: it converts a dependency's outage into an outage of everything that
calls it, and it holds connections, memory, and a task the whole time.

Choose the budget from what the caller can wait for, not from optimism about the dependency. A run resuming
from a watermark can afford to fail and be retried by its supervisor; a request behind a fifteen-second proxy
timeout cannot spend thirty seconds retrying, because the client is already gone.

## 4. Back Off Exponentially, and Jitter Shared Endpoints

Immediate retries hit a struggling dependency hardest at the moment it is least able to answer.
`ExponentialBuilder` is the default policy, with an explicit floor and ceiling:

```rust
// ✅ Good — bounded delay, bounded attempts, and the ceiling keeps the last
// attempts from drifting minutes apart.
let policy = ExponentialBuilder::default()
    .with_min_delay(Duration::from_millis(50))
    .with_max_delay(Duration::from_secs(5))
    .with_max_times(RETRY_BUDGET);
```

Add `.with_jitter()` whenever many callers can retry the same endpoint at once — every extractor reacting to one
provider hiccup will otherwise retry in lockstep and arrive as a synchronized wave, which is the same
thundering herd the backoff was meant to prevent.

## 5. Retry at One Layer

Retries compose multiplicatively. A client that retries three times, called by a fetcher that retries three
times, inside a run that retries three times, is twenty-seven attempts and a budget nobody chose.

Put the retry at the layer that owns the remote call — the client that knows which failures are transient —
and let every layer above it propagate. Where an outer layer must also retry, its budget accounts for the
inner one and the reason is documented at the declaration.

## 6. Logging a Retry

`backon`'s `.notify()` hook is where retry logging happens, and it is the only place it happens: a log line
inside the operation cannot see the attempt number or the delay, and one at the call site cannot see the
attempts that succeeded.

The levels follow from what the reader can act on:

- **Each retried attempt logs at `warn`**, with the error and the delay before the next try. It is a recovered
  failure — real, but not an incident.
- **Budget exhaustion logs at `error`**, once, where the final error is returned. This is the line an operator
  is paged for.
- **A successful first attempt logs nothing.** A retry that succeeded on attempt two has already said so at
  `warn`.

```rust
// ❌ Bad — error per attempt, so a recovered blip pages someone; and the message
// carries neither the delay nor which attempt this was, so the log cannot show
// whether the dependency is degrading or already back.
fn notify_retry(err: &FetchError, _dur: Duration) {
    tracing::error!(error = %err, "fetch failed");
}
```

```rust
// ✅ Good — warn while recovering, with the fields needed to see a trend.
fn notify_retry(err: &FetchError, delay: Duration) {
    tracing::warn!(
        error = %err,
        error_source = logging::error_source(err),
        retry_delay_ms = delay.as_millis(),
        "block fetch failed, retrying"
    );
}

let block = (|| client.block(number))
    .retry(policy)
    .when(FetchError::is_transient)
    .notify(notify_retry)
    .await
    .map_err(|err| {
        tracing::error!(
            error = %err,
            error_source = logging::error_source(&err),
            budget = RETRY_BUDGET,
            "block fetch failed after retries"
        );
        FetchError::BudgetExhausted { number }
    })?;
```

Field names follow the taxonomy in [logging](logging.md); the levels and what belongs in a retry line are
owned here.

## Checklist

Before committing code, verify:

- [ ] Retries use `backon`; no hand-rolled retry loop
- [ ] `.when()` names the transient failures; deterministic errors fail on the first attempt
- [ ] The predicate is a method on the error type, not an inline closure repeated per call site
- [ ] Anything retried that mutates state is idempotent
- [ ] `with_max_times` is set, and a wall-clock deadline where the caller has one
- [ ] `ExponentialBuilder` has an explicit min and max delay
- [ ] `.with_jitter()` is set where many callers share the endpoint
- [ ] Only one layer retries a given call, or an outer budget documents the inner one
- [ ] Attempts log at `warn` through `.notify()`; exhaustion logs once at `error`

## References

- [principle-idempotency](principle-idempotency.md) - Foundation: A retry is only safe because the operation
  is idempotent
- [rust-errors-handling](rust-errors-handling.md) - Related: Propagating the failure that a budget exhaustion
  produces
- [rust-errors-reporting](rust-errors-reporting.md) - Related: The error type the retry predicate inspects
- [logging](logging.md) - Related: Owns the field taxonomy a retry log line uses
- [rust-async-tokio](rust-async-tokio.md) - Related: Deadlines on remote calls, which bound a retry budget
