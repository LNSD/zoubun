---
name: "logging-errors"
description: "Error logging: mandatory error and error_source fields, chain preservation, context before the error. Load when logging a Result or an error value"
type: "core"
scope: "global"
---

# Error Logging Patterns

**MANDATORY for ALL error logging in this project**

An error log is only useful if it carries the whole failure — the message the caller saw and the chain of
causes beneath it — in the same shape on every service, so monitoring can parse it without knowing which
crate emitted it.

## The Mandatory Error Pattern

**ABSOLUTELY MANDATORY**: every log that includes a `std::error::Error` value carries both fields, exactly:

```rust
error = %err, error_source = logging::error_source(&err)
```

- `error = %err` is the Display form: the immediate error message.
- `error_source = logging::error_source(&err)` is the complete source chain, the Debug form of a
  `Vec<String>`, produced by the workspace `logging::error_source()` utility.

**Field ordering**: `error` and `error_source` are the **last fields before the message string**. Context
fields (`block_height`, `node_id`, and so on) come first, then the error fields, then the message.

```rust
// ✅ Good — context, error pair, message: one shape every dashboard and alert can parse
tracing::error!(
    block_height = %block_height,
    error = %err,
    error_source = logging::error_source(&err),
    "failed to mark the range as running"
);

// ❌ Bad — without error_source the chain stops at the outermost message, so "failed to read the block from the cache" is all
// the on-call engineer ever sees; the refused connection underneath it is lost
tracing::error!(block_height = %block_height, error = %err, "failed to mark the range as running");

// ❌ Bad — Debug on the top-level error logs the struct literal instead of the message it was written to carry
tracing::error!(error = ?err, error_source = logging::error_source(&err), "range extraction failed");

// ❌ Bad — hand-rolled source, and `unwrap()` panics on any error without one
tracing::error!(error = %err, source = %err.source().unwrap(), "range extraction failed");

// ❌ Bad — renamed fields silently break every saved query and alert keyed on `error`/`error_source`
tracing::error!(err = %err, error_chain = logging::error_source(&err), "range extraction failed");

// ❌ Bad — context after the error fields, so the message is no longer the last thing on the line and the
// field order stops being predictable across services
tracing::error!(
    error = %err,
    error_source = logging::error_source(&err),
    block_height = %block_height,
    "range extraction failed"
);
```

## Never Log an Error Without Context

Include the operational identifiers that say which unit of work failed, and a message that says what was
being attempted.

```rust
// ✅ Good — names the work, so the failure can be reproduced from the log line alone
tracing::error!(
    block_height = %block_height,
    table_name = %table_name,
    block_range = ?(start_block, end_block),
    error = %err,
    error_source = logging::error_source(&err),
    "failed to process block range"
);

// ❌ Bad — no identifiers, and a message that fits every failure in the service; nothing to act on at 3am
tracing::error!(error = %err, error_source = logging::error_source(&err), "operation failed");
tracing::error!(error = %err, error_source = logging::error_source(&err), "error");
```

## Error Variables Are Named `err`

Always bind error values as `err`, in match arms and closures alike. Never `e`.

```rust
// ✅ Good — one name for errors everywhere, so the pattern is greppable and reads unambiguously
let block = cache::block_at(&cache, height).await.map_err(|err| {
    tracing::error!(
        block_height = %block_height,
        error = %err,
        error_source = logging::error_source(&err),
        "failed to read the block from the cache"
    );
    Error::BlockRead(err)
})?;

// ❌ Bad — `e` collides with element and entry bindings in the same scope, and hides which value is the error
let block = cache::block_at(&cache, height).await.map_err(|e| {
    tracing::error!(block_height = %block_height, error = %e, error_source = logging::error_source(&e), "failed to read the block from the cache");
    Error::BlockRead(e)
})?;
```

## Error Chain Preservation

Always use the workspace `logging::error_source()` utility. Never assemble the chain by hand from
`err.source()`, which reaches only the immediate cause.

```rust
// ✅ Good — walks the whole chain to the root cause
use crate::logging;

tracing::error!(
    block_height = %block_height,
    error = %err,
    error_source = logging::error_source(&err),
    "range extraction failed"
);

// ❌ Bad — one level deep, so a connection refusal three layers down never reaches the log
tracing::error!(block_height = %block_height, error = %err, source = ?err.source(), "range extraction failed");
```

Given a nested error:

```rust
#[derive(Debug, thiserror::Error)]
#[error("failed to fetch user data")]
struct FetchUserDataError(#[source] QueryExecutionError);

#[derive(Debug, thiserror::Error)]
#[error("failed to execute query")]
struct QueryExecutionError(#[source] DatabaseConnectionError);

#[derive(Debug, thiserror::Error)]
#[error("database connection refused")]
struct DatabaseConnectionError;
```

logging `error = %err, error_source = logging::error_source(&err)` emits:

```text
error = "failed to fetch user data"
error_source = ["failed to execute query", "database connection refused"]
```

## Retry Logging

Retry logging — the level each attempt uses, what a retry line carries, and where it is emitted — is owned by
[rust-errors-retry](rust-errors-retry.md). A retry line is still an error log: the mandatory pattern and the
field ordering above apply to it unchanged.

## Checklist

Before committing code with error logging, verify:

- [ ] All error logs include `error = %err` (Display format)
- [ ] All error logs include `error_source = logging::error_source(&err)`
- [ ] Error and error_source fields are the last fields before the message
- [ ] Context fields (block_height, node_id, etc.) come before error fields
- [ ] No use of `error = ?err` (Debug format for top-level error)
- [ ] No hand-assembled source chain via `err.source()`
- [ ] Error variable named `err` (not `e`)
- [ ] Every error log carries operational context and a specific message
- [ ] The `logging` module providing `error_source()` is imported where errors are logged

## References

- [logging](logging.md) - Related: General structured logging patterns
- [rust-errors-retry](rust-errors-retry.md) - Related: Owns retry log levels and what a retry line carries
