---
name: "logging"
description: "Structured logging with tracing: levels, field taxonomy, spans. Load when adding a log line or choosing a level"
type: "core"
scope: "global"
---

# Logging Patterns

**MANDATORY for ALL logging in the zoubun workspace**

A log line is a machine-parseable event, not a sentence: values go in fields, the message names what happened,
and the field taxonomy below is shared by every crate so one query works across all of them.

## Logger Configuration

Log levels come from `RUST_LOG`, read by `tracing_subscriber`'s `EnvFilter`. A bare level sets the
baseline for every target; a comma-separated directive list overrides it per crate or per module.

```bash
export RUST_LOG=info                                       # baseline for every target
export RUST_LOG="info,zoubun_source_evm_rpc=debug"        # baseline plus a per-crate override
```

Use `info` as the default, `debug` for local development, and a targeted directive when debugging one
module. Never run `trace` in production; the volume costs throughput.

## Core Principles

### 1. Use `tracing` Crate Exclusively

Always use the fully qualified `tracing::<macro>!()` form, and `#[tracing::instrument]` for the attribute.
Never use `println!`, `eprintln!`, the `log` crate, or imported tracing macros.

```rust
// ✅ Good — fully qualified, so nothing in scope can shadow the macro or the attribute
tracing::info!(block_height = %block_height, "range started");

#[tracing::instrument(skip_all, fields(block_height = %block_height))]
pub async fn extract_range(block_height: BlockHeight) -> Result<(), Error> {
    // ...
}

// ❌ Bad — an imported `info!`/`instrument` collides with any other macro of that name and hides which
// logging facade a module is on
use tracing::{info, instrument};

#[instrument(skip_all)]
pub async fn extract_range(block_height: BlockHeight) -> Result<(), Error> {
    info!(block_height = %block_height, "range started");
}

// ❌ Bad — bypasses the subscriber: no level filter, no fields, no span context, invisible to log shipping
println!("Range at {} started", height);
eprintln!("Error: {}", err);
log::info!("Range started");
```

### 2. Structured Logging is Mandatory

Always use field-based structured logging. Never interpolate or format values into the message.

```rust
// ✅ Good — every value is a field that can be filtered, grouped, and aggregated
tracing::info!(
    block_height = %block_height,
    table_name = %table_name,
    duration_ms = elapsed.as_millis(),
    "range completed"
);

// ❌ Bad — the values are baked into a string, so no query can select on block_height or sum duration_ms
tracing::info!("Range {} for table {} completed in {}ms", block_height, table_name, elapsed.as_millis());
tracing::info!(format!("Range {} completed", block_height));
tracing::info!(block_height = %block_height, "Range {} completed", block_height);
```

### 3. Line Length and Multiline Formatting

Split any call over 100 characters, or with 3 or more fields, across lines.

Formatting rules:

- Opening parenthesis on the macro line: `tracing::info!(`
- One field per line, indented 4 spaces
- **The message string is the last parameter**, after all fields
- Closing parenthesis and semicolon together: `);`
- Single-line form only for simple calls under 100 characters

```rust
// ✅ Good — multiline once the call passes 100 chars or 3 fields
tracing::error!(
    block_height = %block_height,
    error = %err,
    error_source = logging::error_source(&err),
    "failed to mark the range as running"
);

// ✅ Good — short and simple, so one line stays readable
tracing::info!(chain_id = %chain_id, "chain connected");

// ❌ Bad — runs past the margin, so the fields are unreadable in a diff or a review comment
tracing::error!(block_height = %block_height, error = %err, error_source = logging::error_source(&err), "failed to mark the range as running");
```

### 4. Consistent Log Levels

Choose the level from operational significance. See [Log Level Rules](#log-level-rules).

```rust
// ✅ Good — level matches significance
tracing::error!(error = %err, error_source = logging::error_source(&err), "RPC connection failed");
tracing::info!(chain_id = %chain_id, "chain connected");
tracing::debug!(query = %sql, "executing SQL query");

// ❌ Bad — a routine event at error level pages someone, and a real failure at info level is never seen
tracing::error!("chain connected");
tracing::info!(error = %err, "RPC connection failed");
tracing::debug!(chain_id = %chain_id, "chain connected");
```

### 5. Field Naming Conventions

Always use `snake_case`, and always use the same field name for the same thing across the whole codebase.

```rust
// ✅ Good — snake_case, and the names match the taxonomy below
tracing::info!(
    block_height = %block_height,
    chain_id = %chain_id,
    table_name = %table_name,
    block_height = height,
    duration_ms = elapsed.as_millis(),
    "operation completed"
);

// ❌ Bad — camelCase, abbreviations, and a name that drifts between call sites all break the one query
// an operator writes to follow a range across crates
tracing::info!(blockHeight = %block_height, tableName = %table_name, "operation completed");
tracing::info!(tbl = %table_name, chn = %chain_id, "processing");
tracing::info!(block = %block_height, "range started");
tracing::info!(block_height = %block_height, "range completed");
```

**Standard field names:**

| Resource      | Field Name       | Example                                                  |
| ------------- | ---------------- | -------------------------------------------------------- |
| Chain ID      | `chain_id`       | `chain_id = %chain_id`                                   |
| Block Height  | `block_height`   | `block_height = height`                                  |
| Block Hash    | `block_hash`     | `block_hash = %block_hash`                               |
| Range Start   | `range_start`    | `range_start = start`                                    |
| Range End     | `range_end`      | `range_end = end`                                        |
| Table Name    | `table_name`     | `table_name = %table_name`                               |
| Row Count     | `rows`           | `rows = batch.num_rows()`                                |
| Duration      | `duration_ms`    | `duration_ms = elapsed.as_millis()`                      |
| Retry Attempt | `retry_attempt`  | `retry_attempt = 3`                                      |
| Error         | `error`          | `error = %err` (MANDATORY format)                        |
| Error Source  | `error_source`   | `error_source = logging::error_source(&err)` (MANDATORY) |

## Field Formatting

### 1. Display Formatting (`%`)

Use `%` for values with a human-readable `Display` representation: identifiers, names, enums, and the
top-level error message.

```rust
// ✅ Good — Display renders the value as an operator reads it
tracing::info!(block_height = %block_height, table_name = %table_name, status = %range_status, "range state changed");

// ❌ Bad — Debug on a type that has Display logs `BlockHeight("...")` instead of the id
tracing::info!(block_height = ?block_height, "range started");
```

### 2. Debug Formatting (`?`)

Use `?` for complex types, collections, and error source chains. Primitive numeric types take no prefix.

```rust
// ✅ Good — `?` for structured values, no prefix for numbers
tracing::debug!(
    config = ?config,
    headers = ?request_headers,
    error_source = logging::error_source(&err), // returns DebugValue<Vec<String>>
    retry_attempt = 3,
    duration_ms = elapsed.as_millis(),
    row_count = rows.len(),
    "request processed"
);
```

### 3. Avoid Redundant Context

Set shared context once on the span. Do not repeat a field the enclosing span already carries.

```rust
// ✅ Good — block_height enters every event through the span, so each line stays about what happened
#[tracing::instrument(skip_all, fields(block_height = %block_height))]
pub async fn extract_range(block_height: BlockHeight) -> Result<(), Error> {
    tracing::info!("range started");

    match fetch_range().await {
        Ok(_) => tracing::info!("range completed"),
        Err(err) => tracing::error!(
            error = %err,
            error_source = logging::error_source(&err),
            "range extraction failed"
        ),
    }

    Ok(())
}

// ❌ Bad — block_height is duplicated on every event under the span, doubling the payload and inviting the two
// copies to disagree
#[tracing::instrument(skip_all, fields(block_height = %block_height))]
pub async fn extract_range(block_height: BlockHeight) -> Result<(), Error> {
    tracing::info!(block_height = %block_height, "range started");
    // ...
}
```

## Log Level Rules

### 1. Error Level

`tracing::error!` is for unrecoverable failures, data-loss risk, and compromised system integrity: data
corruption, a critical resource unavailable, an unexpected error needing immediate attention.

```rust
// ✅ Good — a failure an operator must act on
tracing::error!(
    block_height = %block_height,
    error = %err,
    error_source = logging::error_source(&err),
    "data corruption detected"
);

// ❌ Bad — routine events at error level train operators to ignore the level that pages them
tracing::error!("extractor started");
tracing::error!(retry_attempt = 1, "retrying connection");
```

### 2. Warn Level

`tracing::warn!` is for recoverable failures and degraded operation: performance degradation, resource limits
approaching, deprecated functionality in use.

Retry logging — which level each attempt uses, what a retry line must carry, and where it is emitted — is
owned by [rust-errors-retry](rust-errors-retry.md). This document owns the field names it uses.

```rust
// ✅ Good — degraded but self-correcting, and the fields show the trend
tracing::warn!(memory_usage_percent = 85, "memory usage approaching limit");
tracing::warn!(
    block_height = %block_height,
    duration_ms = elapsed.as_millis(),
    "range extraction time exceeded threshold"
);

// ❌ Bad — a success and a routine step at warn level bury the degradations worth reading
tracing::warn!("range completed");
tracing::warn!("starting database query");
```

### 3. Info Level

`tracing::info!` is for important state changes and lifecycle events: extractor startup and shutdown, chain
connection, a range starting and completing, a reorg detected and applied, configuration changes.

```rust
// ✅ Good — a lifecycle event worth one line in production
tracing::info!(
    block_height = %block_height,
    table_name = %table_name,
    duration_ms = elapsed.as_millis(),
    "range completed"
);

// ❌ Bad — per-batch and per-step detail at info level floods the production stream
tracing::info!(batch_size = 100, "processing batch");
tracing::info!("checking database connection");
```

### 4. Debug Level

`tracing::debug!` is for detailed execution flow and diagnostics: query execution, intermediate processing
steps, expected error conditions during normal operation, resource allocation.

```rust
// ✅ Good — diagnostic detail, off by default in production
tracing::debug!(query = %sql, params = ?query_params, "executing database query");
tracing::debug!(
    batch_size = rows.len(),
    block_range = ?(start_block, end_block),
    "processing batch"
);

// ❌ Bad — a lifecycle event and a real failure disappear when debug is filtered out
tracing::debug!(chain_id = %chain_id, "chain connected");
tracing::debug!(error = %err, error_source = logging::error_source(&err), "critical failure");
```

### 5. Trace Level

`tracing::trace!` is for extremely verbose debugging, disabled in production: function entry and exit where
`#[tracing::instrument]` is not used, per-iteration logging, low-level protocol and allocation detail.

```rust
// ✅ Good — per-row detail nobody runs in production
tracing::trace!(row_index = i, row_data = ?row, "processing individual row");
tracing::trace!(buffer_size = buffer.len(), capacity = buffer.capacity(), "buffer allocated");

// ❌ Bad — anything an operator needs is invisible at the level production never enables
tracing::trace!(block_height = %block_height, "range completed");
tracing::trace!(error = %err, error_source = logging::error_source(&err), "database error");
```

## Message Formatting

### 1. Descriptive Messages, Not snake_case

Messages are human-readable phrases. Data belongs in fields, never interpolated into the message.

```rust
// ✅ Good — a phrase a reader understands, with the data beside it
tracing::info!(chain_id = %chain_id, "chain connected");
tracing::info!(block_height = %block_height, table_name = %name, "range started for table");

// ❌ Bad — an identifier-shaped message reads as a code symbol, and interpolated data cannot be queried
tracing::info!(chain_id = %chain_id, "chain_connected");
tracing::info!("chain {} connected", chain_id);
```

### 2. Brief and Clear

Messages are concise. Avoid full sentences and narration.

```rust
// ✅ Good — says what happened in as few words as carry it
tracing::info!(block_height = %block_height, rows = count, "range completed");

// ❌ Bad — a sentence costs bytes on every event and says nothing the fields do not
tracing::info!(block_height = %block_height, "Range extraction has now completed");
```

### 3. Action-Oriented Past Tense

Use past-tense verbs describing what happened. No present progressive, no editorial.

```rust
// ✅ Good — the event already happened when the line is written
tracing::info!(chain_id = %chain_id, "chain connected");
tracing::info!(table_name = %name, "table registered");
tracing::warn!(retry_attempt = attempt, "connection retry scheduled");

// ❌ Bad — progressive tense claims work that may never finish, and editorial adds no signal
tracing::info!(chain_id = %chain_id, "connecting to chain");
tracing::info!(table_name = %name, "successfully registered table");
tracing::error!(error = %err, error_source = logging::error_source(&err), "oh no connection problem");
```

### 4. No Punctuation

Never end a message with a period, exclamation mark, or question mark.

```rust
// ✅ Good — no trailing punctuation
tracing::info!(chain_id = %chain_id, "chain connected");

// ❌ Bad — punctuation varies per author and breaks grouping on the message string
tracing::info!(chain_id = %chain_id, "chain connected.");
tracing::error!(error = %err, error_source = logging::error_source(&err), "connection failed!");
tracing::warn!(retry_attempt = 3, "retrying connection?");
```

## Checklist

Before committing code with logging, verify:

- [ ] All logging uses fully qualified `tracing::<macro>!()` form
- [ ] Instrument attribute uses fully qualified `#[tracing::instrument]` form
- [ ] No use of `println!`, `eprintln!`, or `log` crate
- [ ] All logs use structured field-based logging, with no string interpolation in messages
- [ ] Appropriate log level used (error/warn/info/debug/trace)
- [ ] Multiline format used for calls exceeding 100 characters or with 3+ fields
- [ ] Message string is the last parameter (after all fields)
- [ ] Display formatting (`%`) used for human-readable values
- [ ] Debug formatting (`?`) used for complex types and collections
- [ ] No prefix for primitive numeric types
- [ ] `logging::error_source()` returns `DebugValue<Vec<String>>`
- [ ] All field names use `snake_case`
- [ ] Consistent field names used (e.g., `block_height`, not `block` or `height`)
- [ ] Standard field names followed (see the taxonomy table)
- [ ] No abbreviated field names
- [ ] Messages are descriptive and human-readable (not snake_case)
- [ ] Data is in fields, not interpolated in messages
- [ ] Messages are brief and action-oriented, in past tense
- [ ] No punctuation, editorial comments, or vague descriptions in messages
- [ ] Relevant context included in all error logs
- [ ] `#[tracing::instrument]` used for important functions
- [ ] Redundant context avoided in nested spans
- [ ] Resource identifiers included where relevant

## References

- [logging-errors](logging-errors.md) - Related: Error-specific logging patterns
- [rust-errors-retry](rust-errors-retry.md) - Related: Owns retry logging — the level per attempt and what a
  retry line carries
