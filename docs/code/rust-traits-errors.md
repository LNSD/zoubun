---
name: "rust-traits-errors"
description: "Opaque per-trait error types at a trait seam: no associated Error type, a boxed RetryableError wrapper, forwarded message, source chain and classification. Load when declaring a trait held as Arc<dyn Trait> or implemented across crates, or choosing its error type"
type: "core"
scope: "global"
---

# Opaque Errors at a Trait Seam

**MANDATORY for ALL fallible traits in the workspace that are held as `Arc<dyn Trait>` or implemented outside the crate declaring them, when no caller matches on the failure**

Error declaration in general is owned by [rust-errors-reporting](rust-errors-reporting.md). This document governs the one case where that document's concrete-type rule gives way: a trait whose implementors fail in ways nothing above the trait distinguishes.

## 1. The Trait Names No Error Type Parameter

A seam trait returns a concrete error type it declares itself. It has no associated `Error` type and no error generic. An associated error is part of the object type, so `dyn` must fix it, and two implementors with different errors can no longer share a collection. Used generically instead, it adds a type parameter to every error that wraps it.

```rust
// ❌ Bad — `Arc<dyn BlockReader>` does not compile, and pinning the error excludes every other medium
pub trait BlockReader: Send + Sync {
    type Error: RetryableError;

    async fn read(&self, range: BlockRange) -> Result<Vec<Block>, Self::Error>;
}

pub struct Backfill {
    reader: Arc<dyn BlockReader<Error = RpcError>>,
}
```

```rust
// ✅ Good — an RPC reader and an archive reader sit behind one object type, and errors above stay plain
#[async_trait::async_trait]
pub trait BlockReader: Send + Sync {
    async fn read(&self, range: BlockRange) -> Result<Vec<Block>, ReadBlocksError>;
}

pub struct Backfill {
    reader: Arc<dyn BlockReader>,
}
```

## 2. One Wrapper Per Trait, Boxing `RetryableError`

The error is a struct with a private field holding `Box<dyn RetryableError + Send + Sync + 'static>`, constructed through `new`, and declared after the trait it serves. Each trait gets its own wrapper, so a signature still says which seam failed. A `//` comment on the struct records the exception to the [no-`Box<dyn Error>` rule](rust-errors-reporting.md#14-no-boxerror-or-boxdyn-error) and why it holds.

```rust
/// Why a [`BlockReader`] read failed.
///
/// Opaque on purpose: the traits above this seam read only the classification and the message chain.
// A deliberate exception to the no-`Box<dyn Error>` rule: no caller above the seam matches on read
// failures, and naming the concrete type would put a type parameter on every error above it.
pub struct ReadBlocksError(Box<dyn RetryableError + Send + Sync + 'static>);

impl ReadBlocksError {
    /// Wraps the implementor's error.
    pub fn new(err: impl RetryableError + Send + Sync + 'static) -> Self {
        Self(Box::new(err))
    }
}
```

## 3. The Wrapper Forwards Everything and Adds Nothing

`Debug`, `Display`, `source()` and `is_retryable()` all delegate to the boxed error, so the wrapper adds no link to the cause chain and the retry loop reads the implementor's classification unchanged. Do not derive `thiserror::Error` with a message of its own, and do not mark the box as `#[source]`: either one prints a sentence that says nothing about the failure.

```rust
// ❌ Bad — every log line gains "Failed to read blocks" and retry logic can no longer see the classification
#[derive(Debug, thiserror::Error)]
#[error("Failed to read blocks")]
pub struct ReadBlocksError(#[source] Box<dyn std::error::Error + Send + Sync + 'static>);
```

```rust
// ✅ Good — the message, the chain and the classification are the implementor's own
impl std::fmt::Debug for ReadBlocksError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, f)
    }
}

impl std::fmt::Display for ReadBlocksError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for ReadBlocksError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.0.source()
    }
}

impl RetryableError for ReadBlocksError {
    fn is_retryable(&self) -> bool {
        self.0.is_retryable()
    }
}
```

## 4. Implementors Keep Their Typed Errors

An implementor declares its concrete errors as usual and erases them only at the trait method, so everything below the seam can still match on them.

```rust
// ✅ Good — the RPC reader's own code stays typed, and the box appears at the one crossing point
#[async_trait::async_trait]
impl BlockReader for RpcBlockReader {
    async fn read(&self, range: BlockRange) -> Result<Vec<Block>, ReadBlocksError> {
        self.fetch_range(range).await.map_err(ReadBlocksError::new)
    }
}
```

## 5. A Caller That Matches Keeps the Concrete Type

Erasure holds only while callers above the seam just retry and log. When one must act differently on a particular failure, this document does not apply: declare the failure as a variant the trait's error exposes, as [rust-errors-reporting](rust-errors-reporting.md) requires, rather than downcasting the box.

```rust
// ❌ Bad — the downcast couples the caller to one implementor and silently misses all the others
if err.downcast_ref::<RpcError>().is_some() { /* ... */ }
```

## Checklist

Before committing a fallible seam trait, verify:

- [ ] The trait has no associated `Error` type and no error generic
- [ ] Each trait has its own wrapper struct, with a private boxed field and a `new` taking `impl RetryableError`
- [ ] A `//` comment on the wrapper states why the `Box<dyn>` exception holds
- [ ] `Debug`, `Display`, `source()` and `is_retryable()` delegate to the box, with no message of the wrapper's own
- [ ] Implementors keep concrete error types and erase only at the trait method
- [ ] No caller downcasts the box; a failure a caller must distinguish is a declared variant

## References

- [rust-errors-reporting](rust-errors-reporting.md) - Extends: The concrete-type rule this document makes one exception to
- [rust-errors-retry](rust-errors-retry.md) - Related: The retry loop that reads the forwarded classification
- [principle-inversion-of-control](principle-inversion-of-control.md) - Foundation: When a collaborator is a trait object rather than a generic
