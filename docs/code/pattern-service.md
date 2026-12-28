---
name: "pattern-service"
description: "Two-phase handle+fut service pattern: init phase returns (handle, impl Future), separated init/runtime errors. Load when implementing service functions or working with impl Future service patterns"
type: "core"
scope: "global"
---

# Two-Phase Service Pattern (Handle + Future)

**MANDATORY for ALL Rust code in the workspace**

## Rule

Use the two-phase service pattern when a service needs both initialization and long-running execution. Phase 1 (initialization) sets up resources and returns metadata; Phase 2 (the future) runs the service loop. Give the phases distinct error types so callers can distinguish setup failures from runtime failures.

A service function that mixes initialization and runtime into a single `async fn` with one error type leaves callers unable to tell setup failures (configuration, binding) from runtime failures (connection drops, processing errors). Split it: a synchronous or async init that returns metadata plus an `impl Future`, with internal structs kept private.

## Examples

1. **Simple long-running service (sync init)**
When initialization is synchronous and produces no metadata, return `impl Future` directly.

```rust
// ❌ Bad — async fn conflates init and runtime, exposes internal struct
pub struct Extractor {
    node: NodeName,
    config: Arc<Config>,
}

impl Extractor {
    pub fn new(node: NodeName, config: Arc<Config>) -> Self {
        Self { node, config }
    }

    pub async fn run(self) -> Result<(), Error> {
        // Init and runtime errors share one type
        let db = connect(&self.config).await?;
        loop { /* service loop */ }
    }
}
```

```rust
// ✅ Good — private struct, two-phase with impl Future
pub fn new(
    node: NodeName,
    config: Arc<Config>,
    metastore: MetaStore,
    meter: Option<Meter>,
) -> impl Future<Output = Result<(), Error>> {
    // Phase 1: Synchronous initialization
    let startup = StartupInfo { /* ... */ };

    // Phase 2: Async service future
    async move {
        let mut extractor = Extractor::new(node, config, metastore, meter);
        // ... service loop
    }
}
```

2. **Async init with metadata return (server)**
When initialization is async and callers need metadata (e.g., bound addresses), return `Result<(Metadata, impl Future), InitError>`, with every dependency arriving as a parameter.

```rust
// ❌ Bad — single error type, no metadata returned, dependencies created internally
pub async fn start_server(config_path: &str, addr: SocketAddr) -> Result<(), Error> {
    let config = load_config(config_path)?; // Hidden dependency: callers cannot substitute it
    let service = IngestService::create(config).await?;
    let listener = TcpListener::bind(addr).await?;
    // Caller doesn't know the bound address
    tonic::transport::Server::builder()
        .add_service(service)
        .serve_with_incoming(listener)
        .await?;
    Ok(())
}
```

```rust
// ✅ Good — dependencies injected, separated init/runtime errors, metadata returned
pub async fn new(
    config: Arc<Config>,
    metastore: MetaStore,
    serve_at: impl Into<Option<SocketAddr>>,
    meter: Option<&Meter>,
) -> Result<(BoundAddrs, impl Future<Output = Result<(), BoxError>>), InitError> {
    // Phase 1: Async initialization
    let service = IngestService::create(config, metastore, meter).await?;
    let listener = TcpListener::bind(addr).await?;
    let bound_addr = listener.local_addr()?;

    // Phase 2: Service future
    let fut = async move {
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(listener)
            .await
            .map_err(Into::into)
    };

    Ok((BoundAddrs { /* ... */ }, fut))
}
```

## Why It Matters

Conflated initialization and runtime leave callers unable to react differently to a setup failure (retry with different config) and a runtime failure (restart the service). Exposing internal structs imposes a two-step `new()` then `run()` ceremony and couples callers to implementation details. The two-phase pattern returns an opaque future, keeping internals private and giving callers a clear contract: init succeeds or fails immediately, then the service runs independently.

## Pragmatism Caveat

Not every async function needs two phases. A service with no meaningful initialization — no resource allocation, no metadata to return, no distinction between init and runtime errors — is clearer as a simple `async fn`. Apply the two-phase pattern when there is genuine setup work that can fail independently from runtime, or when callers need metadata (bound addresses, handles) before the service starts running.

## Checklist

Before committing code, verify:

- [ ] Service entry point is `pub fn new()` or `pub async fn new()` — not a struct method
- [ ] Internal `Extractor`/`Service` structs are private (not exported)
- [ ] All dependencies are injected as function parameters (not created internally)
- [ ] Returns `impl Future`, not an `async fn` return type; where clippy objects, suppress with
      `#[expect(clippy::manual_async_fn, reason = "...")]` ([rust-attrs-lints](rust-attrs-lints.md))
- [ ] Init errors and runtime errors use separate error types when the service has meaningful init
- [ ] Metadata (bound addresses, handles) is returned from Phase 1, not extracted from the future

## References

- [principle-inversion-of-control](principle-inversion-of-control.md) - Foundation: All dependencies injected, not created internally
- [rust-attrs-lints](rust-attrs-lints.md) - Related: Suppressing the `manual_async_fn` lint this pattern
  triggers
