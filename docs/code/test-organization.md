---
name: "test-organization"
description: "Unit, integration and e2e tiers with the it_* convention and nextest profiles. Load when deciding test type or placement"
type: "core"
scope: "global"
---

# Test Organization

**MANDATORY for choosing the tier and variant of any new test**

## Three Tiers

| Tier | Dependencies | Speed | Purpose | Nextest Profile |
|------|-------------|-------|---------|-----------------|
| **Unit** | None | Milliseconds | Pure business logic | `unit` |
| **Integration** | External (DB, Network) | Seconds | Components with real dependencies | `integration` |
| **E2E** | External (DB, Network) | Seconds | Cross-crate end-to-end workflows | `e2e` |

Each tier has a role the others cannot fill: unit tests cannot verify database behavior, integration tests cannot verify cross-crate workflows, and e2e tests are too slow and broad for isolated logic. Start with unit tests for pure logic, use integration tests for components with external dependencies, and use e2e tests for cross-crate end-to-end workflows.

For how to **run** tests (justfile tasks, nextest profiles, per-crate commands), see the `/code-test` skill.

Four kinds of check have rules of their own, each of which names its tier: [model tests](test-model.md), [model checks](test-verification.md), [simulations](test-simulation.md) and [Quint trace replays](quint-replay.md).

## In-tree vs Public API Variants

The unit and integration tiers each split into two variants based on **where** the test lives and **what** it can access:

| Variant | Location | API Access | Distinguishing Convention |
|---------|----------|------------|--------------------------|
| **In-tree** | `src/` (`#[cfg(test)]` modules) | Internal + public APIs | Unit: `tests::` (no `it_*`), Integration: `tests::it_*` |
| **Public API** | `<crate>/tests/` directory | Public API only | Unit: no `it_*` prefix, Integration: `it_*` prefix |

The `it_*` prefix is the **sole mechanism** that distinguishes integration tests from unit tests in both locations. Tests without `it_*` are unit tests; tests with `it_*` are integration tests. This lets the `unit` profile exclude `test(/::it_/)` and the `integration` profile include it.

In-tree tests reach internal APIs, which is what makes it possible to test non-public query functions, internal helpers, and error paths in internal components. Public API tests verify the external contract: that the exported interface is ergonomic and correct, that advertised workflows work, and that errors propagate through it. Location determines API access; the `it_*` prefix determines whether external dependencies are involved.

## Unit Tests

Unit tests must have **no external dependencies** and execute in **milliseconds**. They validate pure business logic, data transformations, and error handling without database connections or external services.

- **No external dependencies**: no PostgreSQL instance, no network calls, no filesystem operations (except temp dirs)
- **Performance**: must complete in milliseconds
- **Reliability**: 100% deterministic, no flakiness
- **No `it_*` prefix**: test functions and modules must NOT use the `it_*` naming convention

Variants:

- **In-tree**: `src/` files inside `#[cfg(test)] mod tests { ... }`; internal and public APIs; nextest filter `kind(lib)` excluding `test(/::it_/)`
- **Public API**: `<crate>/tests/` files without an `it_*` prefix; public API only (separate crate); nextest filter `kind(test)` excluding `test(/::it_/)`

What to cover: data validation logic (ID validation, input sanitization, format checking), business rule enforcement (status transitions, constraint checking, invariant validation), data transformation (parsing, formatting, type conversion), error condition handling (boundary cases, invalid inputs, edge conditions), and pure computational functions (calculations, algorithms, data structure operations).

```rust
// ✅ Good — in-tree unit test: pure logic, no it_ prefix, so the unit profile runs it
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_table_name_with_valid_input_succeeds() {
        //* Given
        let valid_name = "evm_blocks";

        //* When
        let result = validate_table_name(valid_name);

        //* Then
        assert!(result.is_ok(), "validation should succeed with valid input");
        assert_eq!(result.expect("should return valid value"), valid_name);
    }
}

// ✅ Good — public API unit test in tests/api_validation.rs: no it_ prefix, exported items only
use zoubun_source_evm_rpc::TableKind;

#[test]
fn parse_table_kind_from_string_succeeds() {
    //* Given
    let input = "blocks";

    //* When
    let result = input.parse::<TableKind>();

    //* Then
    let kind = result.expect("should parse valid table kind");
    assert_eq!(kind, TableKind::Blocks);
}
```

## Integration Tests

Integration tests verify that components work correctly with **external dependencies** such as a live RPC endpoint, network services, or the filesystem.

- **External dependencies**: a real RPC endpoint or an external process (for example an Anvil node for EVM RPC)
- **Mandatory `it_*` prefix on the parent module**: integration tests must live inside an `it_*`-prefixed module or file for filtering
- **Flakiness risk**: may fail due to external dependency issues (network, node availability)
- **Performance**: seconds, not milliseconds

Variants:

- **In-tree**: `src/` files inside `tests::it_*` submodules, either as separate files `src/<module>/tests/it_*.rs` or inline `mod it_*` submodules; internal and public APIs; nextest filter `kind(lib)` with `test(/::it_/)`
- **Public API**: `<crate>/tests/` files with an `it_*` prefix; public API only (separate crate); nextest filter `kind(test)` with `test(/::it_/)`

What to cover: database operations (CRUD, complex queries, transaction behavior), transaction behavior (rollback on failure, atomicity, isolation), error handling with external systems (network failures, database constraints, timeouts), resource management (connection pooling, cleanup, lifecycle), and migration and schema changes (forward and backward compatibility).

```rust
// ✅ Good — in-tree integration test: cache-backed work sits under an it_ module
#[cfg(test)]
mod tests {
    use super::*;

    mod it_cache {
        use super::*;
        use crate::temp::temp_cache;

        #[tokio::test]
        async fn append_block_with_contiguous_height_succeeds() {
            //* Given
            let cache = temp_cache().await;
            let height = 17_000_000;
            let rows = block_rows(height);

            //* When
            let result = append_block(&cache, height, rows).await;

            //* Then
            assert!(result.is_ok(), "append should succeed");
            let tip = cache.tip().await
                .expect("should read the cached tip")
                .expect("tip should exist");
            assert_eq!(tip.height, height, "tip should advance to the appended height");
        }
    }
}

// ✅ Good — public API integration test: it_ prefix and bounded read through the exported contract

#[tokio::test]
async fn backfill_with_a_block_range_yields_the_table_schema() {
    //* Given
    let table = table_for_test_endpoint();
    let range = 17_000_000..17_000_010;

    //* When
    let batches = collect(table.backfill(range)).await;

    //* Then
    assert_eq!(batches[0].schema(), table.schema());
}
```

An EVM integration test makes its chain table queryable by wrapping it in the source seam and weighted provider, then registering it with a session. The illustrative example keeps this rule independent of that source API.

## E2E Tests

E2E tests live in the top-level `tests/` **workspace package**, not in individual crate `tests/` directories. They test cross-crate, end-to-end workflows spanning multiple components, require a full environment (a running chain node), and are selected by the nextest filter `package(tests)`.

What to cover: cross-crate workflows (blocks flowing from an EVM source table through the plan to a delta stream), reorg handling across a rollback and re-extraction, and complete query scenarios (a SQL aggregation observed from first batch to converged result).

## The Anvil-Backed E2E Tier

The e2e tier spawns a local Anvil node per test to mine blocks and trigger reorgs against a real EVM RPC surface. Anvil ships with Foundry, and the tier cannot run on a machine that does not have `anvil` on `PATH`.

Apart from its simulations, this makes the e2e tier the one suite that is not self-contained: a clean `just test-unit` or `just test-it` proves nothing about it. When Anvil is unavailable, defer the tier to CI and say so — never report it as passing.

A test that drives Anvil belongs in the top-level `tests/` package, never in a crate's own `tests/` directory. Reaching for the fixture from an integration-tier test puts a node spawn inside a suite whose contract is that it needs no chain.

## Checklist

When deciding which test tier and variant to use:

- [ ] Does the function have zero external dependencies? → **Unit test**
- [ ] Does the function need an RPC endpoint, the network, or the filesystem? → **Integration test** (use `it_*` prefix)
- [ ] Does the test span multiple crates end-to-end? → **E2E test** (top-level `tests/` package)
- [ ] Does the test need access to internal APIs? → **In-tree** variant (in `src/`)
- [ ] Should the test only use the public API? → **Public API** variant (in `<crate>/tests/`)
- [ ] Is the test fast (milliseconds)? → Unit test
- [ ] Is the test slow (seconds) due to external dependencies? → Integration test with `it_*` prefix
- [ ] Does the test drive an Anvil node? → It belongs in the top-level `tests/` package, not a crate's `tests/`

## References

- [test-files](test-files.md) - Related: Where test modules and files live in the directory structure
- [test-functions](test-functions.md) - Related: Naming, Given-When-Then structure, and assertions inside a test function
- [test-running](test-running.md) - Related: Commands for model tests, model checks, simulations, Quint and benchmarks
