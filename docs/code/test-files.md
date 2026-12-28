---
name: "test-files"
description: "Test file placement, cfg(test) modules, it_* naming, in-tree vs tests/ directory. Load when creating test files or organizing test modules"
type: "core"
scope: "global"
---

# Test Files

**MANDATORY for placing test modules and test files in any crate**

## Canonical Layout

```
<crate-root>/
  src/
    module.rs              # Source + #[cfg(test)] mod tests { ... }
    module/
      tests/
        validation.rs      # Unit tests (NO it_ prefix)
        it_cache.rs        # In-tree integration tests (it_ prefix)
  tests/
    it_api_tables.rs       # Public API integration tests (it_ prefix)
```

The `it_` prefix is the **sole mechanism** that distinguishes integration tests (external dependencies: a live RPC endpoint, the filesystem) from unit tests (no external dependencies, milliseconds).

## Unit Test Placement

Unit tests have **no external dependencies** and execute in **milliseconds**. They validate pure business logic, data transformations, and error handling.

### Co-located Tests

Tests live in the same file as the code, inside a `#[cfg(test)]` module. Use this when the module has few tests (under ~50 lines), the tests are simple, and no complex fixtures are needed.

```rust
// ✅ Good — tests sit next to the code they cover, so they get updated when it changes
fn validate_table_name(name: &str) -> Result<String, ValidationError> {
    if name.is_empty() {
        return Err(ValidationError::EmptyName);
    }
    if name.len() > 64 {
        return Err(ValidationError::TooLong);
    }
    Ok(name.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    mod validation {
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
}
```

`#[cfg(test)]` keeps test code out of production binaries, so co-location costs nothing at runtime.

### In-tree `tests/` Directory

Extract tests to `src/<module>/tests/` when the suite grows past ~50 lines, needs complex fixtures or setup, or spans several files for one module.

Unit test files and modules there **MUST NOT** start with `it_`.

```rust
// ✅ Good — src/tables/tests/validation.rs carries no it_ prefix, so it stays in the unit profile
use crate::tables::*;

mod unit_validation {
    use super::*;

    #[test]
    fn validate_table_name_with_empty_input_fails() {
        //* Given
        let empty_name = "";

        //* When
        let result = validate_table_name(empty_name);

        //* Then
        assert!(result.is_err(), "validation should fail with empty input");
        let error = result.expect_err("should return validation error");
        assert!(matches!(error, ValidationError::EmptyName),
            "Expected EmptyName error, got {:?}", error);
    }
}

mod parsing_functions {
    use super::*;

    #[test]
    fn parse_extractor_config_with_valid_toml_succeeds() { /* ... */ }
}
```

## In-tree Integration Test Placement

In-tree integration tests cover **internal functionality** not exposed through the crate's public API, and they have **external dependencies** (a live RPC endpoint, the network, the filesystem).

Their module or file name **MUST** start with `it_`.

### Inline Integration Submodule

Use when the tests are closely tied to the implementation and few in number.

```rust
// ✅ Good — integration tests sit beside the code they cover, isolated in an it_ submodule
pub async fn append_block(
    cache: &TableCache,
    height: u64,
    rows: RecordBatch,
) -> Result<(), CacheError> {
    /* ... */
}

#[cfg(test)]
mod tests {
    use super::*;

    // Unit tests for pure functions here...

    mod it_cache {  // ✅ Good — the it_ prefix keeps cache-backed tests out of the unit profile
        use super::*;
        use crate::temp::temp_cache;

        #[tokio::test]
        async fn append_block_with_contiguous_height_succeeds() {
            //* Given
            let cache = temp_cache().await;
            let height = 17_000_000;
            let rows = block_rows(height);
            let seed_result = append_block(&cache, height - 1, block_rows(height - 1)).await;
            assert!(seed_result.is_ok(), "seeding the parent block should succeed");

            //* When
            let result = append_block(&cache, height, rows).await;

            //* Then
            assert!(result.is_ok(), "append should succeed");
            let tip = cache.tip().await
                .expect("should read the cached tip")
                .expect("tip should exist");
            assert_eq!(
                tip.height, height,
                "tip should advance to the appended height"
            );
        }
    }
}
```

### External Integration Test File

Use for large integration suites, complex setup that warrants a dedicated file, or several integration files for one module.

```rust
// ✅ Good — src/tables/tests/it_cache.rs uses the it_ prefix required for filtering
use crate::tables::*;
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
}
```

## Public API Integration Test Placement

Public API integration tests verify **end-to-end functionality** through the **crate's public API only**, using Rust's standard `<crate-root>/tests/` directory (outside `src/`). Each file compiles as a separate crate, so no internal API is reachable. These tests may use external dependencies.

Files there **MUST** be named `it_*`.

```rust
// ✅ Good — public integration test exercises a bounded table read through its exported contract

#[tokio::test]
async fn backfill_with_a_block_range_yields_the_table_schema() {
    //* Given
    let table = table_for_test_endpoint();
    let range = 17_000_000..17_000_010;

    //* When
    let batches = collect(table.backfill(range)).await;

    //* Then
    let schema = table.schema();
    assert_eq!(batches[0].schema(), schema);
}
```

An EVM integration test makes its chain table queryable by wrapping it in the source seam and weighted provider, then registering it with a session. The illustrative example keeps this rule independent of that source API.

## The it_ Naming Convention

| Test Type | Location | Naming Rule | Example |
|-----------|----------|-------------|---------|
| **Unit** (no external deps) | `#[cfg(test)] mod tests` | **NO** `it_` prefix | `mod validation` |
| **Unit** (no external deps) | `src/*/tests/*.rs` | **NO** `it_` prefix | `tests/validation.rs` |
| **In-tree Integration** | `#[cfg(test)] mod tests` | **YES** `it_` prefix | `mod it_cache` |
| **In-tree Integration** | `src/*/tests/*.rs` | **YES** `it_` prefix | `tests/it_cache.rs` |
| **Public API Integration** | `tests/*.rs` | **YES** `it_` prefix | `tests/it_api_tables.rs` |

The prefix is what makes test selection possible:

- Nextest profile filtering: `unit` excludes `test(/::it_/)`, `integration` includes it; `cargo nextest run --profile local` excludes external-dependency tests
- Targeted execution: `cargo test tests::it_` runs the integration tests, and `-- --skip 'tests::it_'` runs
  everything else. Cargo's filter is a substring match on the full test path, so `cargo test tests::` selects
  the `it_` tests too — use the skip form to exclude them
- Test output carries the module path, so failures name the tier

**Violating this convention breaks test filtering**, which shows up as slow local runs, CI failures from missing credentials, and unexplained local test failures.

## Module Structure Within cfg(test)

For fewer than ~10 tests, a flat list of test functions inside `#[cfg(test)] mod tests` is sufficient. Once a module reaches 10+ tests, group them into nested `mod` blocks by concern so failure paths such as `tests::validation::validate_input_with_empty_string_fails` name the broken area, and so each concern can hold its own test utilities.

```rust
// ✅ Good — concerns are grouped, so a failing path names the area that broke
#[cfg(test)]
mod tests {
    use super::*;

    mod constructors {
        use super::*;

        #[test]
        fn new_with_valid_config_succeeds() { /* ... */ }

        #[test]
        fn new_with_invalid_config_fails() { /* ... */ }
    }

    mod validation {
        use super::*;

        #[test]
        fn validate_input_with_valid_data_succeeds() { /* ... */ }

        #[test]
        fn validate_input_with_invalid_data_fails() { /* ... */ }
    }

    mod it_cache_operations {  // ✅ Good — external-dependency group carries the it_ prefix
        use super::*;
        use crate::temp::temp_cache;

        #[tokio::test]
        async fn cache_operations_work_end_to_end() { /* ... */ }
    }
}
```

## Progressive Test Complexity

Order tests within a module from simple to complex, so the right test is easy to find when debugging:

1. **Basic functionality** — happy path with minimal setup
2. **With configuration** — custom options and parameters
3. **Error scenarios** — invalid inputs, boundary cases
4. **External dependencies** — RPC endpoint, network, filesystem
5. **Full integration** — complete workflows, multiple resources

```rust
// ✅ Good — simple cases come first, so the first failure is the cheapest one to debug
#[cfg(test)]
mod tests {
    use super::*;

    mod feature_progression {
        use super::*;

        // 1. Basic functionality
        #[test]
        fn validate_input_with_defaults_succeeds() { /* ... */ }

        // 2. With configuration
        #[test]
        fn validate_input_with_custom_config_succeeds() { /* ... */ }

        // 3. Error scenarios
        #[test]
        fn validate_input_with_empty_string_fails() { /* ... */ }
    }

    mod it_feature_progression {
        use super::*;
        use crate::temp::temp_cache;

        // 4. External dependencies
        #[tokio::test]
        async fn append_block_with_valid_rows_succeeds() { /* ... */ }

        // 5. Full integration
        #[tokio::test]
        async fn ingest_and_rollback_workflow_succeeds() { /* ... */ }
    }
}
```

## File Naming Rules

| Test Type | File Location | Filename Pattern | Example |
|-----------|---------------|------------------|---------|
| **Co-located unit** | Same as source | `*.rs` with `#[cfg(test)]` | `src/tables.rs` |
| **In-tree unit** | `src/*/tests/` | No `it_` prefix | `src/tables/tests/validation.rs` |
| **In-tree integration** | `src/*/tests/` | `it_*.rs` prefix | `src/tables/tests/it_cache.rs` |
| **Public API integration** | `tests/` (crate root) | `it_*.rs` prefix | `tests/it_api_tables.rs` |
| **Quint trace replay** | `tests/` (crate root) | `quint-*.rs` prefix | `tests/quint-lease.rs` |

The `it_` prefix on filenames in `src/*/tests/` and `tests/` is **MANDATORY** for integration tests.

## Checklist

Before creating or moving test files, verify:

- [ ] Unit tests (no external deps) are co-located or in `src/*/tests/` without `it_` prefix
- [ ] In-tree integration tests (with external deps) use `it_` prefix in module or filename
- [ ] Public API integration tests are in `tests/` directory with `it_*.rs` naming
- [ ] All tests use `#[cfg(test)]` module structure when co-located
- [ ] Module names accurately reflect whether tests have external dependencies
- [ ] Test file location matches test type (unit vs integration)

## References

- [test-functions](test-functions.md) - Related: Naming, Given-When-Then structure, and assertions inside a test function
- [test-organization](test-organization.md) - Related: Test tier selection (unit, integration, e2e) and nextest profiles
