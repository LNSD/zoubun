---
name: "test-e2e-framework"
description: "E2E test framework: TestCtxBuilder, TestCtx, TestEnvDir for per-test temp directory isolation, and helpers::git for Git CLI operations. Load when writing E2E tests, asking about test fixtures, TestCtx, or test isolation"
type: "core"
scope: "global"
---

# E2E Test Framework

**MANDATORY for all E2E tests in `tests/tests/`**

## Table of Contents

1. [Architecture](#architecture)
2. [Core Types](#core-types)
3. [Git Helpers](#git-helpers)
4. [Writing Tests](#writing-tests)
5. [Isolation Contract](#isolation-contract)
6. [References](#references)
7. [Checklist](#checklist)

## Architecture

Each E2E test creates a fully isolated temporary directory via `TestCtxBuilder`. Tests are parallelizable because all state lives inside a unique temp directory scoped to the test invocation.

### Directory Layout per Test

```
<tmpdir>/
└── tests__<test_name>__XXXXXX/   ← unique temp dir per test
    └── (test-specific files)
```

## Core Types

### `TestCtxBuilder`

Builder that creates a named temporary directory and assembles a `TestCtx`.

**Source**: [`tests/src/ctx.rs`](../../tests/src/ctx.rs)

```rust
let ctx = TestCtxBuilder::new("my_test")
    .build()
    .expect("failed to build test ctx");
```

#### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `new` | `fn new(test_name: impl Into<String>) -> Self` | Create a builder with the given test name. Base directory is handled internally via `env!("CARGO_TARGET_TMPDIR")`. |
| `build` | `fn build(self) -> anyhow::Result<TestCtx>` | Build the isolated test environment |

### `TestCtx`

Handle to the active test environment. Obtain via `TestCtxBuilder::build()`.

**Source**: [`tests/src/ctx.rs`](../../tests/src/ctx.rs)

#### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `test_name` | `fn test_name(&self) -> &str` | The test name passed to the builder |
| `path` | `fn path(&self) -> &Path` | Root path of the temp directory |
| `test_dir` | `fn test_dir(&self) -> &TestEnvDir` | Reference to the underlying directory wrapper |

### `TestEnvDir`

Low-level temporary directory wrapper with test-specific naming and optional cleanup retention.

**Source**: [`tests/src/env_dir.rs`](../../tests/src/env_dir.rs)

- Implements `Deref<Target = TempDir>` for transparent access to `tempfile::TempDir`.
- Directory prefix format: `tests__<test_name>__`.
- Respects `TESTS_KEEP_TEMP_DIRS=1` to disable automatic cleanup (useful for debugging).

#### Methods

| Method | Signature | Description |
|--------|-----------|-------------|
| `new` | `fn new(test_name: &str) -> anyhow::Result<Self>` | Create a new temp directory with test-specific prefix |
| `file_path` | `fn file_path(&self, filename: &str) -> PathBuf` | Get the full path to a file inside the temp directory |

## Git Helpers

Standalone functions for Git CLI operations in test environments.

**Source**: [`tests/src/helpers/git.rs`](../../tests/src/helpers/git.rs)

| Function | Signature | Description |
|----------|-----------|-------------|
| `init` | `fn init(path: &Path) -> anyhow::Result<()>` | Initialize a non-bare Git repository |
| `init_bare` | `fn init_bare(path: &Path) -> anyhow::Result<()>` | Initialize a bare Git repository |
| `config` | `fn config(dir: &Path, key: &str, value: &str) -> anyhow::Result<()>` | Set a Git config value |
| `add_all` | `fn add_all(dir: &Path) -> anyhow::Result<()>` | Stage all files |
| `commit` | `fn commit(dir: &Path, msg: &str) -> anyhow::Result<String>` | Create a commit, returns stdout |
| `head_sha` | `fn head_sha(dir: &Path) -> anyhow::Result<String>` | Get the HEAD commit SHA |
| `clone_bare` | `fn clone_bare(src: &Path, dst: &Path) -> anyhow::Result<()>` | Clone a repository as bare |

```rust
use testlib::helpers::git;

let root = ctx.path();
git::init(root)?;
git::config(root, "user.name", "Test")?;
git::config(root, "user.email", "test@example.com")?;
std::fs::write(root.join("file.txt"), "hello")?;
git::add_all(root)?;
git::commit(root, "initial commit")?;
```

## Writing Tests

### Minimal test

```rust
#[test]
fn my_feature_given_input_returns_expected() {
    //* Given an isolated test environment
    let ctx = TestCtxBuilder::new("my_feature_given_input_returns_expected")
        .build()
        .expect("failed to build test ctx");

    //* When the test writes files to the environment
    let root = ctx.path();
    std::fs::write(root.join("data.txt"), "test data").unwrap();

    //* Then the file exists at the expected path
    assert!(root.join("data.txt").exists());
}
```

### Test with Git repository

```rust
#[test]
fn sync_with_git_repo_succeeds() {
    //* Given an isolated environment with a Git repository
    let ctx = TestCtxBuilder::new("sync_with_git_repo_succeeds")
        .build()
        .expect("failed to build test ctx");
    let root = ctx.path();
    testlib::helpers::git::init(root).unwrap();
    testlib::helpers::git::config(root, "user.name", "Test").unwrap();
    testlib::helpers::git::config(root, "user.email", "test@test.com").unwrap();

    //* When a file is committed
    std::fs::write(root.join("README.md"), "# Test").unwrap();
    testlib::helpers::git::add_all(root).unwrap();
    testlib::helpers::git::commit(root, "initial").unwrap();

    //* Then head SHA is available
    let sha = testlib::helpers::git::head_sha(root).unwrap();
    assert!(!sha.is_empty());
}
```

## Isolation Contract

- Each test gets its own unique temporary directory via `TestCtxBuilder`.
- No test reads from or writes to any shared location.
- Temp dirs are deleted after the test unless `TESTS_KEEP_TEMP_DIRS=1` is set.

## Checklist

Before committing E2E tests:

- [ ] Test function name follows `<function>_<scenario>_<expected>()` convention
- [ ] Test body has `//* Given`, `//* When`, `//* Then` comment sections
- [ ] Test uses `TestCtxBuilder::new("<test_fn_name>")` for isolation
- [ ] No global state or shared temp directories between tests
- [ ] Test does not rely on host git config (set identity via `helpers::git::config`)
- [ ] Fixture data lives in `tests/tests/data/` when reused across tests

## References

- [test-functions](test-functions.md) - Related: test naming and structure conventions
- [test-organization](test-organization.md) - Related: test type selection and placement
