# Display available commands and their descriptions (default target)
default:
    @just --list


## Workspace management

alias clean := cargo-clean

# Clean cargo workspace (cargo clean)
[group: 'workspace']
cargo-clean:
    cargo clean


## Code formatting and linting

# Fail unless RUSTFMT names a nightly rustfmt: a stable one only warns about the unstable options in
# `rustfmt.toml`, formats without them and exits 0
_require-nightly-rustfmt:
    #!/usr/bin/env bash
    if ! "${RUSTFMT:-false}" --version 2> /dev/null | grep -q nightly; then
        >&2 echo "ERROR: formatting needs the nightly rustfmt of the Nix shell ❌"
        >&2 echo "Run the recipe in the shell: nix develop -c just <recipe>"
        exit 1
    fi

alias format := fmt

# Format Rust code (cargo fmt --all)
[group: 'format']
fmt: _require-nightly-rustfmt
    cargo fmt --all

alias format-check := fmt-check

# Check Rust code format (cargo fmt --check)
[group: 'format']
fmt-check: _require-nightly-rustfmt
    cargo fmt --all -- --check

# Format specific Rust file (cargo fmt <file>)
[group: 'format']
fmt-file FILE: _require-nightly-rustfmt
    cargo fmt -- {{FILE}}


## Check

# Check Rust code (cargo check --all-targets)
[group: 'check']
check *EXTRA_FLAGS:
    cargo check --all-targets {{EXTRA_FLAGS}}

# Check specific crate with tests (cargo check -p <crate> --all-targets)
[group: 'check']
check-crate CRATE *EXTRA_FLAGS:
    cargo check --package {{CRATE}} --all-targets {{EXTRA_FLAGS}}

alias lint := clippy

# Lint Rust code (cargo clippy --all-targets)
[group: 'check']
clippy *EXTRA_FLAGS:
    cargo clippy --all-targets {{EXTRA_FLAGS}}

# Lint specific crate (cargo clippy -p <crate> --all-targets --no-deps)
[group: 'check']
clippy-crate CRATE *EXTRA_FLAGS:
    cargo clippy --package {{CRATE}} --all-targets --no-deps {{EXTRA_FLAGS}}

alias check-deps := check-unused-deps

# Check for unused Rust dependencies (cargo machete)
[group: 'check']
check-unused-deps:
    cargo machete


## Docs

LORECRAFT_VERSION := "0.4.0"

# Check the documents and skills against their specs (lorecraft check)
[group: 'docs']
check-docs *EXTRA_FLAGS:
    @echo "📚 Checking documents and skills..."
    uvx lorecraft@{{LORECRAFT_VERSION}} check {{EXTRA_FLAGS}}


## Test

alias test-all := test

# Run all tests (profile: default)
[group: 'test']
test *EXTRA_FLAGS:
    cargo nextest run {{EXTRA_FLAGS}} --workspace --all-features

# Run unit tests (profile: unit)
[group: 'test']
test-unit *EXTRA_FLAGS:
    cargo nextest run --profile unit {{EXTRA_FLAGS}} --workspace --all-features

# Run integration tests (profile: integration)
[group: 'test']
test-it *EXTRA_FLAGS:
    cargo nextest run --profile integration {{EXTRA_FLAGS}} --workspace --all-features

# Run e2e tests (profile: e2e)
[group: 'test']
test-e2e *EXTRA_FLAGS:
    cargo nextest run --profile e2e {{EXTRA_FLAGS}} --workspace --all-features

# Run doctests, which nextest does not run (cargo test --doc)
# RUSTC_BOOTSTRAP: a stable rustdoc ignores the error code of a `compile_fail` block, so a block
# that fails for the wrong reason would pass
# --target-dir: build scripts watch that variable, so in the shared directory each switch between
# this recipe and any other would rebuild most dependencies
[group: 'test']
test-doc *EXTRA_FLAGS:
    RUSTC_BOOTSTRAP=1 cargo test --doc --target-dir target/doctest {{EXTRA_FLAGS}} --workspace --all-features

DIFF_SPECS := "crates/zoubun-diff/specs"
FILE_STORE_SPECS := "crates/zoubun-file-store/specs"
TABLE_MANAGER_SPECS := "crates/zoubun-table-manager/specs"
ZAIL_SPECS := "crates/zoubun-table-zail/specs"

# Check the Quint specifications and replay their traces (needs `nix develop .#quint`)
[group: 'test']
test-spec: check-spec replay-spec

# Type-check the specifications, run their fixed scenarios and sample traces (quint)
[group: 'test']
check-spec:
    quint typecheck {{DIFF_SPECS}}/ring_test.qnt
    quint test {{DIFF_SPECS}}/ring_test.qnt --main ring_test
    quint test {{DIFF_SPECS}}/ring_test.qnt --main without_kept_orphans
    quint run {{DIFF_SPECS}}/ring_test.qnt --main ring_test --step weightedStep --invariant holds --seed 23 --max-samples 200 --max-steps 40
    quint typecheck {{FILE_STORE_SPECS}}/file_store_test.qnt
    quint test {{FILE_STORE_SPECS}}/file_store_test.qnt --main file_store_test
    quint test {{FILE_STORE_SPECS}}/file_store_test.qnt --main without_atomic_create
    quint test {{FILE_STORE_SPECS}}/file_store_test.qnt --main without_consistent_read
    quint test {{FILE_STORE_SPECS}}/file_store_test.qnt --main without_consistent_list
    quint test {{FILE_STORE_SPECS}}/file_store_test.qnt --main without_distinct_versions
    quint run {{FILE_STORE_SPECS}}/file_store_test.qnt --main file_store_test --step weightedStep --seed 28 --max-samples 1000 --max-steps 40
    quint typecheck {{TABLE_MANAGER_SPECS}}/table_manager_test.qnt
    quint test {{TABLE_MANAGER_SPECS}}/table_manager_test.qnt --main table_manager_test --max-samples 100
    quint test {{TABLE_MANAGER_SPECS}}/table_manager_test.qnt --main without_atomic_create --max-samples 100
    quint test {{TABLE_MANAGER_SPECS}}/table_manager_test.qnt --main without_consistent_read --max-samples 100
    quint test {{TABLE_MANAGER_SPECS}}/table_manager_test.qnt --main without_consistent_list --max-samples 100
    quint run {{TABLE_MANAGER_SPECS}}/table_manager_test.qnt --main table_manager_test --step weightedStep --invariants namesAreUnique groupsAreUnique toldIsRegistered --seed 34 --max-samples 1000 --max-steps 40
    quint typecheck {{ZAIL_SPECS}}/zail_test.qnt
    quint test {{ZAIL_SPECS}}/zail_test.qnt --main zail_test --max-samples 100
    quint test {{ZAIL_SPECS}}/zail_test.qnt --main without_atomic_create --max-samples 100
    quint test {{ZAIL_SPECS}}/zail_test.qnt --main without_consistent_read --max-samples 100
    quint test {{ZAIL_SPECS}}/zail_test.qnt --main without_consistent_list --max-samples 100
    quint run {{ZAIL_SPECS}}/zail_test.qnt --main zail_test --step weightedStep --invariants isChain isHighest countedIsLogged --seed 30 --max-samples 1000 --max-steps 50

FILE_STORE_INVARIANTS := "createIsExclusive filesNeverChange writesStayVisible deletedFilesAreGone publishIsExclusive entriesNeverChange"

# Visit every state of the small instances of the file store specification (quint, with TLC)
[group: 'test']
verify-spec:
    quint verify {{FILE_STORE_SPECS}}/file_store.qnt --main file_store_entries --invariants {{FILE_STORE_INVARIANTS}} --backend tlc
    quint verify {{FILE_STORE_SPECS}}/file_store.qnt --main file_store_files --invariants {{FILE_STORE_INVARIANTS}} --backend tlc

# Replay traces of the specifications on the crates (profile: quint)
[group: 'test']
replay-spec *EXTRA_FLAGS:
    cargo nextest run --profile quint {{EXTRA_FLAGS}} --workspace --all-features


## Commits

GITLINT_CONFIG := ".github/gitlint"

# Lint the messages of the commits in a range against the commit format (gitlint)
[group: 'commits']
check-commit-msg RANGE="origin/main..HEAD" *EXTRA_FLAGS:
    @echo "📝 Checking commit messages..."
    gitlint --config {{GITLINT_CONFIG}} --commits {{RANGE}} {{EXTRA_FLAGS}}


## Misc

# Print the compiler and the formatter in use, with their paths
[group: 'misc']
toolchain:
    @command -v rustc cargo
    @rustc --version
    @echo "${RUSTFMT:-RUSTFMT is not set}"
    @"${RUSTFMT:-false}" --version

PRECOMMIT_CONFIG := ".github/pre-commit-config.yaml"
PRECOMMIT_DEFAULT_HOOKS := "pre-commit commit-msg pre-push"

# Install Git hooks
[group: 'misc']
install-git-hooks HOOKS=PRECOMMIT_DEFAULT_HOOKS:
    pre-commit install --config {{PRECOMMIT_CONFIG}} {{replace_regex(HOOKS, "\\s*([a-z-]+)\\s*", "--hook-type $1 ")}}

# Remove Git hooks
[group: 'misc']
remove-git-hooks HOOKS=PRECOMMIT_DEFAULT_HOOKS:
    pre-commit uninstall --config {{PRECOMMIT_CONFIG}} {{replace_regex(HOOKS, "\\s*([a-z-]+)\\s*", "--hook-type $1 ")}}
