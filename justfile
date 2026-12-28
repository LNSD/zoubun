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
    #!/usr/bin/env bash
    set -e # Exit on error

    if command -v "cargo-nextest" &> /dev/null; then
        cargo nextest run {{EXTRA_FLAGS}} --workspace --all-features
    else
        >&2 echo "================================================="
        >&2 echo "ERROR: This command requires 'cargo-nextest' ❌"
        >&2 echo ""
        >&2 echo "Please install cargo-nextest to use this command:"
        >&2 echo "  cargo install --locked cargo-nextest@^0.9"
        >&2 echo "================================================="
        exit 1
    fi

# Run unit tests (profile: unit)
[group: 'test']
test-unit *EXTRA_FLAGS:
    #!/usr/bin/env bash
    set -e # Exit on error

    if command -v "cargo-nextest" &> /dev/null; then
        cargo nextest run --profile unit {{EXTRA_FLAGS}} --workspace --all-features
    else
        >&2 echo "================================================="
        >&2 echo "ERROR: This command requires 'cargo-nextest' ❌"
        >&2 echo ""
        >&2 echo "Please install cargo-nextest to use this command:"
        >&2 echo "  cargo install --locked cargo-nextest@^0.9"
        >&2 echo "================================================="
        exit 1
    fi

# Run integration tests (profile: integration)
[group: 'test']
test-it *EXTRA_FLAGS:
    #!/usr/bin/env bash
    set -e # Exit on error

    if command -v "cargo-nextest" &> /dev/null; then
        cargo nextest run --profile integration {{EXTRA_FLAGS}} --workspace --all-features
    else
        >&2 echo "================================================="
        >&2 echo "ERROR: This command requires 'cargo-nextest' ❌"
        >&2 echo ""
        >&2 echo "Please install cargo-nextest to use this command:"
        >&2 echo "  cargo install --locked cargo-nextest@^0.9"
        >&2 echo "================================================="
        exit 1
    fi

# Run e2e tests (profile: e2e)
[group: 'test']
test-e2e *EXTRA_FLAGS:
    #!/usr/bin/env bash
    set -e # Exit on error

    if command -v "cargo-nextest" &> /dev/null; then
        cargo nextest run --profile e2e {{EXTRA_FLAGS}} --workspace --all-features
    else
        >&2 echo "================================================="
        >&2 echo "ERROR: This command requires 'cargo-nextest' ❌"
        >&2 echo ""
        >&2 echo "Please install cargo-nextest to use this command:"
        >&2 echo "  cargo install --locked cargo-nextest@^0.9"
        >&2 echo "================================================="
        exit 1
    fi


## Commits

GITLINT_CONFIG := ".github/gitlint"

# Lint the messages of the commits in a range against the commit format (gitlint)
[group: 'commits']
check-commit-msg RANGE="origin/main..HEAD" *EXTRA_FLAGS:
    #!/usr/bin/env bash
    set -e # Exit on error

    # Check if gitlint is installed
    if ! command -v "gitlint" &> /dev/null; then
        >&2 echo "=============================================================="
        >&2 echo "Required command 'gitlint' not available ❌"
        >&2 echo ""
        >&2 echo "Please install gitlint using the install recipe"
        >&2 echo "  just install-gitlint"
        >&2 echo "=============================================================="
        exit 1
    fi

    echo "📝 Checking commit messages..."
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
    #!/usr/bin/env bash
    set -e # Exit on error

    # Check if pre-commit is installed
    if ! command -v "pre-commit" &> /dev/null; then
        >&2 echo "=============================================================="
        >&2 echo "Required command 'pre-commit' not available ❌"
        >&2 echo ""
        >&2 echo "Please install pre-commit using your preferred package manager"
        >&2 echo "  pip install pre-commit"
        >&2 echo "  pacman -S pre-commit"
        >&2 echo "  apt-get install pre-commit"
        >&2 echo "  brew install pre-commit"
        >&2 echo "=============================================================="
        exit 1
    fi

    # Install all Git hooks (see PRECOMMIT_HOOKS for default hooks)
    pre-commit install --config {{PRECOMMIT_CONFIG}} {{replace_regex(HOOKS, "\\s*([a-z-]+)\\s*", "--hook-type $1 ")}}

# Remove Git hooks
[group: 'misc']
remove-git-hooks HOOKS=PRECOMMIT_DEFAULT_HOOKS:
    #!/usr/bin/env bash
    set -e # Exit on error

    # Check if pre-commit is installed
    if ! command -v "pre-commit" &> /dev/null; then
        >&2 echo "=============================================================="
        >&2 echo "Required command 'pre-commit' not available ❌"
        >&2 echo ""
        >&2 echo "Please install pre-commit using your preferred package manager"
        >&2 echo "  pip install pre-commit"
        >&2 echo "  pacman -S pre-commit"
        >&2 echo "  apt-get install pre-commit"
        >&2 echo "  brew install pre-commit"
        >&2 echo "=============================================================="
        exit 1
    fi

    # Remove all Git hooks (see PRECOMMIT_HOOKS for default hooks)
    pre-commit uninstall --config {{PRECOMMIT_CONFIG}} {{replace_regex(HOOKS, "\\s*([a-z-]+)\\s*", "--hook-type $1 ")}}

# Install cargo-nextest
[group: 'misc']
install-cargo-nextest:
    cargo install --locked cargo-nextest@^0.9

# Install gitlint, which the commit-msg hook and `check-commit-msg` run (uv tool install)
[group: 'misc']
install-gitlint:
    uv tool install gitlint-core

QUINT_VERSION := "0.35.1"

# Install Quint, which the specifications in `.quint/` and their trace replays run (npm install)
[group: 'misc']
install-quint:
    npm install --global @informalsystems/quint@{{QUINT_VERSION}}

# Install cargo-machete (unused dependency checker)
[group: 'misc']
install-cargo-machete:
    cargo install --locked cargo-machete

