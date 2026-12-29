---
name: code-test
description: Run targeted tests after format/check/clippy are green. Defaults to per-crate unit tests; escalates tier (integration/e2e) or scope (workspace) only on explicit signals. The e2e tier spawns Anvil and runs in the `e2e` Nix shell, which provides it. Also use to decide whether to write, retain, reduce or remove a Quint specification, or to weigh what a scenario, sample, replay or model check shows.
allowed-tools: Bash(just test:*) Bash(just test-unit:*) Bash(just test-it:*) Bash(just test-e2e:*) Bash(just test-doc:*) Bash(cargo nextest run:*) Bash(cargo nextest list:*) Bash(nix develop .#e2e -c just test:*) Bash(nix develop -c just test-unit:*) Bash(nix develop -c just test-it:*) Bash(nix develop -c just test-doc:*) Bash(nix develop .#e2e -c just test-e2e:*) Bash(nix develop -c cargo nextest run:*) Bash(nix develop -c cargo nextest list:*)
---

# Code Testing Skill

Runs project tests via cargo-nextest, which the Nix shell provides. Run the commands below as `nix develop -c <command>`, unless direnv has loaded the shell. `just test` and `just test-e2e` include the e2e tier, so run them as `nix develop .#e2e -c just <recipe>` even with direnv, which loads only the default shell without Anvil.

## Prerequisite

**`/code-format` and `/code-check` must be green first.** If dirty, return to `/code-check` — compile/clippy issues are faster and cheaper to surface there than via a test build.

## Scope Selection

Pick the first row whose **blast radius** covers the change — the set of code paths a mistake in this change could plausibly break. Broader rows are escalations; invoke them only when a signal pushes the radius outward.

| Blast radius                                                | Command                                        |
|-------------------------------------------------------------|------------------------------------------------|
| None (docs/comments only)                                   | Skip; state why                                |
| Internal to one crate (no public-API or shared-type impact) | `cargo nextest run --profile unit -p <crate>`  |
| Reaches callers (dependent crates may break)                | `just test-unit`                               |
| Crosses a crate boundary or a `TableProvider`/plan seam     | `just test-it [-p <crate>]`           |
| End-to-end pipeline against a live chain                    | `just test-e2e` (spawns Anvil)                 |

**Signals that push the radius outward (from "internal" to "reaches callers"):**
- Changed signature, visibility, or semantics of a `pub` item (fn, trait, struct field, enum variant).
- Changed a shared type, error, or protocol definition that crosses crate boundaries.
- Edited a foundation crate (`zoubun`) that others depend on.
- Changed `Cargo.toml` / `Cargo.lock` / feature flags.

If none fire, the change is internal — per-crate unit is enough.

**`it_*` filter trap**: nextest profiles partition on the `it_*` prefix. A name filter (`-E 'test(foo)'`) matching `it_foo` pulls in integration-tier behaviour, which the `unit` profile deliberately excludes. Inspect the prefix before filtering.

## Commands

| Command                                       | Purpose                                                                          |
|-----------------------------------------------|----------------------------------------------------------------------------------|
| `cargo nextest run --profile unit -p <crate>` | Default. Per-crate unit tests.                                                    |
| `just test-unit`                              | All unit tests (workspace, `unit` profile). No external deps.                     |
| `just test-it [-p <crate>]`          | `<crate>/tests/` targets and in-tree `it_*` modules (`integration` profile).      |
| `just test-e2e`                               | Top-level `tests` package (`e2e` profile). Spawns Anvil; needs the `e2e` shell. |
| `just test-doc`                               | Doctests, which nextest does not run. Run it when a change touches a doctest or an API one names. |
| See `docs/code/test-running.md`               | Model tests, model checks, simulations, Quint checks and benchmarks.             |
| `just test`                                   | Full workspace, all tiers; needs the `e2e` shell. Slowest; reserve for pre-PR sweeps.                    |

Flags (append to any command): `-p <crate>`, `-E '<filter>'`, `test_name` substring, `-- --show-output`.

### The e2e tier and Anvil

The e2e package spawns a local Anvil node per test (`tests/src/fixtures/anvil.rs`) to mine blocks and
trigger reorgs against a real EVM RPC surface. Anvil ships with Foundry, which only
the `e2e` shell adds: use `nix develop .#e2e`. Where that shell cannot run, defer the tier to CI and say so
rather than reporting a pass.

Tier boundaries are declared in `.config/nextest.toml`; the tiers themselves are documented in
`docs/code/test-organization.md`.

## Quint Specifications

Use this checklist to decide whether to write, retain, reduce or remove a Quint specification. `docs/code/quint-spec.md` says when one is owed.

- [ ] **What design question are we answering?**
- [ ] **What assumptions does the answer depend on?**
- [ ] **What observable property would a wrong design violate?**
- [ ] **Can we demonstrate the violation by weakening an assumption or removing a rule?**
- [ ] **What evidence does Quint provide beyond our Rust verification?**

Before deciding, read [references/quint-evidence.md](references/quint-evidence.md): how to answer each question, one trace worked through, and what each kind of check shows.

## Anti-patterns

- Running tests before `/code-check` is green.
- Using `just test-unit` (workspace) when the change is internal to a single crate — use per-crate unit.
- Reporting the e2e tier as passing when it ran without `anvil`.
- Using `cargo test` — always `cargo nextest run` or a justfile wrapper. For doctests that wrapper is `just test-doc`.
- Filtering on an `it_*` name under the `unit` profile — the profile excludes it, so nothing runs.
- Reporting more than a check showed, such as a sampled run as exhaustive. See [references/quint-evidence.md](references/quint-evidence.md).
- Skipping tests on a behavior change (docs/comments-only is the only acceptable skip).

## Pre-approved commands

Runnable without user permission, directly or through `nix develop -c`: `cargo nextest run --profile unit -p <crate>`, `just test-unit`,
`just test-it`, `just test-doc`.

## Debugging logs

Set `RUST_LOG={error|warn|info|debug|trace}` for the log level, or `RUST_LOG="crate=level,..."` for
per-crate overrides. Append `-- --show-output` to surface logs from passing tests. Full details:
`docs/code/logging.md`.

Example: `RUST_LOG=debug cargo nextest run --profile unit -p zoubun-source-evm-rpc -E 'test(my_failing_test)'`

## Next Steps

After tests pass: run `/code-rules-check` on the changeset, then review and commit.
