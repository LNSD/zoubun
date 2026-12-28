# zoubun - Agent Guide

Zoubun brings delta stream processing to Apache DataFusion through incremental aggregation and joins.

## Domains and Use Cases

- **Blockchain data** — Process blocks and transactions, with the query engine handling chain reorganizations.
- **Financial data** — Process market data from exchanges, such as trades and order book updates.
- **Observability** — Aggregate metrics and join logs with traces to track service latency and error rates as events arrive.
- **Agent traces** — Trace model calls and tool invocations across an agent run to identify failures and measure latency and token usage.

## Quick Start

If you are an AI agent working on this repository, follow these rules first:

1. Invoke `/code-rules` before planning or coding. Load the `docs/code/` rules that govern the affected crate, layer, or concern.
2. Use skills for common operations. Invoke `/code-format`, `/code-check`, `/code-test`, `/code-rules-check`, `/docs-rules-check`, `/feat-discovery`, `/feat-validate`, or `/feat-status` instead of inventing direct commands.
3. Follow the validation order: format, check, clippy, then targeted tests when warranted.
4. Fix all compile errors and clippy warnings. Do not leave known warnings behind.
5. Keep changes small, compliant with the code rules, and aligned with feature docs.

### Toolchain

The Nix flake (`flake.nix`, `flake.lock`) is the only source of the Rust toolchain and the project tools, locally and in CI. Run every recipe that this file or a skill names as `nix develop -c just <recipe>`, unless direnv has already loaded the shell. Run `just test` and `just test-e2e` as `nix develop .#e2e -c just <recipe>` even with direnv, which loads only the default shell: both include the e2e tier, which needs Anvil. Use `nix develop .#quint` for Quint. Commit and push from the shell when the git hooks are installed. Add a missing tool to `flake.nix` instead of installing it globally.

When `nix` is not on `PATH`, the agent's shell may have skipped the Nix profile. Check the default one before reporting Nix missing:

```bash
command -v nix || { [ -x /nix/var/nix/profiles/default/bin/nix ] && export PATH="/nix/var/nix/profiles/default/bin:$PATH"; }
command -v nix || echo "Nix is not installed: see https://nixos.org/download" >&2
```

### Testing default

Run tests only after `/code-format` and `/code-check` are green. Default to per-crate unit tests. Escalate only for public API changes, shared types, foundation crates, manifest changes, or integration/e2e signals. The e2e tier spawns Anvil, which the `e2e` shell provides. For model tests, model checks, simulations, Quint checks and benchmarks, the commands are in `docs/code/test-running.md`.

## Authority Order

When guidance conflicts, use this precedence:

1. Skills in `.agents/skills/` define command workflows, flags, escalation rules, and operational details.
2. `AGENTS.md` defines repository-level workflow, policy, and navigation.
3. `docs/code/` defines the authoritative code rules.
4. `docs/feat/` defines authoritative feature behavior.
5. Other docs are supporting context.

Do not duplicate command recipes in project docs, except in `docs/code/test-running.md`, which holds those of the verification checks. Put command behavior in the relevant skill and link to it by skill name.

## Canonical Resources

| Resource | Purpose |
|---|---|
| `AGENTS.md` | Project-level agent policy and workflow |
| `.agents/skills/` | Canonical command workflows and operational instructions |
| `.claude/` | Claude Code settings; `.claude/skills` is a compatibility symlink to `.agents/skills/` |
| `docs/code/` | Authoritative code rules |
| `docs/feat/` | Authoritative feature documentation |
| `docs/adr/` | Architecture decision records |
| `docs/__meta__/` | Documentation format specs |

## Skill Routing

Use the relevant skill before running covered operations:

| Need | Skill |
|---|---|
| Load the code rules before work | `/code-rules` |
| Check a changeset against the rules | `/code-rules-check` |
| Format Rust | `/code-format` |
| Check compilation and clippy | `/code-check` |
| Run targeted tests | `/code-test` |
| Deep review before a PR | `/code-review` |
| Apply a Writer's patches, or squash and push a part | `/code-integrate` |
| Rebase a stack of part branches onto a new base | `/code-restack` |
| Bring open PRs that are behind main up to date | `/code-sync` |
| Load feature context | `/feat-discovery` |
| Validate feature implementation | `/feat-validate` |
| Inspect feature maturity | `/feat-status` |
| Load the doc rules before writing | `/docs-rules` |
| Check a document against the doc rules | `/docs-rules-check` |
| Write or change a spec in `docs/__meta__/` | `/docs-rules-creator` |
| Write or supersede a decision record | `/docs-adr` |
| Write or check an agent skill | `/skills-check` |
| Commit message help | `/commit` |

Only run direct `cargo`, `just`, or tool-specific commands when no skill covers the operation, or when the skill explicitly instructs you to run that command.

## MCP Servers

Two MCP servers back this repository, both served by a running RustRover with the project open and
indexed. Neither is required: every task must still complete with `rg` and the skills alone when the
IDE is closed.

### `ide-index` — code intelligence (Rustrover)

The `mcp__ide-index__*` tools resolve through the compiler's view of the crate graph instead of
matching strings. Prefer them over text search whenever the question is semantic:

| Need | Tool |
|---|---|
| Find every usage of an item | `ide_find_references` |
| Jump to a definition | `ide_find_definition` |
| Find trait implementors | `ide_find_implementations` |
| Trace callers or callees | `ide_call_hierarchy` |
| Inspect a type's signature and docs | `ide_symbol_info` |
| Outline a file's items | `ide_file_structure` |
| Rename a symbol repository-wide | `ide_refactor_rename` |
| Move a module file with its references | `ide_move_file` |
| Read compiler and clippy diagnostics for a file | `ide_diagnostics` |

- Prefer these tools over `sed` scripts and over `Edit`/`Write` whenever a semantic tool covers the
  change. `ide_refactor_rename` and `ide_move_file` update every call site, re-export, macro
  expansion, and doc link; a hand-written replacement across those same sites will miss some.
  `ide_structural_search_replace` and `ide_replace_text_in_file` cover mechanical edits the same way.
  Reach for `Edit` and `Write` when the change is ordinary content with no symbol to resolve — new
  code, prose, config, doc comments.
- `ide_search_text`, `ide_find_file`, and `ide_find_class` are fine for literal or filename lookups;
  `grep` and `rg` remain fine for non-code text and for anything outside the indexed source tree.
- `ide_diagnostics` is a fast inner-loop signal, not a gate. `/code-check` and `/code-test` remain the
  authoritative validation, per Validation Gates.
- Check `ide_index_status` when results look empty, and run `ide_sync_files` after editing files
  outside the IDE if results look stale.

### `rustrover` — the IDE's own server

The `mcp__rustrover__*` tools overlap `ide-index` heavily. Where both cover a need, use `ide-index`;
reach for `rustrover` only for what `ide-index` lacks:

| Need | Tool |
|---|---|
| List workspace crates | `get_project_modules` |
| Inspect resolved dependencies | `get_project_dependencies` |
| Run IDE inspections over specific files | `lint_files` |
| Regex search with IDE scoping | `search_regex` |

Do not use its build and run tools — `build_project`, `execute_run_configuration`,
`execute_terminal_command`. Validation goes through `/code-format`, `/code-check`, and `/code-test`;
routing it through the IDE bypasses the Validation Gates and hides failures from the transcript.

## Development Workflow

Follow this workflow for code changes, feature work, and bug fixes:

1. Research the code. Identify affected crates, modules, feature docs, tests, and existing patterns.
2. Invoke `/code-rules`. Load the crate-specific, core, architectural, or principle rules that match the task before drafting a plan or editing code.
3. Load feature context when behavior is involved. Use `/feat-discovery` for feature semantics and `/feat-validate` when checking implementation against documented behavior.
4. Plan from loaded guidance. The plan must reflect repository conventions for module layout, error handling, logging, tests, service patterns, and validation boundaries.
5. Implement the smallest correct change. Prefer clear, type-safe, maintainable code over clever abstractions.
6. Run `/code-format` after each coherent edit chunk and before checks.
7. Run `/code-check`. Fix compile errors first, then clippy warnings. Re-run until clean.
8. Run `/code-test` only after format/check/clippy are clean, using the smallest scope justified by the blast radius.
9. Run `/code-rules-check` once the implementation is complete. It checks the changeset against the rules in `docs/code/` and reports violations with the document behind each one. Fix every finding, or record why the deviation is deliberate.
10. Complete by documenting skipped tests or checks and calling out residual risk. Use `/code-review` when the change is large or risky enough to need bugs, regressions, security, and soundness examined as well.

If validation fails, fix the issue and return to `/code-format`, then `/code-check`, then `/code-test` as needed.

## Planning Requirements

Plans must be grounded in the loaded rules, not assumptions. This applies equally when the user explicitly asks for a plan.

Before drafting a plan, agents must:

1. Understand the request and likely affected crates.
2. Invoke `/code-rules` for the relevant implementation guidance.
3. Load the boundary rules when touching RPC responses, SQL input, config parsing, or any other external seam.
4. Ask a concise question if requirements are ambiguous enough that implementation would be guesswork.

Skipping `/code-rules` commonly causes invalid plans, such as using the wrong module layout, error pattern, test tier, or validation boundary.

## Validation Gates

Use these gates before considering work complete:

| Gate | Requirement |
|---|---|
| Format | `/code-format` after edits and before checks |
| Check | `/code-check` after formatting; compile errors must be fixed |
| Clippy | `/code-check` clippy path; warnings must be fixed |
| Tests | `/code-test` after checks are green; default per-crate unit tests |
| Rules | `/code-rules-check` after tests pass; every violation fixed or justified |
| Docs write | `/docs-rules` before writing or editing anything under `docs/` |
| Docs rules | `/docs-rules-check` after editing anything under `docs/`; `lorecraft check` decides the mechanical rules |

Do not run tests before compile and clippy checks are clean. Do not broaden test or check scope for convenience; broaden only when the skill's blast-radius signals apply.

## Coding Principles

The `principle-*` documents are the design rules. Their `/code-rules` catalog descriptions state each rule in
full, so loading the catalog gives you all of them; read a full document when you need its examples or its
Pragmatism Caveat to argue a decision.

## Documentation Rules

- The code rules in `docs/code/` are authoritative for implementation style; "code rules" and "code guidelines" name the same corpus.
- Feature docs in `docs/feat/` are authoritative for documented behavior.
- If code and docs disagree, fix the code or update the doc in the same change.
- Use `/docs-rules` before writing or editing anything under `docs/`; it routes to the format specification that governs the document.
- Use `/docs-rules-check` after editing anything under `docs/`; it resolves a document's format specification from its path.
- Architecture decisions are recorded in `docs/adr/`; use `/docs-adr` to write or supersede one.
- Use `/feat-discovery` for feature context before behavior changes.
- Use `/feat-validate` to check documented functionality against implementation and tests.
- Use `/feat-status` when asked about maturity, readiness, or implementation status.

## Essential Conventions

- Never expose secrets, keys, or credentials. Use environment variables and existing config patterns.
- Validate external input at boundaries; keep trusted domain code simple.
- Preserve type safety. Prefer types that prevent invalid states.
- Hold each guarantee at the lowest level that can hold it: a type first, then a Rust predicate with its test or model check. Quint states only what those cannot, which is what depends on interleaving, faults, restarts or an outside system's promise. It never repeats what Rust already holds (`docs/code/quint-spec.md`).
- Follow existing async patterns; this codebase uses async/await heavily.
- Follow structured logging guidance from `docs/code/logging.md` and `docs/code/logging-errors.md` when adding logs or reporting errors.
- Keep docs and code in sync in the same change.

## Project References

- User docs: `docs/README.md`
