---
name: code-review
description: Deep review of the working branch — rule compliance, bugs, regressions, security, soundness. Use before opening a PR, or when a change needs scrutiny beyond /code-rules-check.
---

# Code Review

A thorough review of the current branch, run locally. It performs `/code-rules-check` at review depth — fanned
out across rule groups — and adds what a compliance check cannot see: logic gaps, regressions, security,
safety, and soundness.

## When to Use This Skill

- Before opening a PR
- After a large, risky, or long-running implementation
- Reviewing someone else's branch locally
- When `/code-rules-check` is clean but the change still warrants scrutiny

For the routine "does this follow the rules?" pass after finishing a piece of work, use `/code-rules-check`
alone — it is a fraction of the cost and is the gate in the development workflow.

## Review Checklist

Please review this code change and provide feedback on:

### 1. Security Concerns

Review for security vulnerabilities:
- Exposed secrets or credentials
- Input validation and sanitization
- SQL injection, XSS, or other OWASP Top 10 vulnerabilities
- Authentication and authorization bypasses
- For code on a trust boundary (RPC responses, SQL input, config parsing), verify compliance with `docs/code/principle-validate-at-edge.md` and any crate-specific security rules in `docs/code/`

### 2. Principles Violations

The `principle-*` documents are the design rules, and the `/code-rules` catalog states each one in full — work
from the catalog rather than a list here, which would cover a subset and go stale on the next edit.

Judge the change against all of them. Read a full principle document when you need to *argue* a finding: the
examples and the Pragmatism Caveat are what separate a violation from a deliberate, documented exception, and
a principle finding that ignores the caveat will be rejected.

### 3. Potential Bugs

Look for common programming errors such as:
- Off-by-one errors
- Incorrect conditionals
- Use of wrong variable when multiple variables of same type are in scope
- `min` vs `max`, `first` vs `last`, flipped ordering
- Iterating over hashmap/hashset in order-sensitive operations

### 4. Panic Branches

Identify panic branches that cannot be locally proven to be unreachable:
- `unwrap` or `expect` calls
- Indexing operations
- Panicking operations on external data

**Note**: This overlaps with the error handling patterns documented in `docs/code/rust-errors-handling.md`. Verify compliance with the project's error handling standards.

### 5. Backwards Compatibility

Verify backwards compatibility is maintained:
- Changes to `Deserialize` structs that break existing data
- Check that DB migrations keep compatibility when possible:
  - Use `IF NOT EXISTS`
  - Avoid dropping columns or altering their data types
  - Check if migration can be made friendly to rollbacks
- Breaking changes to HTTP APIs or CLIs

### 6. Code Rules Compliance

Run `/code-rules-check`, forcing its fan-out path regardless of diff size: one agent per rule group, spawned
in a single message, each applying its documents' `## Checklist` items to the diff. That skill owns the
procedure — which documents govern a change, how groups are derived, and the report format. Do not restate
its rules here; they change when `docs/code/` changes.

A finding in this dimension is a rule violation with a document behind it. Anything a reviewer notices that no
document states belongs in the dimensions above and below, not here.

### 7. Testing

Evaluate test coverage and quality:
- Reduced test coverage without justification
- Tests that don't actually test the intended behavior
- Tests with race conditions or non-deterministic behavior
- Integration tests that should be unit tests (or vice versa)
- Changes to existing tests that weaken assertions
- Changes to tests that are actually a symptom of breaking changes to user-visible behaviour
- A Quint specification that is new, changed or questioned: apply the checklist in `/code-test` under "Quint Specifications", and report whether to write, retain, reduce or remove it. Never ask for one because a protocol has only a Rust model check
- Tests that require external environment variables (e.g., API keys, RPC URLs) to run must be added to the omit list in the `[profile.local]` section of `.config/nextest.toml` so they are excluded from local test runs

### 8. Performance

Check for performance issues:
- Blocking operations in async code
- DB connection with lifetimes that exceed a local scope
- Inefficient algorithms or data structures

### 9. Documentation

Ensure documentation is up-to-date:
- The `config.sample.toml` should be kept up-to-date
- API changes are reflected in OpenAPI specs
- README and architectural docs reflect current behavior

### 10. Dead Code

Find dead code that is not caught by warnings:
- Overriding values that should be read first
- Silently dead code due to `pub`
- `todo!()` or `dbg!()` macros left in production code

### 11. Inconsistencies

Look for inconsistencies between comments and code:
- Documentation that doesn't match implementation
- Misleading variable names or comments
- Outdated comments after refactoring

### 12. Documentation Validation

When reviewing PRs, validate documentation alignment:

#### Format Validation

- **Feature docs** (`docs/feat/*.md`): Invoke `/docs-rules-check` to validate format compliance
- **Rule documents** (`docs/code/*.md`): Invoke `/docs-rules-check` to validate format compliance

#### Implementation Alignment

- **Feature docs**: Invoke `/feat-validate` to verify feature documentation aligns with actual code implementation
- Check whether code changes require feature doc updates (new features, changed behavior)
- Check whether feature doc changes reflect actual implementation state

**Process:**
1. Check if PR modifies files in `docs/feat/` or `docs/code/`
2. If feature docs changed: Run `/docs-rules-check` skill for format validation
3. If rule documents changed: Run `/docs-rules-check` for format validation
4. If PR changes feature-related code OR feature docs: Run `/feat-validate` to verify alignment
5. Report any format violations or implementation mismatches in the review

## Notes

### Focus on Actionable Feedback

- Provide specific, actionable feedback on actual lines of code
- Avoid general comments without code references
- Reference specific file paths and line numbers
- Suggest concrete improvements

### Rule Compliance is Critical

Rule violations should be treated seriously as they:
- Reduce codebase consistency
- Make maintenance harder
- May introduce security vulnerabilities (in security-sensitive crates)
- Conflict with established architectural decisions

Always run the pattern violation review (section 6) as part of every code review.

### Review Priority

Sections are ordered by priority — review from top to bottom:
1. **Security concerns** (§1, highest priority)
2. **Principles violations** (§2)
3. **Potential bugs** and **panic branches** (§3–4)
4. **Backwards compatibility** (§5)
5. **Code rule violations** (§6)
6. **Testing** (§7)
7. **Performance** (§8)
8. **Documentation**, **dead code**, and **inconsistencies** (§9–11)

## Next Steps

After completing the code review:
1. Provide clear, prioritized feedback
2. Distinguish between blocking issues (bugs, security) and suggestions (style, performance)
3. Reference specific patterns from `docs/code/` when flagging violations
4. Suggest using `/code-format`, `/code-check`, and `/code-test` skills to validate fixes
