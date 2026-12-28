---
name: code-format
description: Format Rust code automatically. Use immediately after editing .rs files, when user mentions formatting, code style, or before commits/PRs. Ensures consistent code style following project conventions.
allowed-tools: Bash(just fmt:*) Bash(just fmt-check:*) Bash(just fmt-file:*) Bash(nix develop -c just fmt:*) Bash(nix develop -c just fmt-check:*) Bash(nix develop -c just fmt-file:*)
---

# Code Formatting Skill

This skill provides code formatting operations for the project codebase, a Rust workspace.

## When to Use This Skill

Use this skill when you need to:
- Format code after editing Rust files
- Check if code meets formatting standards
- Ensure code formatting compliance before commits

## Available Commands

Commands below are written as `just <recipe>`. Run them in the Nix shell, as `nix develop -c just <recipe>`, unless direnv has loaded it; `AGENTS.md` has the details.

### Format Rust Code
```bash
just fmt
```
Formats all Rust code using `cargo fmt --all` with the nightly rustfmt the Nix shell names in `RUSTFMT`. Outside the shell the recipe fails, because stable rustfmt ignores the options in `rustfmt.toml`. This is the primary formatting command.

### Check Rust Formatting
```bash
just fmt-check
```
Checks Rust code formatting without making changes using `cargo fmt --all -- --check`, with the same rustfmt.

## Notes

### Format Before Checks/Commit
Format code when you finish a coherent chunk of work and before running checks or committing.

This is a critical requirement from the project's development workflow:
- Do not skip formatting before checks/commit
- Run formatting before any check or test commands

### Example Workflows

**Single file edit:**
1. Edit a Rust file: `src/common/utils.rs`
2. When ready to validate, run: `just fmt`
3. Then run checks

**Multiple files edit (3+):**
1. Edit multiple Rust files across the codebase
2. When ready to validate, run: `just fmt`
3. Then run checks

## Common Mistakes to Avoid

### ❌ Anti-patterns
- **Never run `cargo fmt` directly** - Use `just fmt`
- **Never run `rustfmt` directly** - The justfile checks that the nightly rustfmt is in use
- **Never skip formatting before checks/commit** - Even "minor" edits need formatting

### ✅ Best Practices
- Format before running checks/tests or before committing
- Use `just fmt` for Rust changes
- Run `just fmt-check` to verify formatting before commits

## Next Steps

After formatting your code:
1. **Check compilation** → Use `/code-check`
2. **Run clippy** → Use `/code-check`
3. **Run targeted tests when warranted** → Use `/code-test`
