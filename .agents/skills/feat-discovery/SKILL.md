---
name: feat-discovery
description: Load relevant feature docs based on user query. Use when user asks about features, functionality, or how things work in the project.
allowed-tools: Bash(awk *)
---

# Feature Discovery Skill

Lazy-loads zoubun feature docs from `docs/feat/` based on user query, via YAML frontmatter matching.

## When to Use

- User asks "what is X?", "how does X work?", or about project capabilities
- User references a component and wants context
- Before implementing a feature, to understand existing functionality

Sibling skills: `/feat-status` for declared maturity, `/feat-validate` for whether the code matches the doc,
`/code-rules` for how to write the code.

## Prefetched Feature Catalog

The frontmatter of all feature docs (loaded at skill-start):

!`awk '/^---$/{p=!p; print FILENAME": "$0; next} p{print FILENAME": "$0}' docs/feat/*.md`

> **Fallback**: if the block above appears as literal text (runtime does not auto-execute dynamic context), run it yourself with the Bash tool before proceeding.

## Workflow

1. **Match** the user's query against the prefetched catalog using the fields below.
2. **Load** matched docs with the Read tool: `docs/feat/<name>.md`.
3. **Follow cross-references** in each doc's "References" section and load those too when relevant.

## Query Matching

Compare query against frontmatter fields:

- `name` — exact or partial match (e.g. "sql-aggregate", "data-schema-evm-rpc")
- `description` — semantic match (e.g. "aggregate" → `sql-aggregate-*`, "reorg" → extraction features)
- `components` — crate identifiers (e.g. `crate:zoubun`, `crate:zoubun-source-evm-rpc`)

Load multiple feature docs when:

- The query spans several features
- Features cross-reference each other (`References` section)
- The user is working on integration between components

## When NOT to Use

- User asks about code patterns or standards → `/code-rules`
- User needs to run commands → appropriate `/code-*` skill
- User asks if implementation matches docs → `/feat-validate`
- Simple file edits not requiring feature context → no discovery needed
