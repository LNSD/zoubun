---
name: "meta-adr"
description: "Responsibility of the `adr` specs in docs/__meta__: `adr.md` and `adr-*.md`, the specs of the decision-record corpus, and what belongs in a neighbouring family instead. Load when creating or editing an `adr` spec"
type: "meta"
scope: "global"
---

# ADR Spec Family

**Applies to `adr.md` and every `adr-*.md` in `docs/__meta__/`.** It governs those specs and nothing else: not
the records of `docs/adr/`, which `adr.md` and its namespaces govern. It adds no template: a spec of the family keeps the
[meta](meta.md) structure, and this one adds the boundary of the family.

## Responsibility

The family has one responsibility: the rules for writing the architecture decision records of `docs/adr/`. `adr` is the root, with the numbering, frontmatter, MADR structure and supersession rules every record shares; an `adr-<namespace>` spec would state a group of records.

## Belongs Here

- **It is a spec whose name is `adr` or continues it with a hyphen**, such as `adr`.
- **It states how the `adr` corpus is written**, not what one record of it decides.
- **It stays on its layer.** The root states what holds for the whole corpus, and a namespace states only what it
  adds for its group.

## Belongs Elsewhere

| When the rule is about | It belongs in |
|---|---|
| What holds for every spec | [meta](meta.md) |
| A single record of `docs/adr/` | that record, not a spec |
| A family other than `adr` | the spec of that family |

## Checklist

- [ ] Every spec it covers is named `adr` or `adr-<namespace>`
- [ ] No rule is about one record of `docs/adr/`
- [ ] A rule that holds for every spec is in [meta](meta.md), not repeated here

## References

- [meta](meta.md) - Extends: Base of the meta specs that this meta spec narrows
