---
name: "adr"
description: "Architecture decision record format specification, Context, Decision and Consequences structure, numbering, and supersession. Load when creating or editing decision records in docs/adr/"
type: "meta"
scope: "global"
---

# Architecture Decision Record Format

**MANDATORY for ALL decision records in `docs/adr/`**

> [!WARNING]
> **Workaround until lorecraft 0.4.1 is released.** Lorecraft 0.4.0 discovers only documents whose filename starts with a letter, so a record named by its number alone, `0007-<subject>.md`, is never checked. Every record therefore carries an `adr-` filename prefix, `adr-0007-<subject>.md`, and the `name` pattern in [adr.spec.json](adr.spec.json) requires it. The prefix is for the checker, not the reader; the number stays the record's identity either way. Once 0.4.1 lifts the rule, drop the prefix from the files, the links, the `name` pattern and [§3](#3-naming-schema), and remove this callout.

An ADR records one architecturally significant decision: the context that forced it, what was decided, and what that choice costs. Three sections carry every record, Context, Decision and Consequences, in that order; any other section a decision needs, such as the design or the alternatives weighed, sits between or around them. The numbering and frontmatter conventions are the ones this repository uses everywhere.

## Table of Contents

1. [Core Principles](#1-core-principles)
2. [Frontmatter Requirements](#2-frontmatter-requirements)
3. [Naming Schema](#3-naming-schema)
4. [Document Structure](#4-document-structure)
5. [Cross-Reference Rules](#5-cross-reference-rules)
6. [Content Guidelines](#6-content-guidelines)
7. [Template](#7-template)
8. [Checklist](#8-checklist)

---

## 1. Core Principles

### An ADR Records History, Not Current Behavior

**CRITICAL**: An ADR says what was chosen and why, at a date. It never governs code.

- `docs/code/` is authoritative for how code is written, and `docs/feat/` is authoritative for what zoubun does. What the code must do today is stated there, not here.
- Nothing fails a review because it contradicts an ADR. A reader who needs the current rule has come to the wrong corpus; a reader who needs to know why the rule exists is in the right one.
- An ADR that has been overtaken by events is not wrong. It is a record of a decision that was later superseded, and it stays.

### Not Every Decision Earns an ADR

Write one when the decision is architecturally significant — it shapes structure, an external interface, or a quality attribute, or it is expensive to reverse — **and** a future reader who was not in the room would otherwise be unable to reconstruct why.

Skip it when the choice is small, self-contained, already settled by `docs/code/`, or deliberately temporary. A record without a rejected alternative can still be useful when its context and constraints explain a choice a future reader could not reconstruct. The `Alternatives Considered` section is optional; include it when real options were weighed and naming the loser would help a future reader understand the decision. A decision is never filed in `docs/refs/` or `docs/domain/` either: those corpora describe subjects outside this codebase, and a choice zoubun made is not one.

Justifies writing one:

- A future contributor will need the "why", and it is not reconstructible from the code
- The decision is architecturally significant, cross-cutting, or hard to reverse
- Real alternatives were weighed and one lost

Justifies skipping:

- The choice is small, self-contained, and low-risk
- It is already fully settled by `docs/code/` or `docs/feat/`
- It is temporary — a workaround, an experiment, a proof of concept
- Nothing was rejected

### One Decision Per Record

One ADR, one decision. A record that bundles two architecturally distinct choices cannot be superseded, because half of it will outlive the other half. Split it.

### The Corpus Is a Forward-Only Log

**CRITICAL**: A record may reference records with a lower number. It may never reference one with a higher number.

Numbers are allocated in the order decisions are taken, so a record's number is also its position in time. When `0003` is written, `0005` does not exist, and it cannot be cited. A forward link can therefore only arrive by editing a record after the fact — which is exactly what the next principle forbids — and it makes the corpus a graph that has to be maintained rather than a log that is appended to.

The consequences are concrete:

- Supersession is recorded **only on the record that supersedes**. The superseded record announces its standing through its `decision` field and does not link forward.
- The same holds for prose. A body paragraph may not cite a higher-numbered record either; the rule is about the reference, not about which section it sits in.
- A record whose decision was later revisited is found by scanning forward, not by following a link out of it:

    ```bash
    grep -l 'Supersedes \[adr-0004' docs/adr/*.md
    ```

That derivation replaces a stored back-link for the same reason no document here keeps an inventory of its corpus: a link that must be added later is a second thing to maintain, and nothing fails when it is forgotten.

Looking forward is not the same as linking forward, and a record should look forward. Naming the question a later decision will have to answer — which encoding a sink uses, how a component is partitioned — is part of stating what this decision costs, and it is how a follow-on gets written rather than forgotten.

What a record may not do is settle that question in advance. State the open question and the constraints this decision places on any answer to it; do not name the answer, do not write it as though it were already agreed, and do not reserve a number for it. A later record is free to conclude something this one did not anticipate — that freedom is the reason it is a separate decision — and a reader who finds an earlier record's guess written as settled has been misled by a record with no authority to settle it. Phrase the anticipation so that it stays true whichever way the later decision goes.

A decision that needs to point at a later one is a decision that was not finished. Write the later record so that it names the earlier one, and let the pair be read in the order it happened.

### Accepted Records Are Immutable

Once a record's `decision` is `accepted`, its body is not rewritten to match a later change of mind. Two ways forward:

- **Amend** — append new information under a dated heading, leaving the original text intact.
- **Supersede** — write a new ADR that names this one, and change this one's `decision` ([§5](#5-cross-reference-rules)).

A superseded record is never deleted. Its whole value is telling a future reader that this ground was covered and how it came out.

### Date What Will Age

Costs, version numbers, benchmark figures, and vendor terms go stale silently. Name the date or version a claim reflects, so a future reader can tell a stale paragraph from a current one. The `date` field covers the decision itself; a figure inside the body carries its own.

### Dynamic Discovery

Decision records use YAML frontmatter for lazy loading. Agents query frontmatter to decide which records to load, so no document and no entrypoint hardcodes an inventory of the corpus.

---

## 2. Frontmatter Requirements

**CRITICAL**: Every decision record MUST begin with valid YAML frontmatter:

```yaml
---
name: "adr-NNNN-<subject>"
description: "The choice and its subject. Load when [trigger conditions]"
type: "adr"
decision: "proposed|accepted|rejected|deprecated|superseded"
date: "YYYY-MM-DDTHH:MM:SSZ"
---
```

### Field Requirements

| Field         | Required | Format                                                        | Description                                       |
|---------------|----------|---------------------------------------------------------------|---------------------------------------------------|
| `name`        | YES      | kebab-case, the filename minus `.md`                          | Unique identifier; see [§3](#3-naming-schema)     |
| `description` | YES      | Single line, succinct                                         | Discovery-optimized description (see below)       |
| `type`        | YES      | `adr`                                                         | Always this value in this corpus                  |
| `decision`    | YES      | `proposed`, `accepted`, `rejected`, `deprecated`, `superseded` | Where the decision stands (see Decision Definitions) |
| `date`        | YES      | ISO 8601 instant with an explicit UTC offset                  | When the record reached its current standing       |

**All values are double-quoted**, matching [code.md §2](code.md#2-frontmatter-requirements): one form means a diff on a field is always a change of value, never a change of style.

A decision record carries no `scope` field. It governs no code ([§1](#1-core-principles)), so an application scope has nothing to say.

### Why the Decision's Standing Is Not `status`

`status` is reserved for the lifecycle of the *document*:
`draft`, `stable`, or `deprecated`. Where a decision stands is a property of the *decision*, and MADR's
vocabulary collides with that one on two values that mean different things — a `deprecated` decision is a practice
the project abandoned, while a `deprecated` document is one no reader should rely on.

The two are kept apart. `decision` carries MADR's vocabulary; `status`, if written at all, carries the document lifecycle. A
record MAY carry `status: "draft"` while it is being written, but an accepted record is a stable document
whatever became of the decision it records, so `status` is normally absent.

`generated` is a mapping with a required `by` and an optional `at`, recording how the current content was produced; `verified` is a list of such mappings, recording who has since confirmed it. `by` is `<producer>/<version>`, `human:<id>` or `process:<id>`, and `at` is an ISO 8601 instant with an explicit UTC offset.

`date` is not `generated.at`. It records when the *decision* reached its current
standing, which is not when the file was last written.

It is nonetheless a timestamp, and it is written the way every timestamp under `docs/` is written: an
absolute ISO 8601 instant with an explicit UTC offset, `"2026-09-05T00:00:00Z"` rather than `"2026-09-05"`.
One form across `docs/` means a comparison never has to guess at a missing offset. Where only the day is known, use
midnight UTC; the extra precision is not a claim about the hour, it is the format the field is read under.

### Decision Definitions

| Decision     | Meaning                                                                                    |
|--------------|--------------------------------------------------------------------------------------------|
| `proposed`   | Written to be argued about; nothing depends on it yet                                       |
| `accepted`   | The project is committed; the body is frozen                                                |
| `rejected`   | Proposed and turned down; kept so the argument is not repeated                              |
| `deprecated` | No longer followed, with nothing replacing it; the practice it describes is simply gone     |
| `superseded` | A later decision replaced it; the body stays, and the successor names it — this record does not link forward |

Changing where a record stands is an edit to the `decision` and `date` fields alone — never to the body, and never by adding a link to the record that replaced it.

### Description Guidelines

Descriptions are optimized for discovery and answer two questions:

1. **What was decided?** — the subject of the choice, and the direction taken
2. **When should an agent load it?** — a "Load when" clause with trigger terms

**Requirements:**

- Written in third person (no "I" or "you")
- Include a "Load when" clause with trigger conditions
- Name the subject specifically; avoid "overview", "various", "notes on"
- No ending period

**Examples:**

- ✅ `"Adopts numbered decision records under docs/adr/ as the home for architecturally significant choices. Load when writing a decision record, choosing its number, or deciding where a past choice belongs"`
- ❌ `"ADR about docs"` (missing "Load when" trigger, subject not specific)
- ❌ `"This document describes our decision record format."` (verbose, ending period, no trigger)

### Discovery Command

The discovery command extracts the frontmatter of every decision record for lazy loading.

**Primary Method**: Use the Grep tool with multiline mode:

- **Pattern**: `^---\n[\s\S]*?\n---`
- **Path**: `docs/adr/`
- **multiline**: `true`
- **output_mode**: `content`

**Fallback**: Bash command for manual use:

```bash
grep -Pzo '(?s)^---\n.*?\n---' docs/adr/*.md 2>/dev/null | tr '\0' '\n'
```

**Cross-platform alternative** (macOS compatible):

```bash
awk '/^---$/{p=!p; print; next} p' docs/adr/*.md
```

---

## 3. Naming Schema

**Format:** file at `docs/adr/adr-<NNNN>-<subject>.md`, with `name: "adr-<NNNN>-<subject>"`

`<NNNN>` is a zero-padded four-digit sequence number. `<subject>` is a present-tense imperative verb phrase in kebab-case, naming what was decided about: `adr-0007-choose-weight-column-encoding.md`, `adr-0012-partition-the-extractor.md`.

The number is the record's identity. It is allocated once, never reused, and never changed — a superseded record keeps its number, and the record that replaces it takes a new one. Renumbering would break every citation that already exists in a commit message, a review, or another record.

The next number is one past the highest that exists:

```bash
ls docs/adr/ | grep -oE '^adr-[0-9]{4}' | grep -oE '[0-9]{4}' | sort -n | tail -1
```

Where two records are opened in parallel and collide on a number, the one merged second takes the next free number.

**This document does not list the decision records.** The corpus is discovered by reading frontmatter ([§2](#2-frontmatter-requirements)); an inventory here would be a second source of truth that goes stale on the first addition, and nothing would fail when it did.

### Naming Rules

1. **Use kebab-case** — All lowercase, words separated by hyphens
2. **Prefix, then number** — `adr-`, then four digits, zero-padded, followed by a hyphen
3. **Imperative verb phrase** — `choose-`, `adopt-`, `replace-`, `partition-`; it matches the commit message form and reads as the action taken
4. **Named for the subject, not the answer** — `choose-weight-column-encoding` stays accurate when the answer changes; `use-int32-weights` dates itself the moment it does
5. **Match filename** — `name` is the filename minus `.md`, prefix included
6. **Flat** — Every record is directly under `docs/adr/`; no subdirectories
7. **Never `index` or `log`** — `index.md` and `log.md` are reserved at every level of `docs/`; neither may name a document in this corpus

---

## 4. Document Structure

Three sections carry the decision and appear in this order. Every other section is the writer's: it may sit before, between or after them, and it is included when it has something to say.

| Section | Required | Holds |
|---|---|---|
| H1 Title | yes | The problem and its solution, in a short phrase |
| `Context` | yes | The situation and the forces that call for a decision |
| `Decision` | yes | What was decided, as numbered statements a reader can hold the design to |
| `Consequences` | yes | What follows: what changes, what it costs, and what stays true |
| `References` | no | Supersession pointing backwards, related records, and repository documents; closes the record |

### Section Meanings

- **Context** — The situation that forced the decision, written in the present tense of that moment. State the constraints and the forces actually in tension, not a generic problem statement. Name the earlier records this one builds on, so a reader arriving here knows what is already settled.
- **Decision** — What was decided, as a numbered list. Each item opens with the decision in bold, `1. **One fan-out per read.**`, followed by what it means. A statement is written so that the result can be held to it: a reader looking at the code can tell whether it follows the decision or departs from it. The decision is stated plainly; it does not hedge, and it does not re-argue the alternatives.
- **Consequences** — What the choice bought and what it cost, as a list. Name the costs still being paid, the constraints this decision places on the records that will follow it, and what stays true. A record with only positive consequences is a press release.
- **Other sections** — A design, a glossary, the alternatives considered, what is deferred, or the questions still open. Each is a `##` section with the name that says what it holds. `Alternatives Considered` is optional; when present, it records the options that lost, one bold item per option with the reason it lost.
- **References** — Supersession pointing backwards, related records, and the documents the decision touches, in the form [§5](#5-cross-reference-rules) gives. Every record cited here has a lower number than this one ([§1](#1-core-principles)).

### Amendments

An amendment is appended to the end of the file, after `References`, under a dated `## Amendment YYYY-MM-DD` heading, and leaves everything above it untouched. Use it for information that arrived after the decision — an outcome, a measured cost, a constraint that turned out differently. A change of mind is not an amendment; it is a new record.

### The Scope Line Is Not Written

Rule documents sometimes carry a bold line under the H1 naming what they govern. A decision record governs nothing, so the line has nothing to say. The H1 is followed directly by the first section, `Context` unless the writer opens with another.

**CRITICAL**: No empty sections allowed. Omit an optional section entirely rather than leaving it empty.

---

## 5. Cross-Reference Rules

### Relationship Types

| Type            | Meaning                                       | Example                                     |
|-----------------|-----------------------------------------------|---------------------------------------------|
| `Supersedes`    | Replaces an earlier record                     | 0012 -> 0004                                |
| `Amends`        | Adds to an earlier record without replacing it | 0009 -> 0003                                |
| `Related`       | Background that informed the decision          | 0007 -> concept-retractions                 |
| `Applies`       | Where the decision shows up in the project     | 0007 -> sql-join                            |

### Supersession

Supersession is recorded in one direction only, because the corpus is a forward-only log ([§1](#1-core-principles)):

1. The new record's `References` section names the old one: `Supersedes [adr-0004-choose-weight-column-encoding](adr-0004-choose-weight-column-encoding.md)`.
2. The old record's `decision` becomes `superseded` and its `date` becomes the date of that change.

Nothing else in the old record changes, and in particular no `Superseded by` link is added to it — that relationship does not exist in this corpus. A reader holding a superseded record learns *that* it was replaced from its `decision` field, and finds *what* replaced it with the grep in [§1](#1-core-principles).

### Direction Rules

A decision record may link to other records, to `docs/concepts/`, `docs/refs/`, and `docs/domain/` for the background it rests on, to `docs/feat/` for what the project committed to, and to `docs/__meta__/` for a format the decision established.

**A record never links to a higher-numbered record.** This is the corpus's own direction rule, and it applies to prose and to the `References` section alike ([§1](#1-core-principles)).

**Nothing in `docs/code/` or `docs/feat/` may reference `docs/adr/`.** Authoritative documents do not depend on a historical record; a rule that needs an ADR to be understood is a rule that is not finished. This is the one direction rule that matters, and it is what keeps the corpus deletable.

Links point at documents, never at `crates/`. A record that cites a module goes stale on the next rename, and nothing fails when it does — the same reason [code.md §6](code.md#6-content-guidelines) keeps rule examples free of module citations.

### Link Paths

Every record sits one level below `docs/`, at `docs/adr/adr-<NNNN>-<subject>.md`. Links are relative to that:

| Target | Path |
|---|---|
| Another decision record | `adr-<NNNN>-<subject>.md` |
| A concept note | `../concepts/<subject>.md` |
| A reference document | `../refs/<type>-<subject>.md` |
| A domain document | `../domain/<subject>.md` |
| A feature | `../feat/<subject>.md` |
| A code rule | `../code/<subject>.md` |
| A format specification | `../__meta__/<corpus>.md` |

In `References` the link text is the target's `name`: for another decision record its number and subject, for a document in another corpus that corpus's prefixed identifier, so a reference reads the same whether or not the reader can see which directory it came from. `References` is a numbered list, and prose cites an entry by its position in it as a bracketed number whose digits link to the target, `\\[[3](adr-0011-retain-live-tail-retraction-state.md)\\]`, which renders as [3]. The brackets are escaped so they survive rendering. The citation follows a phrase that says what the record settled, so the sentence reads without the slug and the full name appears once, in `References`.

### References Section Format

```markdown
## References

1. Supersedes [adr-0004-choose-weight-column-encoding](adr-0004-choose-weight-column-encoding.md)
2. [concept-retractions](../concepts/retractions.md) - Related: The semantics the encoding has to carry
3. [data-schema](../feat/data-schema.md) - Applies: The Z-set weight column this decision settles
```

The list is numbered so that prose can cite an entry as `\\[[2](../concepts/retractions.md)\\]`; the number is the entry's position and carries no other meaning.

---

## 6. Content Guidelines

### Source Formatting

Decision records are read and edited in Obsidian, so the source is written for that renderer:

- **Prose is not hard-wrapped.** One paragraph is one line, however long. Hard wraps make the source hard to edit under a soft-wrapping editor and produce noisy diffs when a sentence changes mid-paragraph. This departs deliberately from the 110-column rule the rule corpus uses.
- **Math is LaTeX, not Unicode.** Inline math is `$...$` and display math is `$$...$$` on their own lines, both rendered by Obsidian's MathJax. Reserve backticks for identifiers that appear verbatim in code.
- **A display block inside a list item is indented** to the item's continuation column, so it stays part of the item.

### DO

- State the forces in tension, not just the problem
- Name every option actually weighed, including doing nothing, and say why each one lost
- State each decision so that the design can be held to it, before explaining what it means
- Record what the choice costs, not only what it buys
- Date figures, versions, and measurements
- Keep the record short enough to read in full before an argument restarts

### DON'T

- Don't state rules. A sentence with "must" about this codebase belongs in `docs/code/`
- Don't describe zoubun's current implementation; that is `docs/feat/`
- Don't cite modules, types, or file paths under `crates/`
- Don't bundle two decisions into one record
- Don't rewrite an accepted record; amend or supersede it
- Don't invent or overstate alternatives that were not weighed

---

## 7. Template

File: `docs/adr/adr-{{NNNN}}-{{imperative-verb-phrase}}.md`

```markdown
---
name: "adr-{{NNNN}}-{{imperative-verb-phrase}}"
description: "{{The choice and its subject}}. Load when {{trigger conditions}}"
type: "adr"
decision: "{{proposed|accepted|rejected|deprecated|superseded}}"
date: "{{YYYY-MM-DDTHH:MM:SSZ}}"
---

# {{Short title of the solved problem and its solution}}

## Context

{{The situation, the constraints, and the forces in tension, in the present tense of that moment.}}

## Decision

1. **{{A decision}}.** {{What it means.}}

## Consequences

- {{What changes, what it costs, what stays true.}}

## Alternatives Considered {{OPTIONAL - one item per option that lost}}

- **{{Option}}.** {{Why it lost.}}

## References {{OPTIONAL - follow cross-reference rules}}

1. {{Supersedes|Amends}} [adr-{{NNNN-subject}}](adr-{{NNNN-subject.md}}) {{— a lower number than this record's}}
2. [{{doc-name}}]({{path to it — see §5}}) - {{Relationship}}: {{description}}
```

---

## 8. Checklist

### Frontmatter

- [ ] Opens with valid YAML frontmatter
- [ ] `name` is the filename minus `.md`, `adr-` prefix included
- [ ] `description` names the subject, has a "Load when" clause, and no ending period
- [ ] `type` is `adr`
- [ ] `decision` is one of `proposed`, `accepted`, `rejected`, `deprecated`, `superseded`
- [ ] `date` is an ISO 8601 instant with an explicit UTC offset, and matches the current standing rather than the first draft
- [ ] No `status` field unless the record itself is a draft
- [ ] All values are double-quoted
- [ ] No `scope` field

### Structure

- [ ] H1 title, with no scope line beneath it
- [ ] Context, Decision, and Consequences are present, in order
- [ ] Each Decision item opens with the decision in bold and is stated so the design can be held to it
- [ ] Consequences say what gets harder, not only what gets easier
- [ ] Where `Alternatives Considered` is present, each option that lost is named with the reason it lost
- [ ] No empty sections
- [ ] References, where present, is the last section as written
- [ ] Prose is unwrapped, one line per paragraph
- [ ] Amendments are appended after References under a dated heading, with the body above untouched

### Naming and Organization

- [ ] File is directly under `docs/adr/`, with no subdirectory
- [ ] The file is named `adr-<NNNN>-<subject>.md`; the number is four digits, zero-padded, and one past the previous highest
- [ ] The number is unused by any other record, including superseded ones
- [ ] The subject is a present-tense imperative verb phrase naming what was decided about

### Cross-References

- [ ] Every record cited, in prose and in References, has a lower number than this one
- [ ] Supersession is recorded only on the superseding record, under References
- [ ] A `superseded` record's decision and date reflect the replacement, and it carries no forward link
- [ ] Links resolve at one level below `docs/`, per the table in [§5](#5-cross-reference-rules)
- [ ] References is a numbered list, and every prose citation is an escaped bracketed number, `\\[[n](...)\\]`, whose `n` is that entry's position
- [ ] No document in `docs/code/` or `docs/feat/` references this record
- [ ] No citation of a path, module, or type under `crates/`

### Content

- [ ] The decision is architecturally significant
- [ ] The record covers exactly one decision
- [ ] Version-sensitive figures say which date or version they reflect
- [ ] Nothing here restates `docs/feat/` or `docs/code/`
- [ ] No rule is stated about how code in this workspace is written

### Discovery

- [ ] Frontmatter is extractable with the discovery command in [§2](#2-frontmatter-requirements)

## References

- [code](code.md) - Extends: Base format spec for frontmatter, naming, and cross-reference conventions

## External References

- [Documenting architecture decisions - Michael Nygard](http://thinkrelevance.com/blog/2011/11/15/documenting-architecture-decisions) - The original Context, Decision, Consequences record this corpus follows
- [MADR — Markdown Any Decision Records](https://adr.github.io/madr/) - The source of the `decision` field's vocabulary
- [architecture-decision-record](https://github.com/architecture-decision-record/architecture-decision-record) - Naming, lifecycle, and supersession conventions
