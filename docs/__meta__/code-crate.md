---
name: "code-crate"
description: "Structure template for `docs/code/crate-*.md` rule documents: when a crate earns one, the charter, the taxonomy of what it accepts and excludes, and the single-responsibility guardrails that keep the charter true. Load when creating or editing crate-scoped docs in docs/code/"
type: "meta"
scope: "global"
---

# Crate Rule Document Template

**MANDATORY structure for ALL `docs/code/crate-*.md` documents**

The `crate-*` group documents rules that stop being true outside one crate, or outside one family of sibling crates. Where the `rust-*` group says how Rust is written anywhere and `crates-*` says how this workspace's packages are laid out, a `crate-*` document answers one question for one crate: **does this belong here?** ([code.md §3](code.md#3-naming-schema))

That question is the group's whole subject, and it decides the shape of these documents. A crate document is a **taxonomy with dispositions** — the kinds of thing someone might add, each classified as accepted or displaced, each displacement naming its destination — operationalized as a battery of **inclusion tests** that new code must pass to land in the crate, and held in place by **single-responsibility guardrails** that say which pressures would break the classification and what the standing answer to each one is. It is not a style guide for the crate's interior; how its code is spelled is owned by `rust-*`, and it is the same everywhere.

A crate document is the narrowest thing the corpus contains, and the type is the one most easily reached for by mistake. [code.md §1](code.md#1-core-principles) gives every rule exactly one home; a fact about a single module belongs in that module's rustdoc, where it cannot drift from the code it describes.

## Structure

Every crate rule document contains the following parts in order.

### Frontmatter (required)

| Field | Value | Notes |
|-------|-------|-------|
| `name` | `crate-<crate-directory-name>`, `crate-<family>`, or `crate-<subject>-<facet>` | Matches filename minus `.md` |
| `description` | Discovery-optimized summary | No trailing period |
| `type` | `"crate"` | Always |
| `scope` | `crate:<the same name the file carries after the prefix>` | Always |

**`name` and `scope` name the same thing, and disagreeing is a defect.** A document called `crate-zoubun-sql` carries `scope: "crate:zoubun-sql"`; one called `crate-source` carries `scope: "crate:source"` and covers every `crates/source-*`. The name comes from the crate's **directory** under `crates/`, which is what a reader has in hand when they go looking.

Every value is quoted, `type` included, as [code.md §2](code.md#2-frontmatter-requirements) writes it.

See [code.md §2](code.md#2-frontmatter-requirements) for field rules and description guidelines.
See [code.md §3](code.md#3-naming-schema) for full naming rules.

### When a Crate Document Is Warranted

Three tests, all of which must pass. A document that fails any of them belongs somewhere else, and the group is healthier for the refusal.

- **The rule stops being true outside the crate.** A rule that holds for a crate in any Rust project is `rust-*`; one that holds only because this workspace is laid out as it is, is `crates-*`. Only what is false elsewhere is `crate-*`.
- **The rule generalizes across the crate.** A convention that governs one module, one type, or one seam is documented at that item, in its rustdoc. A crate document that is really about one function has put the fact in the file least likely to be read when that function changes.
- **A contributor decision turns on it.** The document exists to be loaded before someone edits the crate. If nothing a contributor might reasonably do is prevented by reading it, there is no rule, only description.

**A crate document is not a description of the crate.** What the crate does, what it exposes, and how to use it are the crate root's `//!` documentation, which sits beside the code and moves with it. The document states what a change must satisfy; a reader who wants to know what the crate is reads its rustdoc.

### Header

#### Title (required)

H1 naming the crate, in the form a contributor would say it: "The `zoubun-sql` Crate". A facet document names its concern instead, and the crate is carried by `scope`: "Row Builders", "Security Review".

The title is not the filename respelled. `crate-zoubun-source-evm-rpc-tables` is "Table Definitions", not "Crate Source Evm Rpc Tables".

#### Scope line

**Omitted for a document governing one whole crate.** `scope: "crate:zoubun-sql"` already says which code answers to it, and a bold line repeating that restates the frontmatter, the title, and the corpus-wide mandate in [code.md §1](code.md#1-core-principles).

**Written where the document governs less than its `scope` implies** — a kind of item inside the crate, or a family whose member crates the `scope` value does not spell out. There it says something `scope` cannot, and it names the path pattern rather than a product ([code.md §5](code.md#5-document-structure)):

```markdown
✅ Narrows what `scope` says
**MANDATORY for ALL Arrow row builders in the `source-*` crates**
**MANDATORY for ALL DataFusion UDF struct definitions in the `zoubun-udfs-*` crates**

❌ Restates `scope: "crate:zoubun-sql"`
**MANDATORY for ALL code in the `zoubun-sql` crate**
```

### Body

#### Charter (required, first section)

One or two paragraphs stating the crate's **single reason to change** (the Single Responsibility principle), then the one question a reader can ask of any proposed addition and answer without reading further.

The question is the section's real output. It is what a contributor carries away and what every later section elaborates, so it is written as a question with a decidable answer — "would this still make sense in an application that had never heard of weighted deltas?" — not as an aspiration. A charter that ends without one has described the crate rather than governed it.

Where the crate's reason to change is not obvious from its name, say what it is **not** in the same breath. Most charters are read by someone who already has a plausible wrong model of the crate.

#### Taxonomy (required)

The core of the document: a classification of the things someone might reasonably add, with a disposition for each.

- **Accepted categories are kinds, not instances.** "Reads over a parsed statement" is a category a reader can classify a new function into; a list of the functions the crate has today is an inventory that goes stale on the next commit and teaches nothing about the next one ([code.md §6](code.md#6-content-guidelines)).
- **Excluded categories name their destination.** "No session or catalog types" is half a rule; the other half is which crate owns them. An exclusion with nowhere to go gets ignored, because the contributor still has the code and no instruction about it.
- **The categories are exhaustive over what is plausible, and mutually exclusive.** A thing that falls in two categories means the boundary is drawn in the wrong place; a thing that falls in none means the taxonomy has a hole, and the next contributor fills it by guessing.
- **The exclusions are the half that does the work.** The failure mode a crate document exists to prevent is accretion: nothing about a crate resists a plausible addition, so a crate with no written exclusions collects them one reasonable commit at a time until its charter is no longer true of it. A document listing only what belongs approves everything it forgot to mention.

Write the taxonomy as prose sections or as a table, whichever the crate's shape suits. A table earns its place when the dispositions are many and short; prose earns it when each category needs its reason stated.

#### Inclusion Tests (required)

The taxonomy says where the boundary is. The inclusion tests make it **usable on a diff**: a numbered battery a contributor runs against a proposed addition, each test answerable yes or no without reading the rest of the document, ordered so the cheapest disqualifying test runs first.

The battery below is the mandatory floor. A crate document does not restate the generic form; it **instantiates** each test with its own crate's specifics, so the reader is answering a concrete question rather than translating one.

| # | Test | Generic form | What the crate document supplies |
|---|------|--------------|----------------------------------|
| 1 | Motivation | Did the reason for this change come from the crate's single reason to change? | The crate's one reason to change, named in the charter |
| 2 | Charter | Would this still make sense with the crate's excluded world removed? | The counterfactual, phrased so it has a decidable answer |
| 3 | Classification | Does it land in exactly one accepted category? | The accepted categories, and the test that decides each |
| 4 | Displacement | If it fails 2 or 3, which crate owns it instead? | A named destination for every excluded category |

Four rules govern the battery:

- **A failed test is not a veto to argue around; it is a routing decision.** Test 4 is what makes that true, which is why a taxonomy with an unnamed destination is a defect rather than a rough edge.
- **An item that passes every test and still feels wrong means the taxonomy has a hole.** The response is to amend this document in the same change, not to admit the item and leave the next contributor to guess.
- **A test that is trivially "yes" for everything is dropped, not written vacuously.** A battery a reader learns to skip protects nothing.
- **A crate may add tests of its own** — a permitted dependency set, a vocabulary it must not name, a mechanism-versus-instance distinction — numbered after the floor. Each addition earns its place by having rejected something, or by naming a mistake the crate has actually seen.

Where a crate document adds tests, they are the crate's guardrails restated as questions. Write the guardrail once and the test as a pointer to it; two copies of the same rule drift.

#### Guardrails (required)

The taxonomy states where the boundary is. The guardrails say **what pushes on it and what the standing answer is** — the pressures that would, one commit at a time, make the charter untrue.

Each guardrail names a pressure, states the rule that answers it, and gives the cost of yielding. The pressures worth writing are the ones a reasonable contributor feels:

- **Convenience coupling.** The thing that would be easiest to reach for from inside this crate, and the reason it stays outside. A dependency direction the crate must not acquire is a guardrail, not a note.
- **Policy accumulating in a mechanism.** Where a crate provides a mechanism, the list of things using it belongs to the callers. A crate that starts enumerating its consumers' cases has taken on their reasons to change (the Open/Closed and Rate of Change principles).
- **Layer creep.** The adjacent layer whose work would be locally convenient to do here, and the seam that says it is not this crate's.
- **Vocabulary leaking in.** Domain terms that must not appear in a signature, a type name, or a doc comment, where the crate is meant to be domain-agnostic.

A guardrail is testable against a diff. "Keep the crate focused" is not one; "the manifest lists no workspace path dependency" is.

#### Further Rule Sections (optional)

Rules that are genuinely about this crate and are neither classification nor guardrail — an invariant its public surface upholds, a shape its items are expected to take. Keep them few. A crate document that grows a long tail of interior style rules has become a `rust-*` document filed under the wrong prefix.

#### Section Form

Every content section is `## N. Title`, numbered from 1, in reading order. The charter, taxonomy, and guardrail sections are numbered along with the rest.

- **Four or more sections.** Charter, taxonomy, inclusion tests, and guardrails is the floor; a crate with fewer rules than that did not need a document.
- **Sections are flat.** No `###` inside a numbered section: one that wants sub-headings is two sections.
- **The title states the rule**, in Title Case — except the charter and taxonomy sections, which are titled by the question they answer ("What Goes In", "What Stays Out"). A reader scanning only the headings has read the document.
- **Each section opens with the rule**, then the reason it exists. A rule with no stated cost is one the next reader talks themselves out of.
- **`## Checklist` and `## References` are not numbered.**
- **No Table of Contents.** Cross-section links use the generated anchor: `([§3](#3-what-stays-out))`.

#### Examples (optional, recommended where a rule turns on a shape)

**Not required anywhere, and strongly recommended in one place: a rule that turns on a shape.** A signature form, a conversion the crate owes, the difference between two arrangements that read alike — none of these survives being described. Prose that says "the type carries the same variants under the same names and declares the conversion" is correct and still leaves the reader assembling the shape from a sentence; twelve lines of fabricated code hands it to them. A guardrail constraining how an accepted item is *built* is better with a Bad/Good pair than without, and a reviewer who has seen the pair can spot the violation without re-reading the rule.

**The taxonomy sections are the opposite case, and stay prose.** A category and its disposition is stated in a sentence. A Bad/Good pair illustrating "sessions and catalogs stay out" shows one instance of an unbounded set and invites the reader to treat the instance as the rule — the exclusion is about a kind, and an example can only show a member.

So: examples cluster in the guardrails and are absent from §2 and §3. A crate document with an example under every heading has stopped classifying and started tutoring; one with none has probably left a shape rule as prose that a reader will have to guess at.

Where an example is written it is governed in full by [code.md §6](code.md#6-content-guidelines), plus one hazard characteristic of this group:

**The crate's own API is the strongest temptation to transcribe, and transcribing it is still forbidden.** A document about a crate has that crate's real types and signatures in front of it, and copying one into an example feels like precision rather than duplication. It is duplication: the signature now lives in two files, and the one in `docs/` is not compiled, not tested, and not touched when the other is renamed. Fabricate a plausible sibling instead — an item the crate does not have but might, carrying the same shape.

What stays exact is the crate's **name** — `zoubun-sql`, `zoubun-source-evm-rpc` — because a document whose subject is one crate cannot disguise which one ([code.md §6](code.md#6-content-guidelines)). What must not follow the name is its API. Third-party APIs the rule turns on stay exact for the same reason they do everywhere: a document that gets `datafusion::common::TableReference` wrong teaches the wrong thing, so verify one against the dependency before writing it.

#### Companion Documents

A crate whose rules include a security surface carries a second document at the same name plus `-security`. The pair links **bidirectionally** as `Companion`, and neither restates the other: the base document owns the conventions, the companion owns the review surface and the threat it answers to.

A facet document (`crate-<subject>-<facet>`) names its parent `Extends`, first in `## References`. The parent names its facets `Related`, never `Extends` ([code.md §4](code.md#4-cross-reference-rules)).

### Footer

#### Checklist (required)

Opens with the fixed lead-in `Before committing to `crates/<name>/`, verify:` — crate-scoped, because the reader is editing one crate rather than the workspace. A family or facet document names the path pattern its scope line names.

One `- [ ]` item per rule, in the order the sections state them. Each item is a check a reviewer can run against a diff without re-reading the document, so it names the artifact to look for rather than the principle behind it.

**The checklist opens with the inclusion tests, in their numbered order**, then continues with the guardrails. Every taxonomy category and every guardrail produces an item; a section that produces none was description. The checklist is the battery in reviewable form, so a test with no corresponding item was not a test.

#### References (required)

A crate document always has at least one entry: it is the most dependent type in the corpus and rests on rules it does not restate.

- Principle, core, and arch documents are `Foundation`, described by what the reader gets there.
- A companion is `Companion`, from both sides.
- A parent crate document is `Extends`, first in the list.
- A crate document never links to another crate's document as `Related`. Two crates that need the same rule have a shared rule, and it belongs in a `core` or `arch` document that both name as `Foundation`.

See [code.md §4](code.md#4-cross-reference-rules) for relationship types and direction rules.

#### Order of Checklist and References

**Checklist first, then References.** [code.md §5](code.md#5-document-structure) states that the order it lists is the order on the page, and puts the Checklist before the reference sections so that References and External References stay adjacent as a pair. The template in [code.md §7](code.md#7-template) emits them the other way round; where the two disagree, §5 governs, because it is the section that legislates order rather than illustrating a document.

## Template

Every crate rule document MUST follow this template:

````markdown
---
name: "crate-<crate-directory-name>"
description: "{{Brief summary. Load when [trigger conditions], no period}}"
type: "crate"
scope: "crate:<crate-directory-name>"
---

# The `{{crate-name}}` Crate

**MANDATORY for {{what this governs}}** {{OPTIONAL — only where `scope` cannot say it; omit otherwise}}

## 1. What the Crate Is

{{The single reason to change, and the one question it lets a reader ask of any proposed
addition. See Structure > Charter.}}

## 2. What Goes In

{{The kinds of item the crate accepts, as categories a reader can classify into.
See Structure > Taxonomy.}}

## 3. What Stays Out

{{The excluded categories, each naming where the excluded thing goes instead and which
foreign reason to change it would import.}}

## 4. Inclusion Tests

{{The mandatory four, instantiated for this crate, plus any the crate adds. Each answerable
yes or no on a diff. See Structure > Inclusion Tests.}}

1. **Motivation.** {{Did this change come from <the crate's one reason to change>?}}
2. **Charter.** {{Would this still make sense <with the excluded world removed>?}}
3. **Classification.** {{Does it land in exactly one of the categories in §2?}}
4. **Displacement.** {{If it fails 2 or 3, it goes to <the destination §3 names>.}}

## 5. {{The guardrail, stated as a rule}}

{{The pressure, the rule that answers it, and the cost of yielding.
See Structure > Guardrails.}}

## 6. {{A guardrail that constrains a shape}}

{{Pressure, rule, cost — then the pair, because the rule is about how an accepted item is
built rather than about which items are accepted. See Structure > Examples.}}

```rust
// ❌ Bad — {{what went wrong, and what it cost when it shipped}}
{{incorrect_example()}}
```

```rust
// ✅ Good — {{why this is right, and what it prevents}}
{{correct_example()}}
```

## Checklist

Before committing to `crates/{{crate-name}}/`, verify:

- [ ] {{One item per inclusion test, in the battery's order}}
- [ ] {{One item per guardrail}}

## References

- [{{parent-crate-doc}}]({{parent-crate-doc}}.md) - Extends: {{What the parent owns}}
- [{{crate-doc}}-security]({{crate-doc}}-security.md) - Companion: {{What the companion covers}}
- [{{core-or-arch-doc}}]({{core-or-arch-doc}}.md) - Foundation: {{What the reader gets there}}
- [{{principle-name}}]({{principle-name}}.md) - Foundation: {{The principle behind this document}}
````

## References

- [code](code.md) - Extends: Base code rules documentation format specification
