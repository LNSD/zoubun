---
name: docs-adr
description: Author, number, supersede, and review architecture decision records (ADRs) in docs/adr/. Use when recording an architecture or design decision, capturing why a choice was made and which alternatives lost, superseding or deprecating an earlier decision, checking a draft record against the records that already exist, or asking whether a decision needs an ADR and where a past choice is documented
---

# ADR Authoring Skill

Decision records live in `docs/adr/`. Three sections carry each one, Context, Decision and Consequences, in that
order; the alternatives weighed and any design detail sit in sections of their own around them.

**`docs/__meta__/adr.md` is the authority for the format**: the frontmatter,
the naming and numbering, the section set, the supersession protocol, the template, and the validation
checklist. Read it before writing. This skill is the workflow and the writing guidance — how to produce a
record that satisfies the format, fits the corpus around it, and is still worth rereading — and it keeps no
copy of the format rules.

## When to Use This Skill

- The user asks to record, document, or write up an architecture decision
- A decision was just made in conversation and is worth keeping
- An earlier decision is being replaced, deprecated, or revisited
- A draft record needs checking against the records that already exist
- The user asks whether something needs an ADR, or where a past choice is documented

## Workflow

### 1. Decide whether it earns a record

Apply §1 Core Principles, which lists what justifies
writing a record and what justifies skipping. If the user is unsure, ask what the decision is and who will
need the "why" later. That usually settles it.

### 2. Read the corpus before adding to it

Load every record's frontmatter with the discovery command in
§2 Frontmatter Requirements, and grep for the
subject:

```bash
grep -rl "<subject keyword>" docs/adr/
```

Then answer three questions, in order:

- **Is this ground already covered?** A revisited decision is a supersession, not a new independent record.
  Go to step 5.
- **Does it contradict an accepted record?** If it does, either this decision supersedes that one or it is
  not yet a decision. Two live records that disagree is the one state the corpus must never be in.
- **Does it contradict what the project has already committed to** in `docs/feat/`? Then either
  that commitment moves in the same change, or the decision is not the one being described. Settle it before
  drafting.

Reuse the vocabulary the existing records use for the same objects. Two records naming one thing differently
are two records a reader has to reconcile.

### 3. Number and name it

§3 Naming Schema fixes the number allocation, the filename
form, the `name` field, and the rule that a record is named for what was decided about rather than for the
answer. It carries the command that reports the highest number in use.

### 4. Write it

Copy the skeleton from §7 Template and fill it in, following
§4 Document Structure for what each section must carry
and the [Writing Guide](#writing-guide) below for how to write it so it survives being reread.

Gather the context from the conversation and the repository before drafting. A record written from the
decision alone, without the constraints that produced it, is the failure mode this corpus exists to prevent.

Link only backwards. The corpus is a forward-only log
(§1 Core Principles): a record may cite records with lower
numbers and never one with a higher number, in its prose as well as in `References`. Record what this decision now
constrains with `Applies` links to `docs/feat/`, which is not part of the log and may be cited
freely.

A large decision usually creates several smaller ones. Describe those follow-ons in the consequences — in
words, since they have no numbers yet — so they get written instead of forgotten. They will cite this record
when they are written; this record will never cite them.

Write each one as an open question, not as a foregone conclusion. "The sink's change encoding is still to be
decided, and this decision constrains it to something a plan can carry in a column" is a useful sentence; "the
sink will use a weight column" is this record deciding something it did not weigh options for. The later
record must stay free to answer differently, so phrase the anticipation to hold whichever way it goes.

### 5. Supersede or amend, never rewrite

An accepted record's body is immutable.
§5 Cross-Reference Rules gives the supersession
protocol, and §4 Document Structure gives the amendment
form.

Supersession is written in one direction. The new record's `References` section names the record it replaces; the
replaced record's `decision` becomes `superseded` and its `date` moves, and nothing else about it changes — no
`Superseded by` link is added, because that would point forward. Two files still change in the one commit: a
`References` line in the new record, and two frontmatter fields in the old one.

To find what replaced a record, scan forward rather than looking for a link out of it:

```bash
grep -l 'Supersedes \[adr-<NNNN>' docs/adr/*.md
```

### 6. Validate

Work through [§8 Checklist (`docs/__meta__/adr.md`), then run `/docs-rules-check` on every
file the change touches — it resolves `docs/adr/` to that specification automatically, and a supersession
touches two files.

Check the log direction explicitly, since no script decides it. Every record cited from `NNNN`, in prose and
in `References`, must have a number below `NNNN`:

```bash
grep -oE '\[adr-0[0-9]{3}-' docs/adr/adr-<NNNN>-<subject>.md | sort -u
```

## Writing Guide

A record is reread for one reason: someone is about to reopen a settled argument. What they need is the
constraints that were in play and the options that lost. The chosen option is the least interesting line in
the file — it is the one thing already visible in the code.

### Explaining

Nygard asks for "full sentences organized into paragraphs", "active voice", "a conversation with a future
developer". Fowler adds the inverted pyramid: the point first, the detail after. The failure to guard
against is not length. It is prose that reaches an idea instead of stating it: a chain of clauses the reader
holds in mind until the last one lands the conclusion.

- **State the idea, then support it.** The first sentence of a paragraph says the point in plain words.
  The rest explains or justifies. Never build up to the point; a reader should be able to stop after the
  first sentence and have it.
- **Say it; do not derive it.** "If the converter writes $+1$ and the ring writes $-1$, one column has two
  writers; if the ring writes both …" makes the reader run the comparison. Write the result: "The ring
  writes both weights, so one component owns the column."
- **No aphorisms, no riddles.** "Whoever holds the delivered batches is the differentiator" asks the reader
  to solve for the subject. Name it: "The ring holds the delivered batches, so the ring emits retractions."
- **Name the thing.** Say "the ring", not "the structure keeping the batches". A term is introduced once,
  where it first matters, and used by name from then on. A paragraph introduces at most one new term.
- **Actors and verbs, not properties.** "The ring negates the stored batch" explains a mechanism. "Exact
  withdrawal is a property of the data structure rather than of the converter" describes it from outside.
- **Say what is, not what is not.** Drop "X rather than Y" and "not X but Y" when X alone carries the
  decision. Keep the contrast only where a reader would otherwise assume Y.
- **One claim per sentence.** A justification gets its own sentence. A sentence must make sense on its own,
  without a clause carried over from the one before. Semicolons almost always mark two sentences.
- **Concrete over abstract.** Name the component, the field, the number. "3,220 to 4,602 blocks on
  Arbitrum One" over "large on the rollups".
- **No lead-in framing.** Cut "Four things shape the decision", "The first is", "It is worth noting".
  Start with the thing.
- **Active voice, named actor, present tense.** "The fetch writes, the poll reads." Nygard writes decisions as
  "We will …"; this corpus writes them as the component acting: "The buffer stores …".
- **Conditions before the clause they govern.** "On a fork deeper than the ring, the stream ends with an
  error", not the reverse.

**Repair a sentence with the Paramedic Method.** The RFC Editor's fix for the "X is what Y does" shape:
mark the prepositions and the weak verbs (is, have, do), ask who is doing what, lead with that actor, put
the action in one active verb, delete the slow start. "The buffer's view of the relation is what the reader
has drained" becomes "The buffer withdraws only what the poll has drained."

**Check the paragraphs, not only the sentences.** Read the first sentence of every paragraph and nothing
else. That list should be the record. Where it is a setup ("The depths show something else") or a bare fact,
the point is further down; move it to the front. This is the check that catches a paragraph that still
argues its way to the idea after every sentence rule is satisfied.

**Voice.** Write with the confidence of the person who made the decision. Grafana calls it "project
confidence": authoritative, with the expertise showing, in simple words. Hedges ("tends to", "in practice",
"arguably") read as an opening to reopen the argument. If something is genuinely uncertain, say what is
unknown and why in one plain sentence; do not soften a settled claim. Explain why an action matters, not
only what it is. Grafana's casual register does not carry over. ISO's house style adds: impersonal,
present tense, no imprecise references ("the figure above"), no relative time ("recently").

**Words of obligation.** ISO/IEC Directives Part 2 fixes one meaning per word: *shall* is a requirement of
the document, *should* a recommendation, *may* a permission, *can* a capability, and *must* a constraint
from outside the document. RFC 2119 adds that such words are "used with care and sparingly". For a record:

- A Decision is stated in the present indicative as the component acting ("The buffer stores …"). That is
  the record's "shall": the design is held to it. A constraint stated with "should" is one the next reader
  will treat as optional.
- *Must* marks a constraint the design did not choose: the algebra, the chain, the deployed system. "A
  withdrawal must remove exactly the delivered rows" is DBSP speaking, and belongs in Context.
- *Can* states a capability, *may* a permission; not *might* or *could*. A "must" or "never" is verifiable
  or it is not written: no "sufficiently", no "adequate".

Value-neutral in Context, declarative in Decision, honest in Consequences.

### Context

Write it in the present tense of the moment the decision was made, and make the binding constraint concrete.
"We needed a faster encoding" is not a context; "the weight column is read on every merge and the current
encoding forces a copy per batch" is. Include the non-technical forces where they mattered: what the team
knew, what was already deployed, what could not be changed in that window.

Frame each constraint so a reader can tell whether it still holds. That is what tells them whether the
decision is still sound, and it is the difference between a record that ends an argument and one that arms
both sides of it.

### Decision

One numbered item per thing decided, opening with the decision in bold and followed by what it means. Write
each item so the design can be held to it: a reader looking at the code should be able to say whether it
follows the statement or departs from it. "The fetch is bounded" cannot be held to; "**Two budgets are kept
apart.** The width caps requests in flight, and a fixed multiple of the width caps parked requests" can.

Keep the argument out of this section. The Decision states what was chosen; why the others lost belongs in
Alternatives Considered, and repeating it here gives a reader two versions to reconcile.

### Alternatives Considered

Name the option that was obviously going to lose. The obvious loser is the one someone proposes again.

Argue each option in terms of this project's actual drivers. "It is more idiomatic" says nothing; "it keeps
the copy on the merge path" does.

Where an option lost for a reason that can expire — a library was immature, a version was unreleased — say so
with the date attached (§1 Date What Will Age). That
sentence is what tells a future reader the record is worth revisiting, and it is how the corpus stays honest
about a decision whose ground is still moving.

### Consequences

Name the costs still being paid — the migration not finished, the workaround left in place, the follow-on
decision not yet made. A record with only positive consequences is a press release.

### Other sections

A decision whose design needs explaining gets a `Design` section, usually between Decision and Consequences.
What is deferred, and the questions left open, each get a section when they are more than a line in
Consequences. Name a section for what it holds; a reader scanning the headings should know where to look.

## References

- `docs/__meta__/adr.md` - The authoritative format specification, and the
  ADR-convention sources behind it
- `docs/adr/adr-0001-record-architecture-decisions.md` - Why this
  corpus exists, as a worked example
- [Documenting Architecture Decisions](https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions)
  - Nygard's original: full sentences, active voice, value-neutral context, one or two pages
- [Architecture Decision Record](https://martinfowler.com/bliki/ArchitectureDecisionRecord.html) - Fowler:
  inverted pyramid, brevity
- [Plain Language guide](https://digital.gov/guides/plain-language/writing) - the verb over its noun
- [Google developer style highlights](https://developers.google.com/style/highlights) - active voice,
  conditions before instructions
- [Grafana voice and tone](https://grafana.com/docs/writers-toolkit/write/style-guide/voice-tone-guidelines/)
  - project confidence, simple words, teach why
- [RFC 7322](https://www.rfc-editor.org/rfc/rfc7322.html) and the RFC Editor's
  [tips](https://www.rfc-editor.org/styleguide/tips/) - clear, concise, consistent; read aloud
- [Paramedic Method](https://www.cla.purdue.edu/academic/english/pw/images/lanham-paramedic-method.pdf) -
  Lanham's sentence repair
- [RFC 2119](https://www.rfc-editor.org/rfc/rfc2119.html) - §6: imperatives "used with care and sparingly"
- [ISO/IEC Directives, Part 2](https://www.iso.org/sites/directives/current/part2/index.xhtml) - §5.5
  verifiability; §7 verbal forms: shall, should, may, can, must
- [ISO house style](https://www.iso.org/ISO-house-style.html) - one idea per sentence, impersonal tone
