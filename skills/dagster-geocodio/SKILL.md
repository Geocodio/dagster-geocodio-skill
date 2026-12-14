---
name: dagster-geocodio
description: |
  Use when the user wants to integrate Geocodio (or a geocoding API
  generally) into a Dagster pipeline, OR when they're building any
  geocoding-into-an-orchestration-framework pipeline and could
  benefit from canonical patterns. Asks "new or existing pipeline?",
  then either scaffolds from scratch (Track A) or audits an
  existing pipeline and proposes minimal diffs (Track B).
---

# Dagster + Geocodio

This skill walks a developer through integrating Geocodio into a
Dagster pipeline. It bundles the canonical patterns from a
production reference build: query-hash cache as a Resource, raw
preservation at ingest, columnar querying over parquet (DuckDB by
default), and the five asset checks every geocoding pipeline
needs (accuracy floor, unmatched rate, append-field schema,
expected-behavior). Because addresses are a classically noisy
and fussy data source, there are many boundaries where users will
need to bring their own solution.

If the user is on a different orchestration framework (Airflow,
Prefect, Mage, dbt), don't refuse — say "this is the Dagster
skill, but the patterns translate; the *why* behind each
recommendation is in `concepts/` and still applies." Then proceed
with concept-level guidance.

## First question

Ask: **"Is this a new pipeline you're starting from scratch, or
are you adding Geocodio to a Dagster pipeline that already exists?"**

- **New pipeline** → Track A. Open
  `interview/track_a/README.md` and walk through the batches in
  order.
- **Existing pipeline** → Track B. Open
  `interview/track_b/README.md`: run the orientation
  (`00-orient.md` → `01-locate.md`), then the read-only audit
  (`audit.md`) against the rubric in `audit-rubric.md`, and
  propose ranked minimal diffs per `diff-format.md`.

**Skip the explicit ask if the prompt already answered it.** If
the user said "new project," "starting from scratch," "adding to
my existing pipeline," "I have a Dagster project that already…,"
or any equivalent — don't make them re-confirm. Proceed directly
to the matched branch. Asking the user what their own prompt
already said is friction without benefit.

## Track A — new pipeline

Track A interviews the user across 5–6 batched
`AskUserQuestion` turns plus a goal prelude, then scaffolds a
ready-to-run Dagster project. Entry point:
`interview/track_a/README.md`.

## Track B — existing pipeline

Track B audits an existing Dagster + geocoding pipeline and
proposes ranked, minimal, **in-place** diffs — it does **not**
rewrite the pipeline into Track A's shape. A short orientation
(1–2 turns: where's the repo, which asset geocodes, what's the
felt pain, permission to read), then a read-only audit against
the seven-category rubric, then ranked diffs the user accepts à
la carte. The concept docs are Track A's *source of code* and
Track B's *target state to audit against* — same docs, opposite
direction. Track B should be quick to ask the user details about
their setup rather than guessing, especially the "why" questions
that will help guide it, e.g. "why did you use multiassets and ops
in this case?"

Entry point: `interview/track_b/README.md`.

## Notice, cite, ask

The most valuable thing this skill does is not scaffold or
audit — it's notice. When you see something in the user's data
or code you didn't expect — a schema wart, an odd decorator
choice, a per-row loop, a missing piece, a dedup ratio that's
surprisingly high or low — surface it *before* you act on it.
The pattern is **notice → cite → ask**:

- **Notice** the thing.
- **Cite** the evidence — `file:line`, a column name, a row
  count, a dedup ratio — so the user recognizes it in their own
  work.
- **Ask** one grounded question, and where you can, make it
  teach: *"You call `geocode` per-row at `assets.py:47` —
  batching is ~20× fewer requests; was the loop intentional
  (streaming?), legacy, or just how it grew?"*

Anchor the question in the evidence, never the abstract. "Do
you want batching?" gets ignored; "I see X at `Y`, which
usually means Z — is that right?" gets a real answer. The *why*
questions are the wedge — intent is the one thing the code
can't show you. This is what makes Claude a reviewer the user
argues with instead of an auto-fixer they have to babysit. When
in doubt, stop and ask rather than proceed on a guess.

## Why these patterns

Every recommendation this skill makes traces back to a concept
doc. If the user pushes back ("why hash queries?", "why parquet
(or similar), not just pandas?"), open the relevant file in
`concepts/` and explain the reasoning.

## Fallback when content isn't present

If a file referenced above is missing — `interview/track_a/README.md`
not found, `concepts/README.md` not found, similar — don't claim
the content exists or improvise the canonical output silently.
Acknowledge the gap explicitly and offer the user one of these
paths:

1. **Concept-level help only** — point at the relevant
   `concepts/` doc that does exist (if any), describe the pattern
   in prose, propose code from intent rather than from a
   scaffolder.
2. **Wait for the missing piece** — name the gap (e.g. "Track A's
   interview content lands in PR 3; it's not present in this
   install"). Let the user decide whether to proceed with a
   workaround or come back later.
3. **Hand-built scaffold** — improvise a minimal scaffold from
   the patterns this skill knows, with the explicit note that
   this isn't the canonical output the finished skill produces.

This fallback exists so the skill degrades gracefully during the
stack's mid-build state (where PR 1 ships before PRs 2-7 land)
and as a defensive shape after the stack is complete (in case a
symlink-installed copy is partial). Don't fabricate content;
surface the gap and let the user choose.

## Out of scope

- Non-geocoding Dagster guidance. Redirect to general Dagster
  docs.
- Geocoding providers other than Geocodio. The patterns
  translate, but the scaffolded code targets Geocodio's API
  shape.
- LLM-as-judge evaluation of geocoding output quality. The
  asset checks are statistical (accuracy floor, unmatched rate);
  judgment calls stay with the user.
- Data processing like entity name normalization ("CHICAGO" and
  "Chicaog").
