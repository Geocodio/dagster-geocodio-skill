# Track B — existing pipeline audit

This directory is the script Claude follows when the user picks "existing pipeline" from the fork in `SKILL.md`. Track B reads an existing Dagster + geocoding pipeline, scores it against the skill's canonical patterns, and proposes **ranked, minimal, in-place diffs** — it does **not** rewrite the pipeline into Track A's shape.

## The inversion (read this first)

Track A is **interview → scaffold**: many decisions, then generate files from `templates-prose/` + `concepts/`. Track B is **orient → audit → propose-minimal-diffs**: read the user's code, find gaps versus the canonical patterns, emit small diffs the user accepts à la carte.

Track B has two modes, split by what `01-locate.md` finds. **Audit** (the pipeline already geocodes) scores the existing geocoding against the rubric and proposes in-place diffs. **Insert** (the pipeline exists but doesn't geocode yet — the literal reading of the SKILL fork, "adding Geocodio to a pipeline that already exists") plans where geocoding should go in the existing architecture (`insert.md`). Both read and plan first. Audit applies its diffs only on the user's say-so; insert never writes at all — it's plan-only, the division of labor being that Track A is the opinionated scaffolder and Track B reads the concepts and offers a plan.

The `concepts/` docs are the same in both directions. For Track A they're the *source of code*. For Track B they're the *target state to audit against*. Same docs, opposite direction of travel. When the audit says "this pipeline has no normalize-then-hash cache," the fix it points at is `concepts/01` — the very doc Track A scaffolds from.

The other inversion: **Track A imposes a spine** (parquet/DuckDB warehouse, `UPathIOManager`, a `GeocodingCache` Protocol, partitions). **Track B respects whatever architecture it finds.** If the target uses `@op` + `@graph_asset`, pandas DataFrames between ops, `load_assets_from_modules`, and no partitions, the diffs stay in *that* shape. The gravitational pull — especially right after reading all of `templates-prose/shared.md` — is to "fix" the pipeline by rewriting it into the Track A scaffold. That is the wrong move. `diff-format.md` names the rule loudly.

## Flow

```
00-orient.md       free-text prelude: repo path, felt pain, read-only permission (no AskUserQuestion)
01-locate.md       one AskUserQuestion: which asset geocodes + audit scope (pre-detected)
                   — or, if nothing geocodes yet, fork to insert.md
audit-rubric.md    the seven gap categories: detection cues + impact/risk + the coarse-geocoding guard
audit.md           the conductor: read code → run rubric → rank → emit diffs
insert.md          (no geocoding yet) plan where geocoding goes in the existing
                   architecture; plan-only — Track B never scaffolds in place
diff-format.md      output contract: minimal · in-place · respect existing architecture
```

Two orientation turns (versus Track A's five to eight), then a read-only audit, then ranked diffs. No scaffold-write phase.

## Per-file structure

`00-orient.md` and `01-locate.md` follow the Track A numbered-file convention: **What this asks and why** → (for `01`) **AskUserQuestion payload** → **Recommended** → **Branch rules**. `audit-rubric.md`, `audit.md`, and `diff-format.md` are not interview turns — they're the audit engine, analogous to how `track_a/scaffolding.md` + `templates-prose/` sit behind the interview.

## The boundary

Track A's boundary is the confirm screen: interview captures answers, scaffolding writes code (`track_a/README.md`). Track B's boundary moves to the **end**: the audit is read-only, so there's nothing to confirm before reading. The gate is the per-diff **apply menu** at the close of the audit — the user approves each diff individually (`diff-format.md`). Nothing in the user's repo changes until they name what to apply.

## Citing the concept docs

From `interview/track_b/`, the concept docs are `../../concepts/0X-*.md` and the canonical code shapes are `../track_a/templates-prose/shared.md` (same relative depth as `track_a/`). The audit cites these as target state; it does not edit them.
