# 00 — Orientation prelude

Free-text ask. No `AskUserQuestion`. Sets context that biases the whole audit — most importantly the **ranking** of findings. Mirrors `track_a/00-goal.md`.

## What this asks and why

Before reading a line of code: find out where the pipeline lives, what actually hurts if there's already geocoding, and get explicit permission to read. The felt-pain answer isn't a switch — it's the bias knob for which finding leads. A user who says "the geocode step takes forever" should see the batching diff first, even if a correctness gap technically outranks it; a user who says "I don't trust the output" should see the asset-checks gap first.

This is prose, not a form. The user types back a few sentences (or just a path).

## What Claude says

> Before I read anything, point me at the pipeline and tell me what hurts. Three things:
>
> 1. **Where's the repo?** A path I can read (`~/projects/my-pipeline`, or the Dagster project root).
> 2. **What's the felt pain?** "I need coordinates yesterday," "The geocode step takes forever," "the bill's too high," "I don't trust the output," "it works but I'd like it reviewed" — whatever's actually bugging you. This decides what I rank first.
> 3. **Permission to read.** I'll read your asset code, `pyproject.toml`, and any `.env.example` — read-only. I won't run anything or change a file until you tell me to. OK?
>
> If you don't know which asset does the geocoding, just give me the repo and I'll find it.

Match that phrasing closely. Conversational, not formal.

## How to use the answer

The repo path is load-bearing — the audit can't proceed without read access. The felt-pain answer biases the **default rank** in `audit-rubric.md`:

- **"slow" / "takes forever"** → the batching gap (R1) leads, above correctness gaps. It's what the user feels.
- **"expensive" / "the bill"** → batching + cache (R1, R3) lead; surface `concepts/06`'s dedup-and-batch math prominently.
- **"don't trust it" / "wrong points"** → the asset-checks gap (R5) and the confidently-wrong-geocode caveat from `concepts/04` lead.
- **"review it" / unspecified** → fall back to the rubric's intrinsic impact/risk order (R4 → R1 → R2 → …).

If detection later finds no geocoding at all (→ `insert.md`), the felt-pain answer informs the insertion plan's priorities instead of the rubric rank — "I need coordinates yesterday" favors the shortest path to first results; "the bill worries me" foregrounds the dedup/cost estimate.

The read-only promise is Track B's version of the line Track A draws around the user's own files: Track A runs only what it just wrote (`track_a/scaffolding.md`'s post-scaffold steps, in a directory it created), and Track B wrote nothing, so it changes nothing. The audit reads; it proposes diffs; it applies nothing until the user names what to apply.

## Branch rules

- **User gives repo path + pain** → store both; `01-locate.md` fires next.
- **User gives only a path, no pain** → fine, don't re-ask; rank by the rubric's intrinsic order, note that ranking wasn't pain-biased.
- **No repo path / no read access** → this is the one hard gate. Ask once more, plainly: "I need a path I can read to audit anything." Don't improvise an audit from description alone.
- **User asks a clarifying question instead** → answer briefly, then re-ask. Orientation is load-bearing enough to retry.
- **Multiple repos / a monorepo** → ask which project root holds the Dagster definitions; audit one at a time.

## Out of scope

- Auditing a pipeline you can't read. If the user only describes it ("we call some geocoder in a loop somewhere"), offer concept-level help from `concepts/` instead of inventing findings — see `SKILL.md`'s fallback section. Don't fabricate line numbers.
