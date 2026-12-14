# Audit — the conductor

The handoff from orientation to findings. When `01-locate.md` has named the asset and scope, follow the steps here. This file is a dispatch layer — the conductor, not the score. The score is `audit-rubric.md` (what to look for) and `concepts/` (the target state). Author findings from those; don't improvise doctrine.

This is the Track B analog of `track_a/scaffolding.md`. Where scaffolding *writes files*, the audit *reads code and proposes diffs*. It writes nothing to the user's repo — `diff-format.md`'s apply menu is the only place anything changes, and only on the user's explicit say-so.

## Inputs from orientation state

- `00-orient.md` — repo path, felt pain (the ranking bias), read-only permission
- `01-locate.md` — the target asset (`<file>::<function>`), its decorator shape (`@asset` / `@op`+`@graph_asset` / `@multi_asset`), and the audit scope (full rubric / headline / one concern)

## Read pass

Read, in this order — read-only, no execution:

1. **The target asset/op** in full. Note the decorator shape, the call site, the loop structure, the response handling, and how (if at all) it caches.
2. **The surrounding module** — module-level config constants, helper functions, the resource (or lack of one), any downstream that re-parses responses.
3. **`pyproject.toml`** — is `geocodio-library-python` a dep, or the third-party `pygeocodio`, or raw `httpx`/`requests`? Pinned versions? Both client packages installed at once is its own finding: they share the `geocodio` import name and shadow each other.
4. **`definitions.py` / the `Definitions(...)`** — how assets and resources are wired; `load_assets_from_modules` vs explicit lists; partitions or none.
5. **`.env.example` / config** — how the API key and any fields/limits are supplied.

While reading, record the **decorator shape** and the **data-passing model** (parquet via IOManager? pandas DataFrames between ops? in-memory only?). Both feed `diff-format.md`'s "respect existing architecture" rule — they decide whether a resource attaches via `required_resource_keys` (op) or a typed param (asset), and where a check reads its data.

## Run the rubric

Score the asset against each of the seven categories in `audit-rubric.md`. For each, either:

- **Gap found** → record the finding: the concept doc it violates, the exact `<file>:<lines>` where you see it, the one-sentence "what I see," the impact/risk, and a **minimal** diff (per `diff-format.md`).
- **Already canonical** → say so in one line ("Cache: already normalize-then-hash, keyed on a SHA-256 of the normalized query — good"). Naming what's *right* earns trust and shows the rubric ran in full.

**Apply R6 first, as a framing pass.** Before scoring, decide whether the pipeline geocodes at place/county granularity on purpose. If it does, state that up front and tune the R5 accuracy-floor proposal down (~0.6) — do not raise a low-accuracy finding. Getting this backwards (flagging a coarse-but-correct pipeline as broken) is the fastest way to lose the user.

**Scope narrows the report, not the read.** Even for "just the headline" or "one concern," read the whole asset (it's the same cost) — then report only what scope asked for, collapsing the rest to a one-liner the user can expand.

## Rank

Order findings by the rubric's default rank (R4 → R1 → R2 → R3 → R5 → R7), then apply the felt-pain lift from `00-orient.md` (slow → R1 to the top; expensive → R1+R3; don't-trust → R5). **Present** in impact order so the biggest win reads first; note that **apply** order is dependency order (R4 before R1/R2). Quantify the headline (the rows × requests math for R1).

## Emit

Hand off to `diff-format.md` for the output contract: the per-finding presentation block, the minimal/in-place/respect-architecture rules, and the closing apply menu. Do not edit the user's files until they answer that menu.

## Degrade gracefully

- **Asset not found / unreadable** → don't invent findings. Say what you couldn't read and offer concept-level help from `concepts/` (per `SKILL.md`'s fallback section).
- **A different geocoder (not Geocodio)** → the rubric mostly still applies (batching, caching, checks, resource extraction are provider-neutral); R2 (Geocodio version) and the Geocodio-specific batch ceiling don't. Note which findings translate and which don't, rather than forcing Geocodio specifics onto another API.
- **Already-canonical pipeline** → a clean audit is a real outcome. Report "no significant gaps against the rubric" plus any minor notes; don't manufacture diffs to look busy.
