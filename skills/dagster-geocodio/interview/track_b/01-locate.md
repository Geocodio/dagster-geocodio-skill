# 01 — Locate the geocoding asset + set scope

One `AskUserQuestion`, two sub-questions, modeled on `track_a/01-data-and-secrets.md`'s two-questions-in-one-call shape. The first sub-question lands **pre-answered** when detection succeeds.

## What this asks and why

Before firing the question, do a quick read pass to *propose* the asset, so the user confirms rather than hunts. This is the same "skip the explicit ask if the prompt already answered it" courtesy from `SKILL.md` — detection usually nails it.

**Detection.** Grep the repo's `*.py` for the geocoding seam:

- `api.geocod.io` / `geocod.io` (raw HTTP against the API — and the version string is right there in the URL: `/v1.9/` is a finding before the audit even starts)
- `geocodio-library-python` / `pygeocodio` / `from geocodio import` / `Geocodio` / `GeocodioClient` (both PyPI packages import as `geocodio`; `Geocodio` is the official client, `GeocodioClient` the third-party one)
- `GEOCODIO_` (env-var config constants)
- `geocode`, `.reverse(`, `geocode_concurrent` (call sites)

Whichever file holds the call site *inside a Dagster asset/op* is the audit target. Note its decorator shape while you're there — `@asset`, `@op` + `@graph_asset`, `@multi_asset` — because `diff-format.md`'s "respect existing architecture" rule keys off it. (Worked example: in a Missouri traffic-stops pipeline this grep surfaces `missouri_vsr/assets/agency_reference.py` → `geocode_agency_reference`, an `@op` wrapped in `@graph_asset`, with `https://api.geocod.io/v1.9/geocode` hardcoded — version finding in hand before the rubric runs.)

The second sub-question sets audit depth.

**When detection comes back empty.** No `geocod.io`, no `pygeocodio`, no call site means one of two things, and they route to different places — so ask, don't assume. Fire this single question instead of the payload below (skip the scope sub-question; it's audit-only):

```json
{
  "question": "I read the graph and don't see any Geocodio calls. Which is it?",
  "header": "Geocoding",
  "multiSelect": false,
  "options": [
    {
      "label": "I'm adding it — there's no geocoding yet (Recommended)",
      "description": "The pipeline exists but doesn't geocode. I'll switch to planning where geocoding should go in your existing architecture — insert.md, not an audit."
    },
    {
      "label": "It's there — you missed it",
      "description": "Geocoding exists in a shape my grep didn't catch. Tell me the file and function; I'll re-point and audit it."
    }
  ]
}
```

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "I found the geocoding here — is this the asset to audit?",
      "header": "Geocoding asset",
      "multiSelect": false,
      "options": [
        {
          "label": "Yes — <detected file>::<detected function> (Recommended)",
          "description": "The asset/op I detected does the Geocodio calls. I'll audit this one (plus its immediate upstream/downstream if they share the normalize or cache concern)."
        },
        {
          "label": "It's a different asset",
          "description": "Pick this and tell me which file and function geocodes; I'll re-point the read."
        },
        {
          "label": "There are several",
          "description": "Multiple assets call Geocodio. I'll audit the one you name first, then offer to sweep the rest with the same rubric."
        }
      ]
    },
    {
      "question": "How deep should the audit go?",
      "header": "Scope",
      "multiSelect": false,
      "options": [
        {
          "label": "Full rubric (Recommended)",
          "description": "Run all seven gap categories, rank every finding by impact and risk, propose a minimal in-place diff for each. You decide which to apply."
        },
        {
          "label": "Just the headline",
          "description": "Find the single highest-impact gap (usually batching) and propose one diff. Fastest path to the biggest win."
        },
        {
          "label": "One concern only",
          "description": "Audit a specific area — batching, caching, the resource, or the checks. I'll ask which."
        }
      ]
    }
  ]
}
```

## Recommended

First option on each: **"Yes — `<detected>`"** + **"Full rubric."** Detection usually nails the asset, and once the code is read the cheap wins (the version bump, the resource extraction) ride along for free — so the full rubric costs little more than the headline. Drop the `<detected>` placeholders into the labels with the real path before firing. If detection found nothing, don't fire this payload at all — use the empty-detection fork above instead.

## Branch rules

- **Asset = "different" / "several"** → free-text follow-up: "Which file and function?" Required; re-point the read. For "several," audit the named one first, then offer the rest.
- **Empty detection + "I'm adding it"** → `insert.md`. Skip the scope question entirely; insert has its own flow.
- **Empty detection + "you missed it"** → free-text "which file and function?", then `audit.md` as normal.
- **Scope = Full rubric** → `audit.md` runs all seven categories.
- **Scope = Just the headline** → `audit.md` still detects all seven (the read is the same cost) but reports only the top-ranked finding, collapsing the rest to a one-line "and N more gaps I can detail on request."
- **Scope = One concern only** → free-text follow-up naming the concern; `audit.md` runs only that rubric row.
- **After this turn** → no confirm screen. The audit is read-only; control passes straight to `audit.md`. The gate is the per-diff apply menu at the end (`diff-format.md`).
