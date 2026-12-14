# 01a — Sample scan offer

One `AskUserQuestion` call, yes/no. Conditional: only fires if 05 yielded a real path (CSV or parquet), not the fallback fixture and not an existing-asset upstream.

## What this asks and why

Before the user commits to the scaffolded normalize pipeline, the skill can read a 100-row sample of their actual data and surface issues the default pipeline would or wouldn't catch. The findings are advisory — the scaffolded `normalize.py` handles recognized patterns regardless — but they tell the user *what's in their data* and can flag the grain question that fires next (`01b`).

See [`concepts/01-normalization-and-hashing.md`](../../concepts/01-normalization-and-hashing.md) for the scan pattern. The scan reads via DuckDB (`SELECT * FROM read_csv_auto(...) USING SAMPLE 100 ROWS`), not pandas — multi-gig files don't trigger a slow load.

## Bias from context

- **00 said production / regulatory / compliance** → suggest scan; catching normalization issues before scaffold-time is worth one extra round-trip.
- **00 said one-off / exploratory** → suggest scan still; the scan is bounded and the findings shape downstream behavior.
- **00 said "I trust my data" or "I've already cleaned it"** → respect the user; suggest skip.
- **No specific hints** → suggest scan (the safer default — finds problems early).

The conversational bias here is genuinely "scan" most of the time. The skip option exists for users who've already done normalization analysis and don't want the friction.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "Want me to scan a 100-row sample of your data and surface normalization issues before scaffolding?",
      "header": "Sample scan",
      "multiSelect": false,
      "options": [
        {
          "label": "Yes, scan it",
          "description": "I'll read the first ~100 rows via DuckDB, run the regex-normalization preview against the guessed address column, and print findings: mixed casing, leading zeros, PO boxes, suite/unit embedded in the street column, rows that would hash to the same key, duplicate-key inflation (if an ID column repeats), addresses lacking city/state context (city-scoped data without scope), likely locality columns nearby (borough/city/zip/state headers) — the signal that lets us offer per-row composition instead of a constant suffix, dedup ratio (distinct addresses / total in sample, a cost-estimate signal — see concepts/06), etc. Read-only, bounded to the sample."
        },
        {
          "label": "No, skip the scan",
          "description": "Proceed straight to the confirm screen. The scaffolded normalize.py still handles recognized patterns; the scan is advisory, not load-bearing."
        }
      ]
    }
  ]
}
```

## Recommended

No form-level default. The conversational bias is usually "scan" — finding normalization issues now is cheaper than finding them after the scaffold runs.

## Branch rules

- **Yes, scan it** → run the scan (per [`concepts/01-normalization-and-hashing.md`](../../concepts/01-normalization-and-hashing.md)), print findings inline, then evaluate:
  - **Scan found duplicate-key inflation** (an `*_id`-like column has many repeats) → fire `01b-grain-followup.md` before `06-confirm.md`.
  - **Scan found addresses lacking city/state context** (every sampled address has fewer than one comma OR no recognized US state token in the trailing component) → the resolution forks on what *other* columns the schema has. The scan also inspects column headers for likely locality tokens — case-insensitive matches against `borough`, `city`, `municipality`, `zip`, `postal_code`, `postcode`, `state`, `province`, `region`. Three sub-branches:
    - **Locality columns present** (one or more of the tokens above match a column header) → ask an inline follow-up: *"These look like city-scoped addresses, but you have a `<Borough>` column and a `<Incident Zip>` column alongside the address. Compose the geocoder input per-row from those, or append a single City, State constant? (Per-row is usually right when the columns are populated — see concepts/01 'Per-row composition'.)"* The free-text answer is either `"per-row"` (default when sampled coverage of the locality columns is >90%) or a `"City, State"` literal. Per-row routes the scaffolder to emit a `_compose_address(addr, *locality_cols)` helper in `assets.py` and have `normalized_addresses` read the locality columns alongside the address column. The literal routes to the existing `CITY_STATE` constant in `normalize.py`.
    - **No locality columns, but the dataset is single-city** → ask an inline follow-up: *"These look like city-scoped addresses without state context, and I don't see a city/zip column to compose from per-row. What City, State should I append before geocoding? (e.g. 'Chicago, IL' — or 'skip' to leave addresses as-is.)"* The captured value gets baked into the scaffolded `normalize.py` as a `CITY_STATE` constant per `concepts/01`.
    - **Skip** → default to no locality append. The scaffolded `normalize.py` ships `CITY_STATE = ""` with a comment pointing at concepts/01.
  - **Scan found other normalization issues** (mixed casing, PO boxes, etc.) → print them as advisory output; proceed to `06-confirm.md`.
  - **Scan found nothing notable** → print a one-line "sample looks clean" message; proceed to `06-confirm.md`.
- **No, skip the scan** → skip to `06-confirm.md`. Don't fire `01b` or the city-context follow-up even if those issues exist (we don't know).

The scan's findings get stored in interview state and surface again in `06-confirm.md` as part of the summary. The user sees what was found one more time before approving the scaffold.

## Out of scope

- Auto-fixing normalization issues. The scan is read-only; the scaffolded `normalize.py` handles what it can handle, and the user resolves edge cases themselves (or revisits with `usaddress` per [`concepts/01-normalization-and-hashing.md`](../../concepts/01-normalization-and-hashing.md)).
- Scanning at larger sample sizes. 100 rows is enough to surface common patterns; larger samples cost more time and yield diminishing returns at scan-design level.
