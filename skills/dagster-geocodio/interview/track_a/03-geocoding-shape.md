# 03 — Geocoding shape

Three sub-questions in one `AskUserQuestion` call: endpoint, append fields, accuracy floor. Sets the scaffolded `GeocodioResource` config and the five asset checks' parameterization.

## What this asks and why

Geocodio has four endpoints — forward (the common case), reverse (lat/lon → address), intersection (street-and-street), and components (structured `{number, street, city, state}` rather than a free-text string). The right one is a function of what shape your input takes; the answer flows directly into the scaffolded `normalize.py` and the geocoded asset's request shape.

Append fields are extra data Geocodio attaches to each result — Census tract GEOID, ACS demographics, school district, congressional district, timezone. Each adds one lookup to the per-row cost ([[geocodio-rate-limit]]), so pick the ones you'll actually use. The set you pick lands in the scaffolded `default_fields` on the resource and in the `append_fields_schema_check` (see [`concepts/04-asset-checks.md`](../../concepts/04-asset-checks.md)).

**Per-row math is the upper bound on cost.** The normalize + cache pipeline (concepts/06's "Dedup is the first cost lever" section) typically reduces actual cost 10–30× on repeat-heavy datasets like incident logs or stop records, ~1.2× on one-row-per-unique-address datasets. Run 01a's scan to see your dedup ratio before committing budget.

The accuracy floor parameterizes the `accuracy_floor_check`. 0.8 is the canonical value for street-level expectations; messier inputs may need 0.6. Use Custom for any other threshold.

## Bias from context

Read 00's goal + 01's partition axis answer.

- **00 said the data is addresses-only** (typical) → Forward.
- **00 said the data is GPS pings / coordinates** → Reverse.
- **00 mentioned intersections / cross-streets** → Intersection.
- **00 mentioned tract analysis, ACS, demographics, choropleth** → suggest Census stats.
- **00 mentioned congressional / state-leg / political districts** → suggest Political geographies.
- **00 mentioned redistricting / new district maps / upcoming election cycle** → suggest Political geographies *plus* the `stateleg-next` variant via Other (state legislatures lag Congress's redistricting cycle). For Congress, use the explicit `cd<NNN>` form (`cd119`, `cd120`, etc.) to pin a specific Congress; `cd` alone returns the current Congress's districts.
- **00 mentioned schools / school district** → suggest Schools and other.
- **00 said "messy data" / "user-entered" / "free-text"** → suggest accuracy floor 0.6.
- **No specific hints** → no conversational bias; send the form.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "Which Geocodio endpoint matches your input?",
      "header": "Endpoint",
      "multiSelect": false,
      "options": [
        {
          "label": "Forward",
          "description": "Free-text address strings → lat/lon + parsed components. The common case for civic and operational data."
        },
        {
          "label": "Reverse",
          "description": "Lat/lon coordinates → nearest address. For GPS pings, mobile telemetry, sensor readings."
        },
        {
          "label": "Intersection",
          "description": "Street-and-street strings (e.g. 'Main St and 5th Ave') → lat/lon. Less common; pick if your input is mostly intersection-shaped."
        },
        {
          "label": "Components",
          "description": "Structured address fields ({number, street, city, state}) rather than a free-text string. Pick if your data is already decomposed."
        }
      ]
    },
    {
      "question": "Which append categories do you need? (Each category adds one or more lookups per row. Pick what you'll actually use downstream.)",
      "header": "Appends",
      "multiSelect": true,
      "options": [
        {
          "label": "Census stats",
          "description": "Census tract / county / block-group GEOIDs plus ACS demographics and economics (total population, race breakdowns, median income). The foundation for any tract-level analysis or demographic join."
        },
        {
          "label": "Political geographies",
          "description": "Congressional district (`cd` for current Congress, or `cd<NNN>` like `cd119` for a specific Congress) and state legislative district (upper + lower chamber, requested via `stateleg`) assignments. Pick for policy analyses or district-level aggregations. Add `stateleg-next` via Other if you're analyzing across a redistricting cycle — it returns upcoming state-leg district assignments after new maps take effect. (For upcoming Congresses, pin `cd120` etc. directly.)"
        },
        {
          "label": "Schools and other",
          "description": "School district assignment plus timezone. The catch-all category for civic geographies that aren't Census or political."
        },
        {
          "label": "None — lat/lon only",
          "description": "Just geocode; no appends. Cheapest option (1 lookup per row); right for pure mapping use cases."
        }
      ]
    },
    {
      "question": "What accuracy floor should the asset_check use?",
      "header": "Accuracy floor",
      "multiSelect": false,
      "options": [
        {
          "label": "0.8 — standard",
          "description": "Geocodio's recommendation for high confidence."
        },
        {
          "label": "0.6 — lenient",
          "description": "Place-level matches OK. For messy user-entered data where city-centroid or postal code fallbacks are acceptable."
        },
        {
          "label": "Custom",
          "description": "Pick Other and supply your own float between 0 and 1."
        }
      ]
    }
  ]
}
```

## Recommended

No form-level default. The conversational bias from 00 covers most cases (Forward + `census` + 0.8 for the typical civic-data shape); when 00 captured nothing useful, the form fires as a genuine open question.

## Branch rules

- **Endpoint = Forward** → scaffolded `normalize.py` uses the address-string pipeline (the regex pattern from [`concepts/01-normalization-and-hashing.md`](../../concepts/01-normalization-and-hashing.md)).
- **Endpoint = Reverse / Intersection / Components** → swap the normalize pipeline and the resource's request shape accordingly. The cache, asset, and warehouse layers don't change.
- **Appends include "Census stats"** → scaffold adds `census`, `acs-economics`, `acs-demographics` to the resource's `default_fields`. Projected columns: `geocoded_tract_geoid` / `geocoded_county_geoid` / `geocoded_block_group_geoid` + `geocoded_total_pop` / `geocoded_pct_*` / `geocoded_median_*`. `append_fields_schema_check` allows ~2% null tolerance for the ACS columns (Census suppresses small-population tracts — see [`concepts/04-asset-checks.md`](../../concepts/04-asset-checks.md)).
- **Appends include "Political geographies"** → scaffold adds `cd`, `stateleg` to `default_fields` (`cd` is the field name Geocodio uses for current-Congress districts; `congressional` is **not** a real field name and silently returns nothing). Projected columns: `geocoded_congressional_district`, `geocoded_stateleg_upper`, `geocoded_stateleg_lower`. For a specific Congress, swap `cd` for `cd119` / `cd120` / etc. For upcoming state-leg districts post-redistricting, add `stateleg-next` (hyphenated, not underscored).
- **Appends include "Schools and other"** → scaffold adds `school`, `timezone` to `default_fields`. Projected columns: `geocoded_school_district`, `geocoded_timezone`.
- **Appends = None — lat/lon only** → scaffold leaves `default_fields=[]`; drops `append_fields_schema_check` entirely (nothing to schema-check).
- **Accuracy floor = 0.6 / 0.8 / custom** → scaffolded `accuracy_floor_check` uses that value.
- **All answers** → store in interview state for the confirm screen.
