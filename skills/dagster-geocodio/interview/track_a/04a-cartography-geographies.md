# 04a — Cartography geographies

One `AskUserQuestion` call. Conditional: only fires if `04-cartography.md` answered "Spatial — include polygons." Common case: confirm a polygon set derived from 03's appends. Escape hatch: a full multi-select for users who want to pick fresh or are starting from "None — lat/lon only" in 03.

## What this asks and why

Cartography is a rabbit hole — dozens of standard geographies, custom polygons, spatial operations, vintage matching, projection issues. The skill ships polygon assets for a canonical set (Census tracts, ZCTAs, school districts, state legislative districts). Anything beyond gets a "wire it yourself" escape hatch via the Other option.

03's appends already largely decide which of the canonical polygons the user needs: Census stats → tract polygons; Political geographies → state-legislative polygons (upper + lower); Schools and other → school district polygons. ZCTA is the orphan — no Geocodio append maps to it because Geocodio returns postal codes, not ZCTA GEOIDs. The interview defaults to the derived set and asks the user to confirm, add ZCTA, or escape to a fresh pick.

**One steering principle that overrides the menu:** when the upstream is address-keyed, default to tract — not ZIP/ZCTA. The user just paid Geocodio for a precise GEOID; rolling up to ZIP throws that precision away. ZCTA belongs only when (a) a downstream join target is ZIP-keyed, (b) the upstream is already ZIP-keyed and the scaffold is enriching, not geocoding to a finer grain, or (c) the user has a hard reason. If none of those, the recommended path stays at tract. The ZCTA options below remain available — they just shouldn't be the default for address-input data.

See [`concepts/05-cartography.md`](../../concepts/05-cartography.md) for the rendering pattern (DuckDB spatial + GeoJSON / PMTiles), the vintage matching trap, and why aggregation stays in DuckDB while polygons join at the export step.

## Derived polygon set

Compute the default polygon set from 03's appends:

| 03 append bundle | Default polygons |
|---|---|
| Census stats | Census tracts |
| Political geographies | State legislative districts (upper + lower) |
| Schools and other | School districts |
| None — lat/lon only | (none — fire the full multi-select directly) |

Bundles are additive: a user who picked Census stats + Political geographies in 03 gets `tracts + sldu + sldl` as the default set.

## AskUserQuestion payload

When the derived set is non-empty, fire the gate. Substitute the derived list into the question text and the first option's label:

```json
{
  "questions": [
    {
      "question": "Based on your selected appends, I'll fetch [derived polygons list]. Sound good?",
      "header": "Polygons",
      "multiSelect": false,
      "options": [
        {
          "label": "Yes — proceed with the derived set (Recommended)",
          "description": "Continue with the polygons matched to your selected appends. One click; lightest path."
        },
        {
          "label": "Yes — plus ZCTA polygons",
          "description": "Also fetch ZIP-code-tabulation-area polygons. ZCTA isn't a Geocodio append; useful for ZIP-level maps. ZCTAs approximate USPS ZIPs but aren't identical — the scaffold leaves a comment to that effect."
        },
        {
          "label": "Let me pick the polygon set fresh",
          "description": "Fire the full multi-select; choose freely from the canonical set or escape to Other for custom geometry."
        }
      ]
    }
  ]
}
```

When the derived set is empty (03 picked "None — lat/lon only" but the user still chose Spatial in 04), skip the gate and fire the multi-select directly. The "Let me pick the polygon set fresh" gate option also routes here:

```json
{
  "questions": [
    {
      "question": "Which polygon sets should the scaffold fetch? (For anything beyond these — custom shapefiles, exotic geographies — pick Other and the scaffold drops a comment for you to wire it yourself.)",
      "header": "Geographies",
      "multiSelect": true,
      "options": [
        {
          "label": "Census tracts",
          "description": "The most common choropleth geography. Pairs with the Census stats appends from 03."
        },
        {
          "label": "ZIP code tabulation areas (ZCTA)",
          "description": "ZIP-level polygons. Coarser than tract; right for retail / consumer-facing maps. (ZCTAs approximate USPS ZIPs but aren't identical — the scaffold leaves a comment to that effect.)"
        },
        {
          "label": "School districts",
          "description": "Pairs with the Schools and other appends from 03. State-by-state shapefiles."
        },
        {
          "label": "State legislative districts (upper + lower)",
          "description": "Pairs with the Political geographies appends from 03. Upper and lower chambers ship as separate files."
        }
      ]
    }
  ]
}
```

## Recommended

The first gate option ("Yes — proceed with the derived set") carries `(Recommended)`. The other two are honest alternatives. When the gate is skipped (empty derived set), no form-level recommendation; the user picks freely from the multi-select.

## Branch rules

### Gate options (when the derived set is non-empty)

- **Yes — proceed with the derived set** → scaffold adds the asset pair for each polygon in the derived list. No additional questions; proceed to 05.
- **Yes — plus ZCTA polygons** → derived set + `zcta_polygons` + `zcta_choropleth`. Comment notes the ZCTA-vs-ZIP approximation.
- **Let me pick the polygon set fresh** → fire the full multi-select; per-geography rules below apply.

### Per-geography rules (when the full multi-select fires)

- **Census tracts** → scaffold adds `tract_polygons` (downloads `cb_<vintage>_us_tract_500k.zip`) and `tract_choropleth` assets. Both ship `stop_count` and `person_count` as feature properties (per [[emit-both-grains]]).
- **ZCTA** → `zcta_polygons` + `zcta_choropleth`. Comment notes the ZCTA-vs-ZIP approximation issue.
- **School districts** → `school_district_polygons` (parameterized by state FIPS — asks the user which state if not derivable from prior context) + `school_district_choropleth`.
- **State legislative districts** → `sldu_polygons` (upper) + `sldl_polygons` (lower) + matching choropleths. Same state FIPS parameter.
- **Other** (user picked Other and described what they need) → scaffold drops a `# wire your polygon source here` comment in `cartography.py` with a one-line pointer to [`concepts/05-cartography.md`](../../concepts/05-cartography.md). Doesn't add an asset; the user fills it in. The skill doesn't try to scaffold a custom polygon fetch — that path forks too widely.
- **Any selection** → scaffold pins `CARTOGRAPHY_VINTAGE` as a constant near the top of `cartography.py` with the "must match Geocodio's `census_year`" comment (per [`concepts/05-cartography.md`](../../concepts/05-cartography.md)).
- **Multiple selections** → scaffold adds the matching asset pair for each geography. Each pair is independent; no shared state across geographies.

All answers land in interview state for the confirm screen.

## Multi-county jurisdiction follow-up

When the polygon set includes a city-scoped geography (tracts, ZCTAs, school districts) AND the user named a single city in 01a's `CITY_STATE` or interview 00's free-text goal, fire a one-question follow-up *only if* that city spans more than one county. Most US cities do — Chicago and SF are the exceptions, not the rule.

```json
{
  "questions": [
    {
      "question": "Is <CITY> one county or multiple? The cartography fetch needs the COUNTYFP list to filter the Census shapefile.",
      "header": "County scope",
      "multiSelect": false,
      "options": [
        {"label": "One county", "description": "Cook County (Chicago), San Francisco County (SF), Manhattan only (NY County), etc. Scaffold uses single-equality COUNTYFP filter."},
        {"label": "Multiple counties — I'll list them", "description": "Free-text follow-up: list the COUNTYFPs. Scaffold uses COUNTYFP IN (...) filter. (NYC: 005,047,061,081,085. Houston: 201,167,339. Greater LA: 037,059.)"}
      ]
    }
  ]
}
```

If "Multiple counties," capture the COUNTYFP list as a follow-up free-text and bake into the scaffold's polygon fetch SQL (see `templates-prose/shared.md` cartography section for the `COUNTYFP IN (...)` shape). Skip this entire follow-up for state-wide or national datasets — those go to STATEFP-only or unfiltered fetches, no county-list needed.

## Out of scope

Same as 04: custom polygons (BYO shapefiles), spatial operations beyond GEOID equality (buffers, intersections, distance), projection work, vector tile generation beyond the canonical PMTiles export. When the user picks Other (via the fresh-pick escape), the scaffold drops a comment and stops — the skill knows where its scope ends.
