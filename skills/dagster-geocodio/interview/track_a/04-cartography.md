# 04 — Cartography

One `AskUserQuestion` call with two sub-questions: polygons yes/no, and (if yes) which geographies. The answer decides whether the scaffold ships cartography assets at all.

## What this asks and why

The question here is simple: do you need spatial data (geometry) or is tabular data — GEOIDs, named-place lookups, aggregates — enough? Most analytical work runs at the tabular level — `COUNT(*) GROUP BY geocoded_tract_geoid` doesn't need a polygon — and Geocodio's appends bring the named-place lookups in (e.g. `geocoded_school_district_name`, `geocoded_stateleg_lower_name`), so you typically don't need to join against Census reference rows externally either. Polygons enter when you need to *render* (a choropleth, an overlay) or to do spatial operations the tabular schema can't express (point-in-custom-polygon, area-weighted overlays). See [`concepts/05-cartography.md`](../../concepts/05-cartography.md).

The default bias is *off* — most users picking up the scaffold are doing analysis, not making maps, and the polygon assets carry real download + dependency weight (Census Cartographic Boundary files, DuckDB spatial extension). When the user does want maps, the geographies question scopes the polygon fetches to what they actually need.

## Bias from context

- **00 said dashboard / map / visualization / choropleth** → suggest polygons on.
- **00 said tract-level analysis / ACS / aggregation** without mentioning maps → polygons off; GEOIDs do the work.
- **02 appends include `census`** → tracts are an obvious geography if polygons are on.
- **02 appends include `school`** → school district polygons.
- **02 appends include `stateleg`** → state legislative district polygons.
- **No specific hints** → polygons off as the safer default; the user can opt in.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "Do you need spatial data — geometry for choropleth rendering or spatial operations — or is tabular data enough?",
      "header": "Polygons",
      "multiSelect": false,
      "options": [
        {
          "label": "Tabular only — skip polygons",
          "description": "Aggregations and joins by GEOID string. No polygon fetch, no DuckDB spatial extension, no choropleth assets. Lightest scaffold."
        },
        {
          "label": "Spatial — include polygons (choropleths, point-in-polygon, etc.)",
          "description": "Scaffold fetches Census Cartographic Boundary shapefiles, reads them with DuckDB spatial (INSTALL spatial; LOAD spatial; ST_Read), and writes GeoJSON or PMTiles features. Picks which geographies next."
        }
      ]
    }
  ]
}
```

## Recommended

No form-level default. Bias toward off when the goal doesn't mention rendering; bias toward on when it does. Pick "Tabular only" when in doubt — if the user later realizes they want polygons, adding the cartography assets is a follow-up; ripping them out is friction.

## Branch rules

- **Tabular only** → no cartography assets in the scaffold. `pyproject.toml` doesn't get the DuckDB spatial bootstrap. Aggregations stay at the GEOID layer per [`concepts/05-cartography.md`](../../concepts/05-cartography.md). Skip `04a-cartography-geographies.md`; proceed to `05-layout-and-warehouse.md`.
- **Spatial — include polygons** → fire `04a-cartography-geographies.md` next to pick which geographies. The scaffold's actual cartography assets land based on 04a's answers, not this file's.

## Out of scope

Cartography is a wide field. The skill ships polygon assets for a canonical set (Census tracts, ZCTAs, school districts, state legislative districts) and bows out of the rest. **If your needs go beyond the canonical set — custom shapefiles for neighborhoods or precincts, area-weighted overlays, point-in-polygon work, spatial joins beyond GEOID equality — pick "Tabular only" here and wire the polygon work yourself.** The scaffold drops a `# wire custom geometry here` comment in `cartography.py` so the seam is visible; everything beyond that is genuinely your call.

The skill doesn't pretend to be a GIS tutor. It scaffolds the common shape and stays out of the way.
