# Cartography

GEOIDs first. Polygons only when you actually need them.

A GEOID is a stable string identifier for a Census geography — `06073006500` is San Diego County, Tract 65. Geocodio's `census` append returns the FIPS components (`state_fips`, `county_fips`, `tract_code`) and a composed `full_fips` form; the scaffold projects the **composed** 11-digit GEOID. Once you have it you can aggregate by tract, join Census ACS data, filter by county prefix, do almost any analysis a researcher cares about — all without ever loading a polygon.

Polygons enter the picture when you need to *render* (a choropleth, an overlay), when you need geometric operations the GEOID schema can't express (point-in-custom-polygon, area-weighted overlays), or when the geometry itself is the question. For everything else, the GEOID is the answer.

## Vintage matching

The trap: Geocodio's `census_year` and your polygon vintage must agree. Pin both.

Census re-draws tract boundaries after each decennial — 2020 boundaries differ from 2010 boundaries; some tracts split, some merge, some renumber. The bare `census` append field returns whatever vintage Geocodio is currently defaulting to (as of early 2026 that's `census2025`), and that default rolls forward whenever Geocodio cuts new boundaries. Your polygon shapefile is pinned to *some* vintage when you download it. If the two disagree, GEOIDs that look identical refer to different shapes, and your join silently produces wrong polygons under correct-looking counts.

**Pin both explicitly.** Request `census2023` (or `census2024`, etc.) instead of bare `census` to lock the geocoding vintage; pin the polygon shapefile's vintage as a named constant in the cartography module. The scaffolded code does both — bumping one without the other is the kind of mistake the next person reading the code should be able to catch.

## Fetching the polygons

The default pattern keeps polygons inside DuckDB-land. The Cartographic Boundary files index at [`census.gov/geographies/mapping-files/time-series/geo/cartographic-boundary.html`](https://www.census.gov/geographies/mapping-files/time-series/geo/cartographic-boundary.html) lists what's available per vintage; the actual zips live under `www2.census.gov/geo/tiger/GENZ<vintage>/shp/`. Download to a local cache, then read with `ST_Read` after `INSTALL spatial; LOAD spatial;`. Twenty lines or so, all using tools the scaffold already ships — DuckDB is already in the dependency tree, no extra ecosystem to install. The URL constants stay visible at the top of the module, so a vintage bump is one obvious edit instead of an argument passed to a wrapper.

**Download to a local file first; do NOT use `/vsicurl/` for HTTP-fetched zips.** DuckDB spatial's bundled GDAL supports `/vsizip/` against local zip paths but does NOT support `/vsicurl/` for streaming a zipped shapefile over HTTP — `ST_Read('/vsizip//vsicurl/https://.../foo.zip/foo.shp')` raises `IO Error: Could not open GDAL dataset` (verified against DuckDB 1.x + spatial extension). The fix is two lines: `urllib.request.urlretrieve(URL, local_path)` (idempotent — guard with `if not local_path.exists()`), then `ST_Read('/vsizip/<local_path>/<shp_inside_zip>')`. The local cache also amortizes — a 58MB Census tract zip downloads once and re-runs are instant.

[`pygris`](https://github.com/walkerke/pygris) is the alternative when you're already working in geo-Python. Two-line fetch, reads naturally if `geopandas` is already in your stack. It carries ~50MB of transitive geo dependencies (geopandas, fiona, shapely, rtree), so it's a real cost for a scaffold whose other tools are Dagster + DuckDB + pandas. Reach for it when the dependency is already there, not as the default.

## Aggregations live in DuckDB, not pandas

The aggregation pattern: GROUP BY GEOID against the geocoded parquet, return a small frame.

```sql
SELECT
  geocoded_tract_geoid AS tract_geoid,
  COUNT(DISTINCT stop_id) AS stop_count,
  COUNT(*)               AS person_count,
  any_value(geocoded_total_pop) AS total_pop
FROM read_parquet('warehouse/geocoded_stops/*.parquet')
WHERE geocoded_tract_geoid IS NOT NULL
  AND geocoded_acs_geography IN ('block_group', 'tract')
GROUP BY 1
```

(Both `stop_count` and `person_count` because the row vs the unit are different things worth counting — see doc 01 on query identity vs place identity for the principle, and the scan-flagged grain follow-up in the Track A interview for how the skill asks about it.)

Polygons join to the result at the export step, not as part of the analytical query. Load polygons once into a GeoJSON or PMTiles file with the GEOID as a feature property; let the map paint the choropleth client-side via the aggregate data. The polygon file ships separately from the aggregate file; the join happens at render time, not at materialize time.

## County scope is free

Census GEOIDs are hierarchical: state (2) + county (3) + tract (6) + block group (1). A county filter is a string prefix match:

```sql
WHERE tract_geoid LIKE '06073%'   -- San Diego County
```

No polygon intersection. No spatial index. Just a prefix scan DuckDB does in milliseconds. The county filter is free because it piggybacks on the GEOID schema — the analysis stays at the GEOID layer; geometry only enters because we want to render.

The same logic applies at the **polygon download** step. When the dataset is city- or county-scoped, filter `ST_Read(...)` on `STATEFP` + `COUNTYFP` rather than loading every US tract:

```sql
SELECT GEOID AS tract_geoid, ST_AsWKB(geom) AS geom_wkb
FROM ST_Read('cb_2023_us_tract_500k.shp')
WHERE STATEFP = '17' AND COUNTYFP = '031'   -- Cook County, IL
```

The US tract file is ~80k polygons; Cook County is ~1,300. Filtering at fetch time saves disk, materialization time, and downstream JOIN work without changing the analytical answer. Common state + county FIPS pairs: Chicago = `17`/`031`, San Diego = `06`/`073`, Manhattan = `36`/`061`, DC = `11`/`001`. For state-wide datasets, filter on `STATEFP` only. The full FIPS catalog lives at [Census's reference tables](https://www.census.gov/library/reference/code-lists/ansi.html).

## ZIP / ZCTA — a fallback, not a default

Address-keyed upstreams should default to tract. The user paid Geocodio for a precise GEOID; rolling up to ZIP throws that precision away. ZIP/ZCTA belongs only when a downstream join target is ZIP-keyed, the upstream is already ZIP-keyed and the scaffold is enriching, or there's a hard reason. Interview 04a names the steering rule; this section covers the mechanics for when ZIP *is* the answer.

When the rollup key is ZIP, project `geocoded_zip` from the forward response's `address_components.postal_code` (no append needed — it ships on every forward match). **Note the v2 rename:** this key was `address_components.zip` in v1.x and became `postal_code` in v2 (likewise `state`→`state_province`); the skill pins v2, so use the v2 names. The `census` append carries `full_fips` (15-digit block GEOID; slice `[:11]` for tract) and FIPS components — **it does NOT carry a ZCTA**. ZIP → ZCTA is a downstream join against a [Census ZIP→ZCTA crosswalk](https://www.census.gov/programs-surveys/geography/technical-documentation/records-layout/zip-code-tabulation-areas-zcta-record-layout.html), not a Geocodio field. USPS ZIPs approximate ZCTAs but aren't identical; the scaffold leaves a comment when ZCTA is picked.

## Code shape

```python
from dagster import asset
from upath import UPath

CARTOGRAPHY_VINTAGE = 2023   # must match Geocodio's census_year
CARTOGRAPHY_URL = (
    f"https://www2.census.gov/geo/tiger/GENZ{CARTOGRAPHY_VINTAGE}/shp/"
    f"cb_{CARTOGRAPHY_VINTAGE}_us_tract_500k.zip"
)


@asset
def tract_polygons(context) -> UPath:
    """Download + unpack the Census Cartographic Boundary shapefile
    once; return the path to the .shp file."""
    ...


@asset(deps=["tract_polygons", "stops_per_tract"])
def tract_choropleth(context, duckdb: DuckDBResource) -> UPath:
    """Join the aggregate to the polygons at export, write GeoJSON
    (or PMTiles via tippecanoe). DuckDB spatial reads the .shp:
    `INSTALL spatial; LOAD spatial; SELECT * FROM ST_Read(<path>)`.
    Polygons ship with both stop_count and person_count as feature
    properties; the map paints client-side."""
    ...
```

When you write GeoJSON through DuckDB's GDAL driver (`TO '<out>.geojson' (FORMAT GDAL, DRIVER 'GeoJSON')`), **select a real `GEOMETRY` column** (`ST_GeomFromWKB(geom_wkb) AS geom`, or the `geom` straight off `ST_Read`) and let the driver serialize it. Do **not** wrap it in `ST_AsGeoJSON(...) AS geometry` — that hands GDAL a text column, which it writes as an ordinary property, leaving every Feature with null top-level geometry (renderers and tippecanoe both reject the file). See the concrete `tract_choropleth` body in `templates-prose/shared.md`'s cartography section.

Local-default; remote (S3, GCS) is a one-line resource swap, not a re-architecting.
