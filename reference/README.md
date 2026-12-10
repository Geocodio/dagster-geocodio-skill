# sd_ripa_geocode — Geocodio + Dagster pipeline

> Geocode San Diego RIPA (Racial & Identity Profiling Act) traffic-stop records, append Census tract + ACS demographics/economics + political districts, and aggregate stops per geography with choropleths. Occasional re-runs; ~5k rows in the sample, low-millions at full size.

This project was scaffolded by the [`dagster-geocodio`](https://github.com/Geocodio/dagster-geocodio-skill) Claude Code skill. It geocodes addresses through Geocodio, caches responses to keep re-runs free, materializes a parquet warehouse, and surfaces analytical assets on top.

## Run it

```
cp .env.example .env       # add your GEOCODIO_API_KEY
uv sync --extra dev        # install deps (including dev for testing)
uv run pytest              # smoke test (records a VCR cassette on first run)
uv run dagster dev         # boot Dagster; visit the URL it prints
```

The smoke test hits Geocodio on first run and replays from cassette afterwards. The cassette redacts your API key.

## Warehouse — local by default, remote by override

`WAREHOUSE_BASE` defaults to `./warehouse` (see `src/sd_ripa_geocode/paths.py`), so a fresh clone materializes with no cloud account and no credentials. Point it at object storage with the env var:

```
WAREHOUSE_BASE=s3://your-bucket-name uv run dagster dev
```

AWS credentials are read from your ambient environment (no keys are hardcoded). The `s3fs` dependency backs `UPath`'s `s3://` scheme; DuckDB reads/writes remote parquet via its `httpfs` extension, which the asset bodies bootstrap with `INSTALL httpfs; LOAD httpfs;` when the path is remote. `gs://` and `az://` work the same way once `gcsfs` / `adlfs` are installed. The remote path isn't theoretical — the full pipeline was materialized end to end against a us-east-1 S3 bucket (ticket 88).

## What's in here

- `src/sd_ripa_geocode/` — the pipeline.
  - `assets.py` — `raw_addresses` → `normalized_addresses` → `geocoded` (all year-partitioned) plus unpartitioned analytical assets and the unpartitioned `quarantined_stops` asset.
  - `normalize.py` + `hashing.py` — query normalization + the SHA-256 cache key.
  - `resources.py` — `GeocodioResource` (wraps Geocodio's official `geocodio-library-python`).
  - `cache/` — the `GeocodingCache` protocol + the SQLite backend.
  - `storage.py` — `ParquetIOManager` (path-in / path-out — the asset opens DuckDB, not the IOManager).
  - `checks.py` — four canonical asset checks, each a SQL query against the asset's parquet.
  - `cartography.py` — tract polygon fetch + choropleth (state-leg polygons are stubs; see below).
  - `definitions.py` — the `Definitions(...)` constructor wiring it all together.
- `tests/` — `pytest` smoke test + VCR cassette dir.
- `data/sample.csv` — a 10-row slice of the San Diego RIPA stops CSV (offline test fixture): four rows in partition `2024` (the smoke target, exercising the geocoding path), two `2023`, one `2025`, and three corrupt `0023` rows (exercising the quarantine path).
- `warehouse/` — local fallback parquet output. Git-ignored.
- `cache/` — geocoding response cache. Git-ignored.

## Data warts (surfaced by the 01a sample scan)

Two warts fell out of scanning the 5,000-row sample. Both are handled deliberately, not silently:

1. **No column is unique per row.** `UID` and `ID` are each only 4,872-distinct over 5,000 rows; `PID` is a within-stop person index (just 12 distinct values, mostly `1`). The unique grain is the **pair** `(ID, PID)`. The pipeline synthesizes a stable composite join key `stop_person_key = ID || '-' || PID` in `raw_addresses` and joins on it end-to-end. The skill's templates assume a single unique `<id_column>`; the composite is an improvisation — see the scaffold report.
2. **Corrupted year stratum in `STOPDATE`, quarantined.** 1,000 of 5,000 rows carry the year `0023` (alongside a separate, real `2023` — and `2024`/`2025`/`2026`, each exactly 1,000 rows). The pipeline is **year-partitioned** on the first four chars of `STOPDATE`, with a `StaticPartitionsDefinition` of the *valid* years only (`2023`–`2026`, in `VALID_YEARS` in `paths.py`). Because the partition keys ARE the allow-list, a `0023` row has no partition to land in and can never enter the geocoding or per-year aggregation path. Those rows aren't dropped silently: the unpartitioned **`quarantined_stops`** asset reads the whole CSV, captures every row whose derived year is *not* in `VALID_YEARS` (the exact complement of what the partitioned `raw_addresses` ingests), writes them to `quarantine.parquet`, and logs the count. The **`quarantine_surfaced`** asset check reports the quarantined row count and the offending year set as check metadata — it always passes (quarantine is expected, not a build break), but the operator sees the set-aside rows in the Dagster UI. One DuckDB wart worth knowing: the CSV sniffer parses `0023-12-21` as a *valid* DATE (year 23 AD), so the year derivation casts `STOPDATE` to VARCHAR before slicing — `SUBSTR(CAST(STOPDATE AS VARCHAR), 1, 4)` — which preserves the zero-padded `0023`. To re-admit `0023` as a real year, add it to `VALID_YEARS`; to treat it as `2023`, rewrite the derivation expression. Both are one-line edits.

A third observation: ~14% of rows have a blank `BLOCK` and ~16.5% a blank `STREET`, but because the address is composed from `BLOCK + STREET + CITYNAME` via `CONCAT_WS`, almost no row composes to a *fully* empty address (every row has at least `CITYNAME`). Many addresses are therefore city-only or block-only and will geocode at low accuracy — the `unmatched_rate`/`accuracy_floor` checks are tuned with that in mind.

**Grain (RIPA is one row per person, not per stop):** the analytical assets emit BOTH `stop_count = COUNT(DISTINCT ID)` and `person_count = COUNT(*)`. Pick the one your question needs.

## How the cache works

The cache is a Resource (not an IOManager). The asset orchestrates `cache.get_many → API → cache.put_many` explicitly. Each batch is written to the cache as it returns, so a batch that fails later can't discard the ones already paid for. Add-only by default — the first response for a normalized query wins. Re-running the pipeline against the same input is free.

See [`concepts/03-cache-policy.md`](https://github.com/Geocodio/dagster-geocodio-skill/blob/main/skills/dagster-geocodio/concepts/03-cache-policy.md) for the full pattern.

## Maps

The `tract_choropleth` asset exports GeoJSON, and additionally writes PMTiles vector tiles when the [`tippecanoe`](https://github.com/felt/tippecanoe) binary is on your `PATH`. `tippecanoe` is an external system dependency, **not** a Python package — `uv sync` won't install it. Without it the pipeline still runs and logs a note.

**State-legislative-district polygons are stubs.** The CA Assembly (lower) and CA Senate (upper) polygon assets raise `NotImplementedError`. State-leg appends carry no Census GEOID — the analytical assets key on the OCD division id (`*_ocd_id`), which has no matching join column in the Census SLDL/SLDU cartographic shapefiles (those key on `GEOID = STATEFP + SLDLST/SLDUST`). You need an `ocd_id → SLDLST` crosswalk to wire the choropleth join, and the skill's templates don't ship one. Wire your polygon source + crosswalk in `cartography.py`, then uncomment the two assets in `definitions.py`. The tract choropleth has a clean GEOID join and is fully wired.

The cartography vintage is pinned to `2023` (`CENSUS_VINTAGE` in `paths.py`) to match the `census2023` geocoding append — bumping one without the other silently breaks the GEOID-to-polygon join.

## Looking ahead — the `dg` migration

Dagster is migrating both the CLI (`dagster dev` → `dg dev`) and the asset-declaration shape (`dg.components` YAML replacing the `Definitions(...)` constructor). The scaffold stays on the older shape because `dg.components` was emitting deprecation warnings during this skill's development. Re-run the skill once its components-layout sibling ships if you want the new shape.

## What this skill scaffolded

- **Goal:** Geocode San Diego RIPA stops, append Census/ACS/political geographies, aggregate per geography with choropleths.
- **Layout:** Definitions (the `Definitions(...)` constructor).
- **Partition axis:** Year (`StaticPartitionsDefinition(["2023","2024","2025","2026"]`), derived from `STOPDATE`). Corrupt `0023` rows are quarantined, not partitioned — see Data warts #2.
- **Endpoint / appends:** forward; `census2023`, `acs-demographics`, `acs-economics`, `cd`, `stateleg`.
- **Cartography:** Yes — tract choropleth (wired) + state-leg polygons (stubs).
- **Warehouse:** Local `./warehouse` by default; S3 via `WAREHOUSE_BASE` (exercised against a us-east-1 bucket). **Cache:** SQLite, local.
- **Data source:** local-file CSV (San Diego RIPA stops sample).
