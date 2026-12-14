# Asset checks

Every geocoding pipeline needs the five basic checks below. They're a starting set, not the full set: the domain-specific checks — Cook County rows actually land in Cook County, no stop ID appears in three different tracts, school district matches your enrollment file — come from your data's domain knowledge and ride alongside. Run them as `asset_check`s on the geocoded asset, materialize them with the asset, and treat a check failure the same way you'd treat a build failure.

## What we measure, and why

Real data has missing values at every layer. The principle threaded through the five checks below: **preserve the row count, surface the rate, never silently drop**. Three categories of missing, each with its own handling:

1. **Missing geocode input** — NULL coordinates on anonymized rows (reverse), NULL or blank addresses (forward). The API can't be called. The `geocoded` asset filters these at the SQL boundary before the API call and LEFT JOINs them back to the upstream so they survive in `geocoded.parquet` with NULL `geocoded_*` columns. The row count is preserved; downstream consumers that expect N rows get N rows. (Doctrine in [`templates-prose/shared.md`](../interview/track_a/templates-prose/shared.md), the `geocoded` asset section.)
2. **Missing geocode output** — Geocodio returned zero results, or accuracy below floor. The API was called, no usable answer. Measured by `unmatched_rate_check` and `accuracy_floor_check` below.
3. **Missing append data** — ACS values suppressed on low-population tracts (military bases, prisons), census append empty for non-US addresses, etc. The geocode worked, the enrichment didn't. Measured by `append_fields_schema_check` (with per-column null tolerance for the vendor warts).

Chicago crime anonymizes ~1% of coordinates; San Diego RIPA has ~20% blank addresses; the Census Bureau suppresses a few percent of ACS values on small tracts. The checks below are calibrated to expect *some* missingness in each category — the failure mode is sudden departures from the baseline rate, not the presence of any missingness at all. See [[anticipate-scale]] for the broader principle.

## The five checks

1. **Accuracy floor.** Too many rows below a Geocodio accuracy threshold (default 0.8) — the geocoder isn't confident, and you'd see it on the map as scattered fallbacks.
2. **Unmatched rate.** Too many rows with no match at all (`accuracy_type == 'unmatched'`). Distinct from the floor check — these aren't low-confidence matches, they're zero-matches. Catches schema drift in the input (a renamed column, a CSV that lost its header row).
3. **Append-field schema.** Every required `geocoded_<field>` column is present and non-null on resolved rows, with per-column null-tolerance for vendor warts. The ACS appends in particular return null on tracts the Census Bureau suppressed (low population, military bases, prisons) — tolerable at a few percent, not at thirty. ACS *numeric* values also arrive raw with Census jam-values intact (`-666666666` = unavailable): non-null, so a plain null-count misses them, but semantically null and poison to any mean/median. Count negatives/sentinels alongside nulls on numeric ACS columns, not just `IS NULL`.
4. **Place-fallback rate.** Too many rows resolved to a city/place centroid (`accuracy_type = 'place'`) because the input had no block or street. **This is a distinct check, not a sub-clause of the accuracy floor** — and the distinction is load-bearing: a `place` match often scores *above* the floor, so the accuracy check waves it through. The SD RIPA full run measured **18.2% `place` against only 7.0% below 0.8** — most city-centroid rows clear 0.8 and the floor check never sees them. They match (so `unmatched_rate` is clean too), pile up on the same point on a map, and their tract assignment is meaningless. The blank-component composed-address case lands here, which is why it gets its own number.
5. **Expected behavior.** Known-answer regression rows plus named invariants. The escape hatch for the failure mode where Geocodio is confidently wrong on a row you've already verified by hand. Invariants are SQL boolean expressions: `geocoded_state = 'IL' OR upstream_city != 'Chicago'`, that kind of thing.

## Run as SQL against the parquet output

Each check is an `@asset_check` whose body opens DuckDB, runs one `SELECT` against `read_parquet(<asset path>)`, and returns the result. No `pd.read_parquet` of the asset's output, no pandas aggregation.

The reason is the same one that drives the analytical-surface rule (doc 07): the asset just wrote a parquet that DuckDB can read with pruning, pushdown, and parallel scan. Loading the whole parquet into a pandas frame to do `df["geocoded_accuracy"].mean()` is the wrong shape — it allocates the full asset to compute a single scalar.

The SQL form is also more honest about what the check is doing. `SELECT 100.0 * AVG(geocoded_accuracy < 0.8) FROM read_parquet(...)` reads like the question.

## Why factories, not inline asset_checks

Each check is a factory: `accuracy_floor_check(asset, *, floor=0.8, max_below_pct=5.0)` returns the `AssetChecksDefinition` configured for that asset.

The factory shape matters because the same check parameterizes differently per dataset. RIPA's accuracy floor is 0.8 (street-level matches expected); a postal-address dataset might tolerate 0.6 (city-level often fine). A user-attached email list might run unmatched-rate at 30% (most subscribers gave junk addresses; you're not surprised). Hard-coding the thresholds in an inline `@asset_check` decorator means every dataset rewrites the body.

The asset composes the checks at construction time, passing the relevant thresholds:

```python
checks = [
    accuracy_floor_check(geocoded, floor=0.8, max_below_pct=5.0),
    unmatched_rate_check(geocoded, max_unmatched_pct=2.0),
    place_fallback_rate_check(geocoded, max_place_pct=5.0),
    append_fields_schema_check(geocoded, required_columns=APPEND_COLS),
    expected_behavior_check(geocoded, known_answers_csv="checks/ripa_known.csv"),
]
```

## Code shape

```python
# checks.py header — DuckDBResource is in dagster_duckdb, NOT dagster.
from dagster import AssetCheckResult, asset_check
from dagster_duckdb import DuckDBResource

def accuracy_floor_check(asset, *, floor: float = 0.8, max_below_pct: float = 5.0):
    # No partitions_def — checks run UNPARTITIONED over the whole asset surface
    # (see the path helper below). Passing partitions_def to an AssetCheckSpec
    # is a not-for-production Dagster preview API; don't.
    @asset_check(asset=asset, name="accuracy_floor")
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        with duckdb.get_connection() as con:
            (below_pct,) = con.execute(f"""
                SELECT 100.0 * AVG((geocoded_accuracy < {floor})::DOUBLE)
                FROM read_parquet('{path}')
            """).fetchone()
        return AssetCheckResult(
            passed=below_pct <= max_below_pct,
            metadata={
                "floor": floor,
                "max_below_pct": max_below_pct,
                "observed_below_pct": round(below_pct or 0.0, 2),
            },
        )

    return _check
```

`unmatched_rate_check` and `place_fallback_rate_check` are the same single-ratio shape (swap the `WHERE`/`AVG` predicate — `accuracy_type = 'unmatched'`, `accuracy_type = 'place'`); `append_fields_schema_check` and `expected_behavior_check` vary the SQL. The SQL is the variable; everything else is bookkeeping.

**Checks run unpartitioned — they validate the whole asset surface in one pass.** Don't pass `partitions_def` to the check (it's a not-for-production Dagster preview API that warns on every run). Instead, `_materialization_path_for` globs the asset's partition directory when the asset is partitioned, and reads the single file when it isn't:

```python
def _materialization_path_for(asset) -> str:
    name = asset.key.to_user_string()
    if getattr(asset, "partitions_def", None) is not None:
        return warehouse_path(WAREHOUSE_BASE, name, "*.parquet")   # <base>/<asset>/*.parquet
    return warehouse_path(WAREHOUSE_BASE, f"{name}.parquet")
```

The trade-off is real: one aggregate number across all partitions instead of a per-partition result, so a failure tells you the surface is off, not which year. That's the right default for code that may run in production; opt back into per-partition checks (and eat the preview warning) only if you need the granularity. (`warehouse_path` is the UPath-division path composer — never f-string a remote path; see `templates-prose/shared.md`.)

## When you have authoritative coordinates: cross-validate

The five checks above are statistical self-assessment — they trust the geocoder's own accuracy score and match status. That trust has a blind spot: **a geocode can be fully disambiguated on input, score above the floor, match cleanly, and still be catastrophically wrong.** A 2026 live-test geocoded `400 ALDEN PLACE, Bronx, NY 10457` — correct street, correct borough, correct ZIP, nothing ambiguous — and Geocodio returned a point 51 km north in Westchester at 0.84 accuracy. The accuracy-floor check passed it (0.84 > 0.8). The unmatched check passed it (it matched). Expected-behavior would catch it only if you'd hand-verified that exact row. At 75k rows, you didn't.

The accuracy score is the geocoder grading its own work, so no check that reads only the geocoder's output can catch the geocoder being confidently wrong. You need an **independent** source.

When the upstream already carries its own coordinates — and lots of civic data does (NYC 311 ships `Latitude`/`Longitude`, many permit and incident datasets ship pre-geocoded points) — diff your geocodes against them. A haversine distance column plus a distribution is enough to surface the tail:

```python
SELECT *,
    2 * 6371000 * ASIN(SQRT(
        POWER(SIN(RADIANS(geocoded_lat - source_lat) / 2), 2)
      + COS(RADIANS(source_lat)) * COS(RADIANS(geocoded_lat))
      * POWER(SIN(RADIANS(geocoded_lon - source_lon) / 2), 2)
    )) AS distance_m
FROM read_parquet('<geocoded path>')
WHERE source_lat IS NOT NULL AND geocoded_lat IS NOT NULL
```

p50 and p90 tell you the typical agreement (the live-test run: 22 m and 83 m — tight); the p99 and the count over some threshold (1 km, 5 km) expose the high-confidence-wrong tail (3% of rows landed >1 km off). Materialize it as a `comparison` asset when a second coordinate source exists, or wire it as a fifth `distance_outlier_check` that fails when the over-threshold share exceeds a bound. This is conditional doctrine — it only applies when you have authoritative coordinates to diff against.

**Cross-validation detects disagreement; it does not tell you which source is right.** The authoritative coordinates are rarely ground truth — they're usually themselves geocoded (sometimes with a geocoder with inferior performance or simply different behavior than Geocodio or other geocoders), or institutionally coded, and they carry their own systematic errors. A distance outlier means "one of these two points is wrong, go look," not "the geocode is wrong." Nothing automated picks the winner for that tail; resolution is inspection — human, or a deliberate machine pass — not another layer of automated trust. The pipeline's job is to surface the candidates and make them cheap to inspect, not to adjudicate.

Two failure modes from Chicago crime data make the point:

- **Out-of-jurisdiction points.** A coordinate that falls outside the boundary polygon you already fetch for cartography — caught with a single-source point-in-jurisdiction check, no second source needed. But *outside is not wrong.* In crime data, police from a municipality may chase someone into another municipality, or respond outside their normal jurisdiction for some reason. A generalized boundary clips real coastline; a houseboat or an event genuinely on the water sits offshore by design; a boundary-vintage mismatch shifts the edges; and a field-captured GPS fix offshore may be the truest point in the record, not the worst. The check needs a tolerance buffer to suppress near-shore noise, and even then it surfaces a candidate list for a person — it does not get to call a point an error. It can't see where the coordinate came from, and provenance is what decides.
- **Placeholder addressing.** Records administratively coded to a facility and addressed there — a transit station, a precinct, a hospital — when the event was somewhere else nearby. The address is a coding convention, not where the thing happened. The geocode can be perfectly faithful to the address and still wrong for the event — and the authoritative coordinate may *agree*, because it was coded to the same facility. Agreement doesn't save you; no coordinate math catches this. Only knowing your dataset's coding conventions does — the domain knowledge the five checks can't encode and you have to bring yourself.

## Cross-field consistency: the record is its own witness

The checks above compare the coordinate to the geocoder's confidence, to a second coordinate source, or to a boundary. In practice often the most productive comparison is against the *rest of the record*. A row usually makes several independent claims about where it is — a named jurisdiction, a location type, a district, a facility name — and those categorical fields don't have to agree with the coordinate. When they don't, the record contradicts itself, and the contradiction is worth surfacing.

This is the check that comes closest to telling you *which* field is wrong, because several agreeing fields outweigh a lone outlier coordinate. But "closest" is not "certain," and this is the most human-contextual check in the set: whether two fields genuinely contradict each other is domain knowledge, and asserting a contradiction that isn't real just invents false flags. A point on open water doesn't contradict a record about a boat; "outside the city" doesn't contradict a houseboat at the line. The skill can't supply these judgments — only you, who know what your fields mean, can. Don't let the pipeline (or a model writing it) guess what's impossible; it will be confidently wrong.

So the skill supplies the *mechanism* and you supply the *assertions*. `expected_behavior_check` takes SQL booleans that must hold for every row:

- **Containment:** `upstream_city != 'Chicago' OR ST_Within(pt, chicago_boundary)` — a Chicago-labeled record's point should fall in Chicago.
- **Jurisdiction agreement:** `geocoded_state = 'IL' OR upstream_state != 'IL'` — the geocoded state should match the stated one.

The boundary in that containment invariant isn't a literal — it's the jurisdiction polygon you already fetch for cartography, dissolved to one shape. DuckDB does it inline: `ST_Union_Agg(ST_GeomFromWKB(geom_wkb))` over the scoped `tract_polygons` parquet collapses the tracts into the city/county outline. Buffer it by a tripwire's worth of slack so you don't flag points that sit just outside the *generalized* boundary line:

```sql
-- impossible-location check: every point should fall in the jurisdiction
ST_Within(
    ST_Point(geocoded_lon, geocoded_lat),
    (SELECT ST_Buffer(ST_Union_Agg(ST_GeomFromWKB(geom_wkb)), 250.0 / 111320.0)
     FROM read_parquet('warehouse/tract_polygons.parquet'))   -- ~250m as degrees
)
```

This is the single-source check from the cross-validation section above — only the geocode and a boundary you already have, no second coordinate source. It rides on `expected_behavior_check` rather than its own factory; the one addition is `INSTALL spatial; LOAD spatial;` at the top of the check body (already loaded when polygons are on). EPSG:4326 distances are degrees, not meters, so the `250/111320` conversion is rough — fine for a tripwire, reproject only if you need precise edges. Unlike the `upstream_city`-guarded invariant above, this one is unconditional: it asks every point, not just labeled ones. And it stays a candidate-surfacer — a generalized boundary clips real coastline and a point genuinely on the water is outside by design (see "outside is not wrong" above).

You write these because you know your data; the factory just runs them. Reframe from the five-checks list above: invariants aren't only an escape hatch for rows you've hand-verified. Run across every row, they're how you find funky data at scale — by asserting the record can't contradict itself and reading what falls out. A violation is still a candidate, not a verdict: it tells you two fields disagree, and your knowledge of the data — not the check — decides which one to trust.
