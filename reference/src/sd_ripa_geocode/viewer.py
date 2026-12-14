"""Viewer layer — local ``web/`` artifacts that feed ``reference/web/index.html``.

NOT part of the template-faithful scaffold. The skill produces the pipeline
spine (ingest -> normalize -> geocoded -> checks -> aggregations + the tract
choropleth); this module is the demo viewer the blog post links to. These
assets READ the warehouse parquet (local or S3) and WRITE pmtiles + JSON
sidecars into ``reference/web/`` — the dir ``preview.py`` serves locally and a
sibling SST app syncs to ripa.recoveredfactory.net.

Two layers only: the geocoded points (the primary visual) and the tract
overlay. The state-legislative overlays were dropped in the ticket-87
promotion — their OCD-id -> Census-GEOID crosswalk is the complexity the
scaffold deliberately sheds, and the analytical assets carry the same gap
(cartography.py's stateleg polygon stubs).

Every aggregation reads the geocoded parquet glob via DuckDB — column pruning
keeps the scans tight, and Python only lands the small per-feature / per-row
payload before serializing. The geocoded asset carries the raw RIPA columns
through (raw_addresses' ``* EXCLUDE (ID, PID)`` passthrough), so the address
shape, agency, stop-type, and cfs cuts all read off the one glob.
"""

import json
import math
import shutil
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path

from dagster import MaterializeResult, MetadataValue, RetryPolicy, asset
from dagster_duckdb import DuckDBResource

from sd_ripa_geocode.duckio import ensure_remote_io, warehouse_path
from sd_ripa_geocode.paths import WAREHOUSE_BASE

# reference/web/ — viewer.py is src/sd_ripa_geocode/viewer.py, so up three.
WEB_DIR = Path(__file__).resolve().parent.parent.parent / "web"

_GEOCODED_GLOB = warehouse_path(WAREHOUSE_BASE, "geocoded", "*.parquet")
_TRACT_POLYGONS = warehouse_path(WAREHOUSE_BASE, "tract_polygons.parquet")
_ADDRESSES_BY_STABLE_KEY = warehouse_path(WAREHOUSE_BASE, "addresses_by_stable_key.parquet")

# DuckDB's parallel scan of httpfs-read parquet intermittently throws an
# internal "Information loss on integer cast" during aggregation — non-
# deterministic (the value differs run to run), surfacing only on the S3
# warehouse path, never on a local warehouse. A retry clears it. This guards
# the S3 demo; local-warehouse users never load httpfs.
_RETRY = RetryPolicy(max_retries=3)

# STOPDATE is "2024-05-01"; the stop year is its first four chars. Same
# derivation the ingest/quarantine split keys off (_YEAR_EXPR in assets.py).
_YEAR_SQL = "SUBSTR(CAST(STOPDATE AS VARCHAR), 1, 4)"


def _remote() -> bool:
    return str(WAREHOUSE_BASE).startswith(("s3://", "gs://", "az://"))


@contextmanager
def _connect(duckdb: DuckDBResource):
    """A connection wired for the warehouse — remote auth when WAREHOUSE_BASE
    is S3/GCS/Azure, plain otherwise. get_connection() is itself a context
    manager, so enter it here and yield the live connection."""
    with duckdb.get_connection() as con:
        if _remote():
            ensure_remote_io(con)
        yield con


def _has_tippecanoe(context) -> bool:
    if shutil.which("tippecanoe"):
        return True
    context.log.warning(
        "tippecanoe not on PATH; skipped PMTiles. Install it "
        "(https://github.com/felt/tippecanoe) and re-materialize to feed the "
        "map layer; the JSON sidecars still wrote."
    )
    return False


def _scaled_cluster_distance(feature_count: int) -> int:
    """tippecanoe --cluster-distance scaled to input size.

    Baseline 8px at ~5,000 points (the sample). Log scaling keeps the visible
    cluster count roughly constant as the dataset grows without pinning every
    large set to the 36px cap (sqrt blew past it at ~30k points). Each row
    emits twice (year + stops_all), so halve the doubled feature count.
    """
    n = max(1, feature_count // 2)
    distance = round(8 * math.log10(max(n, 5000) / 500))
    return max(8, min(36, distance))


# ---------------------------------------------------------------------------
# Points — the primary visual. One Feature per geocoded row, routed into a
# per-year tippecanoe layer plus a combined ``stops_all`` layer the viewer
# flips between. Maplibre clusters at low zoom to keep the browser tractable.
# ---------------------------------------------------------------------------
@asset(deps=["geocoded"], group_name="viewer", retry_policy=_RETRY)
def stops_geocoded_points(context, duckdb: DuckDBResource) -> MaterializeResult:
    """All geocoded stops as a clustered point PMTiles layer.

    Drops unmatched rows (no lat/lon) and ``place``-accuracy rows whose
    coordinates are city-centroid fallbacks (they pile up on one point and
    their tract assignment is meaningless). DuckDB does the filter + column
    projection across every partition in one pass; Python only builds the
    GeoJSON features.
    """
    with _connect(duckdb) as con:
        rows_in, with_loc, after_place = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE geocoded_lat IS NOT NULL AND geocoded_lon IS NOT NULL),
                COUNT(*) FILTER (
                    WHERE geocoded_lat IS NOT NULL AND geocoded_lon IS NOT NULL
                      AND COALESCE(geocoded_accuracy_type, '') <> 'place'
                )
            FROM read_parquet('{_GEOCODED_GLOB}', union_by_name=true)
            """
        ).fetchone()
        rows = con.execute(
            f"""
            SELECT
                {_YEAR_SQL}             AS year,
                geocoded_accuracy_type,
                CAST(address AS VARCHAR)             AS address,
                CAST(STOPTYPE AS VARCHAR)            AS stoptype,
                CAST(STOPINRESPONSETOCFS AS VARCHAR) AS cfs,
                CAST(BEATNAME AS VARCHAR)            AS beatname,
                geocoded_tract_geoid,
                geocoded_lon,
                geocoded_lat
            FROM read_parquet('{_GEOCODED_GLOB}', union_by_name=true)
            WHERE geocoded_lat IS NOT NULL AND geocoded_lon IS NOT NULL
              AND COALESCE(geocoded_accuracy_type, '') <> 'place'
            """
        ).fetchall()

    features: list[dict] = []
    for year, acc, address, stoptype, cfs, beat, tract_geoid, lon, lat in rows:
        props = {"year": year, "accuracy_type": acc}
        # Block-level RIPA address (hundred-block, not a real street number);
        # the viewer prefixes "~" to signal approximation. Carrying it on the
        # feature avoids a roundtrip to the cache for tooltips.
        if isinstance(address, str) and address.strip():
            props["address"] = address
        if isinstance(stoptype, str) and stoptype.strip():
            props["stoptype"] = stoptype
        if isinstance(cfs, str) and cfs.strip():
            props["cfs"] = cfs  # "0" officer-initiated / "1" call-for-service
        if isinstance(beat, str) and beat.strip():
            props["beat"] = beat
        if isinstance(tract_geoid, str) and tract_geoid:
            props["tract_geoid"] = tract_geoid
        geometry = {"type": "Point", "coordinates": [float(lon), float(lat)]}
        # tippecanoe's per-feature layer routing sits at the Feature TOP level,
        # never inside properties (there it stamps a literal string and routes
        # everything to the default layer). Emit each row on its year layer and
        # on a combined stops_all layer so the all-time view clusters honestly.
        if year:
            features.append(
                {"type": "Feature", "tippecanoe": {"layer": f"stops_{year}"},
                 "geometry": geometry, "properties": props}
            )
        features.append(
            {"type": "Feature", "tippecanoe": {"layer": "stops_all"},
             "geometry": geometry, "properties": props}
        )

    WEB_DIR.mkdir(parents=True, exist_ok=True)
    dest = WEB_DIR / "stops_geocoded_points.pmtiles"
    cluster_distance = _scaled_cluster_distance(len(features))
    tippecanoe_log = "skipped (tippecanoe not installed)"
    if _has_tippecanoe(context):
        with tempfile.NamedTemporaryFile("w", suffix=".geojson", delete=False) as tmp:
            json.dump({"type": "FeatureCollection", "features": features}, tmp)
            geojson_path = tmp.name
        # -r1 disables rate-based dropping (it was thinning 7,995 of 8,000
        # features before the clusterer ran); clustering is the only size
        # control. --cluster-maxzoom=15 keeps dense blocks coalesced while
        # solitary stops stay solo.
        proc = subprocess.run(
            ["tippecanoe", "--maximum-zoom=15", "-r1",
             f"--cluster-distance={cluster_distance}", "--cluster-maxzoom=15",
             "--cluster-densest-as-needed", "-f", "-o", str(dest), geojson_path],
            capture_output=True, text=True, check=True,
        )
        tippecanoe_log = proc.stderr.strip()
        Path(geojson_path).unlink(missing_ok=True)
        context.log.info(tippecanoe_log)

    return MaterializeResult(
        metadata={
            "rows_in": int(rows_in),
            "rows_with_location": int(with_loc),
            "rows_dropped_place_accuracy": int(with_loc - after_place),
            "rows_plotted": int(after_place),
            "features_written": len(features),
            "cluster_distance_px": cluster_distance,
            "pmtiles": MetadataValue.path(str(dest)),
            "tippecanoe_log": MetadataValue.md(f"```\n{tippecanoe_log}\n```"),
        }
    )


# ---------------------------------------------------------------------------
# Tract overlay — San Diego tract polygons as a static PMTiles layer keyed by
# tract_geoid. No joined counts in the tiles; the viewer paints stop counts
# client-side via setFeatureState, reading the stops_by_tract sidecar below.
# ---------------------------------------------------------------------------
@asset(deps=["tract_polygons"], group_name="viewer", retry_policy=_RETRY)
def tract_overlay(context, duckdb: DuckDBResource) -> MaterializeResult:
    """tract_polygons -> GeoJSON (DuckDB GDAL export) -> tippecanoe PMTiles."""
    WEB_DIR.mkdir(parents=True, exist_ok=True)
    dest = WEB_DIR / "tract_overlay.pmtiles"
    with tempfile.NamedTemporaryFile(suffix=".geojson", delete=False) as tmp:
        geojson_path = tmp.name
    with _connect(duckdb) as con:
        con.execute("INSTALL spatial; LOAD spatial;")
        # Pass GDAL a real GEOMETRY column (ST_GeomFromWKB), never
        # ST_AsGeoJSON(...) AS geometry — that yields null top-level geometry.
        con.execute(
            f"""
            COPY (
                SELECT ST_GeomFromWKB(geom_wkb) AS geom, tract_geoid
                FROM read_parquet('{_TRACT_POLYGONS}')
            ) TO '{geojson_path}' (FORMAT GDAL, DRIVER 'GeoJSON')
            """
        )
        feature_count = con.execute(
            f"SELECT COUNT(*) FROM read_parquet('{_TRACT_POLYGONS}')"
        ).fetchone()[0]

    tippecanoe_log = "skipped (tippecanoe not installed)"
    if _has_tippecanoe(context):
        proc = subprocess.run(
            ["tippecanoe", "-zg", "--drop-densest-as-needed",
             "--projection=EPSG:4326", "-l", "tracts", "-f", "-o", str(dest),
             geojson_path],
            capture_output=True, text=True, check=True,
        )
        tippecanoe_log = proc.stderr.strip()
        context.log.info(tippecanoe_log)
    Path(geojson_path).unlink(missing_ok=True)

    return MaterializeResult(
        metadata={
            "tract_count": int(feature_count),
            "pmtiles": MetadataValue.path(str(dest)),
            "tippecanoe_log": MetadataValue.md(f"```\n{tippecanoe_log}\n```"),
        }
    )


# ---------------------------------------------------------------------------
# JSON sidecars — small files the viewer reads on demand. setFeatureState
# paints polygons client-side from these, so per-year toggling is a state
# update, not a new tile.
# ---------------------------------------------------------------------------
def _write_web_json(payload, file_name: str) -> tuple[Path, int]:
    WEB_DIR.mkdir(parents=True, exist_ok=True)
    dest = WEB_DIR / file_name
    text = json.dumps(payload)
    dest.write_text(text)
    return dest, len(text)


@asset(deps=["geocoded"], group_name="viewer", retry_policy=_RETRY)
def stops_by_tract_json(context, duckdb: DuckDBResource) -> MaterializeResult:
    """Per-(year, tract) stop counts + mean ACS pop/income for the tract table.

    Aggregated straight off the geocoded glob (not stops_per_tract, which is
    collapsed across years) so the viewer's year selector works on the tract
    overlay. tract_name and the race percentages the old viewer showed are
    absent from the lean projection — those table columns render blank.
    """
    with _connect(duckdb) as con:
        rows = con.execute(
            f"""
            SELECT
                {_YEAR_SQL}                     AS year,
                geocoded_tract_geoid            AS tract_geoid,
                COUNT(DISTINCT ID)              AS stop_count,
                -- CAST to DOUBLE before AVG: the integer accumulator path
                -- non-deterministically overflows to a negative under DuckDB's
                -- parallel scan of these httpfs-read BIGINT columns, which then
                -- fails an internal unsigned cast. Float accumulation is safe.
                ROUND(AVG(CAST(geocoded_total_pop AS DOUBLE)))     AS total_pop,
                ROUND(AVG(CAST(geocoded_median_income AS DOUBLE))) AS median_household_income
            FROM read_parquet('{_GEOCODED_GLOB}', union_by_name=true)
            WHERE geocoded_tract_geoid IS NOT NULL
              AND COALESCE(geocoded_accuracy_type, '') <> 'place'
            GROUP BY 1, 2
            ORDER BY stop_count DESC
            """
        ).fetchall()
    records = [
        {"year": r[0], "tract_geoid": r[1], "stop_count": int(r[2]),
         "total_pop": None if r[3] is None else int(r[3]),
         "median_household_income": None if r[4] is None else int(r[4])}
        for r in rows
    ]
    dest, size = _write_web_json(records, "stops_by_tract.json")
    return MaterializeResult(
        metadata={"record_count": len(records), "file_size_bytes": size,
                  "path": MetadataValue.path(str(dest))}
    )


@asset(deps=["addresses_by_stable_key"], group_name="viewer", retry_policy=_RETRY)
def top_addresses_json(context, duckdb: DuckDBResource) -> MaterializeResult:
    """Top addresses by stop count for the viewer's side panel.

    Reads addresses_by_stable_key — the canonical dedup on Geocodio's
    stable_address_key — and takes the top 25. That asset already collapses
    every spelling variant to one row and drops place-fallback centroids, so
    this is just an ORDER BY / LIMIT for display. stop_count is distinct stops
    (not person-rows); variant_count shows how many raw inputs folded in.
    """
    with _connect(duckdb) as con:
        rows = con.execute(
            f"""
            SELECT formatted, lat, lon, stop_count, variant_count
            FROM read_parquet('{_ADDRESSES_BY_STABLE_KEY}')
            WHERE formatted IS NOT NULL
            ORDER BY stop_count DESC, formatted ASC
            LIMIT 25
            """
        ).fetchall()
    records = [
        {"formatted": r[0], "lat": r[1], "lon": r[2],
         "stop_count": int(r[3]), "variant_count": int(r[4])}
        for r in rows
    ]
    dest, size = _write_web_json(records, "top_addresses.json")
    return MaterializeResult(
        metadata={"record_count": len(records), "file_size_bytes": size,
                  "path": MetadataValue.path(str(dest))}
    )


@asset(deps=["geocoded"], group_name="viewer", retry_policy=_RETRY)
def pipeline_summary_json(context, duckdb: DuckDBResource) -> MaterializeResult:
    """Top-line stats for the viewer's default panel (no overlay selected).

    All cuts read the one geocoded glob, which carries both the raw RIPA
    columns and the geocoded_* projection:

      - rows per year, total geocoded
      - accuracy_type distribution (surfaces the place-fallback rate)
      - address-shape breakdown (the "officer entered no block/street" failure
        mode at the input layer)
      - top agencies by ORI, with the free-text-spelling wart counted
    """
    glob = f"read_parquet('{_GEOCODED_GLOB}', union_by_name=true)"
    with _connect(duckdb) as con:
        rows_clean = int(con.execute(f"SELECT COUNT(*) FROM {glob}").fetchone()[0])
        rows_geocoded = int(
            con.execute(
                f"SELECT COUNT(*) FROM {glob} WHERE geocoded_lat IS NOT NULL"
            ).fetchone()[0]
        )
        by_year = {
            str(r[0]): int(r[1])
            for r in con.execute(
                f"SELECT {_YEAR_SQL} AS y, COUNT(*) FROM {glob} GROUP BY y ORDER BY y"
            ).fetchall()
        }
        accuracy = {
            (r[0] or "unmatched"): int(r[1])
            for r in con.execute(
                f"SELECT geocoded_accuracy_type, COUNT(*) FROM {glob} GROUP BY 1"
            ).fetchall()
        }
        # Branch-ordered shape attribution: intersection, then block+street,
        # then landmark, then highway, else city-only fallback.
        shape = con.execute(
            f"""
            WITH flags AS (
                -- read_csv_auto type-infers these (BLOCK/HIGHWAYEXIT land as
                -- DOUBLE when all-numeric), so cast to VARCHAR before TRIM.
                SELECT
                    LENGTH(TRIM(COALESCE(CAST(INTERSECTION AS VARCHAR), ''))) > 0 AS x,
                    LENGTH(TRIM(COALESCE(CAST(BLOCK AS VARCHAR), ''))) > 0
                        AND LENGTH(TRIM(COALESCE(CAST(STREET AS VARCHAR), ''))) > 0 AS bs,
                    LENGTH(TRIM(COALESCE(CAST(LANDMARK AS VARCHAR), ''))) > 0 AS lm,
                    LENGTH(TRIM(COALESCE(CAST(HIGHWAYEXIT AS VARCHAR), ''))) > 0 AS hw
                FROM {glob}
            )
            SELECT
                SUM(CASE WHEN x THEN 1 ELSE 0 END)::BIGINT,
                SUM(CASE WHEN NOT x AND bs THEN 1 ELSE 0 END)::BIGINT,
                SUM(CASE WHEN NOT x AND NOT bs AND lm THEN 1 ELSE 0 END)::BIGINT,
                SUM(CASE WHEN NOT x AND NOT bs AND NOT lm AND hw THEN 1 ELSE 0 END)::BIGINT,
                SUM(CASE WHEN NOT x AND NOT bs AND NOT lm AND NOT hw THEN 1 ELSE 0 END)::BIGINT
            FROM flags
            """
        ).fetchone()
        address_shape = {
            "intersection": int(shape[0] or 0),
            "block_street": int(shape[1] or 0),
            "landmark": int(shape[2] or 0),
            "highway_exit": int(shape[3] or 0),
            "city_only_fallback": int(shape[4] or 0),
        }
        # mode(AGENCY) picks the most common spelling per ORI; the distinct
        # count surfaces how many free-text variants that one ORI carries.
        agencies = [
            {"ori": r[0] or "", "label": r[1] or (r[0] or "(unknown)"),
             "count": int(r[2]), "distinct_name_spellings": int(r[3])}
            for r in con.execute(
                f"""
                SELECT ORI, mode(AGENCY), COUNT(*), COUNT(DISTINCT AGENCY)
                FROM {glob} GROUP BY ORI ORDER BY COUNT(*) DESC
                """
            ).fetchall()
        ]
        stop_type = {
            (r[0] or ""): int(r[1])
            for r in con.execute(
                f"SELECT COALESCE(CAST(STOPTYPE AS VARCHAR), ''), COUNT(*) FROM {glob} GROUP BY 1 ORDER BY 2 DESC"
            ).fetchall()
        }
        cfs = {
            (r[0] or ""): int(r[1])
            for r in con.execute(
                f"SELECT COALESCE(CAST(STOPINRESPONSETOCFS AS VARCHAR), ''), COUNT(*) FROM {glob} GROUP BY 1 ORDER BY 2 DESC"
            ).fetchall()
        }

    payload = {
        "totals": {"rows_clean": rows_clean, "rows_geocoded": rows_geocoded,
                   "years_covered": list(by_year)},
        "by_year": by_year,
        "by_accuracy_type": accuracy,
        "by_address_shape": address_shape,
        "by_stop_type": stop_type,
        "by_cfs": cfs,
        "top_agencies": agencies[:8],
    }
    dest, _ = _write_web_json(payload, "pipeline_summary.json")
    place_pct = round(100 * accuracy.get("place", 0) / max(rows_geocoded, 1), 2)
    return MaterializeResult(
        metadata={"rows_clean": rows_clean, "rows_geocoded": rows_geocoded,
                  "place_pct": place_pct, "distinct_agencies_ori": len(agencies),
                  "path": MetadataValue.path(str(dest))}
    )
