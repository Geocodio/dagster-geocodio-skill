"""The four asset checks, as factories.

Source: concepts/04-asset-checks.md + shared.md checks section. Each check opens
DuckDB, runs ONE SELECT against read_parquet(<asset path>), returns an
AssetCheckResult. No pandas. Note `context` stays UNTYPED — the PEP 563 /
class-identity trap fires for @asset_check too.
"""

from dagster import AssetCheckResult, asset_check
from dagster_duckdb import DuckDBResource

from sd_ripa_geocode.duckio import ensure_remote_io, warehouse_path
from sd_ripa_geocode.paths import WAREHOUSE_BASE


def _materialization_path_for(asset) -> str:
    """Resolve the parquet path the check reads.

    Checks run UNPARTITIONED (passing partitions_def to an AssetCheckSpec is a
    not-for-production Dagster preview API), so they validate the whole asset
    surface in one pass: when the asset is partitioned, glob its partition
    directory (<base>/<asset>/*.parquet); an unpartitioned asset is one file
    (<base>/<asset>.parquet). The deterministic warehouse convention is
    composed directly — Dagster's IOManager path API varies by version.
    """
    name = asset.key.to_user_string()
    if getattr(asset, "partitions_def", None) is not None:
        return warehouse_path(WAREHOUSE_BASE, name, "*.parquet")
    return warehouse_path(WAREHOUSE_BASE, f"{name}.parquet")


def accuracy_floor_check(
    asset, *, floor: float = 0.8, max_below_pct: float = 5.0, partitions_def=None
):
    @asset_check(asset=asset, name="accuracy_floor", partitions_def=partitions_def)
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        with duckdb.get_connection() as con:
            if str(path).startswith(("s3://", "gs://", "az://")):
                ensure_remote_io(con)
            (below_pct,) = con.execute(
                f"""
                SELECT 100.0 * AVG((geocoded_accuracy < {floor})::DOUBLE)
                FROM read_parquet('{path}')
            """
            ).fetchone()
        return AssetCheckResult(
            passed=(below_pct or 0.0) <= max_below_pct,
            metadata={
                "floor": floor,
                "max_below_pct": max_below_pct,
                "observed_below_pct": round(below_pct or 0.0, 2),
            },
        )

    return _check


def unmatched_rate_check(asset, *, max_unmatched_pct: float = 2.0, partitions_def=None):
    @asset_check(asset=asset, name="unmatched_rate", partitions_def=partitions_def)
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        with duckdb.get_connection() as con:
            if str(path).startswith(("s3://", "gs://", "az://")):
                ensure_remote_io(con)
            (unmatched_pct,) = con.execute(
                f"""
                SELECT 100.0 * AVG((geocoded_accuracy_type = 'unmatched')::DOUBLE)
                FROM read_parquet('{path}')
            """
            ).fetchone()
        return AssetCheckResult(
            passed=(unmatched_pct or 0.0) <= max_unmatched_pct,
            metadata={
                "max_unmatched_pct": max_unmatched_pct,
                "observed_unmatched_pct": round(unmatched_pct or 0.0, 2),
            },
        )

    return _check


def place_fallback_rate_check(asset, *, max_place_pct: float = 5.0, partitions_def=None):
    """Fail if more than max_place_pct of rows resolved to a city/place
    centroid (accuracy_type = 'place') — the blank-block/street rows that snap
    to the city center. They pass unmatched_rate (they DID match) and only some
    trip accuracy_floor, but their tract assignment is meaningless and they pile
    up on the same point on a map. Like unmatched_rate, the default is a
    regression tripwire to retune to the dataset, not an absolute bar —
    block-level sources (SD RIPA ~18%) legitimately run high."""
    @asset_check(asset=asset, name="place_fallback_rate", partitions_def=partitions_def)
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        with duckdb.get_connection() as con:
            if str(path).startswith(("s3://", "gs://", "az://")):
                ensure_remote_io(con)
            (place_pct,) = con.execute(
                f"""
                SELECT 100.0 * AVG((geocoded_accuracy_type = 'place')::DOUBLE)
                FROM read_parquet('{path}')
            """
            ).fetchone()
        return AssetCheckResult(
            passed=(place_pct or 0.0) <= max_place_pct,
            metadata={
                "max_place_pct": max_place_pct,
                "observed_place_pct": round(place_pct or 0.0, 2),
            },
        )

    return _check


def append_fields_schema_check(
    asset,
    *,
    required_columns,
    sentinel_check_columns=(),
    max_null_pct: float = 5.0,
    partitions_def=None,
):
    @asset_check(asset=asset, name="append_fields_schema", partitions_def=partitions_def)
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        with duckdb.get_connection() as con:
            if str(path).startswith(("s3://", "gs://", "az://")):
                ensure_remote_io(con)
            (total,) = con.execute(
                f"SELECT COUNT(*) FROM read_parquet('{path}')"
            ).fetchone()
            metadata = {"max_null_pct": max_null_pct, "row_count": total}
            passed = True
            for col in required_columns:
                (nulls,) = con.execute(
                    f"SELECT COUNT(*) FILTER (WHERE {col} IS NULL) FROM read_parquet('{path}')"
                ).fetchone()
                pct = 100.0 * nulls / total if total else 0.0
                metadata[f"{col}_null_pct"] = round(pct, 2)
                if pct > max_null_pct:
                    passed = False
            # Census jam-value guard: negative ACS values are semantically null.
            for col in sentinel_check_columns:
                (neg,) = con.execute(
                    f"SELECT COUNT(*) FILTER (WHERE {col} < 0) FROM read_parquet('{path}')"
                ).fetchone()
                pct = 100.0 * neg / total if total else 0.0
                metadata[f"{col}_sentinel_pct"] = round(pct, 2)
                if pct > max_null_pct:
                    passed = False
        return AssetCheckResult(passed=passed, metadata=metadata)

    return _check


def quarantine_surfaced_check(asset, *, year_col="quarantined_year"):
    """Always-pass signal check on the quarantine asset.

    Authored for this scaffold — the skill doesn't ship a quarantine pattern.
    Reports the quarantined row count and the offending year set as check
    metadata so the operator can't miss the set-aside rows in the Dagster UI.
    Non-fatal by design (passed=True always): quarantine is expected, not a
    failure — the point is visibility, not a build break. Flip `passed` to a
    threshold if a sudden jump in quarantined rows should fail the run.
    """

    @asset_check(asset=asset, name="quarantine_surfaced")
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        with duckdb.get_connection() as con:
            if str(path).startswith(("s3://", "gs://", "az://")):
                ensure_remote_io(con)
            rows = con.execute(
                f"""
                SELECT {year_col} AS y, COUNT(*) AS n
                FROM read_parquet('{path}')
                GROUP BY 1 ORDER BY n DESC
            """
            ).fetchall()
        total = sum(n for _, n in rows)
        by_year = {y: n for y, n in rows}
        context.log.warning(f"{total} rows quarantined: years {by_year}")
        return AssetCheckResult(
            passed=True,
            metadata={
                "quarantined_row_count": total,
                "quarantined_years": str(by_year),
            },
        )

    return _check


def expected_behavior_check(
    asset, *, known_answers_csv, join_key="stop_person_key", invariants=None, partitions_def=None
):
    invariants = invariants or []

    @asset_check(asset=asset, name="expected_behavior", partitions_def=partitions_def)
    def _check(context, duckdb: DuckDBResource) -> AssetCheckResult:
        path = _materialization_path_for(asset)
        # Strip #-comment + blank lines before DuckDB reads the CSV — its sniffer
        # reads comment lines as data and trips on the column-count mismatch.
        clean = f"{known_answers_csv}.clean"
        try:
            with open(known_answers_csv) as f:
                lines = [
                    ln for ln in f
                    if ln.strip() and not ln.lstrip().startswith("#")
                ]
        except FileNotFoundError:
            lines = []
        with open(clean, "w") as f:
            f.writelines(lines)

        with duckdb.get_connection() as con:
            if str(path).startswith(("s3://", "gs://", "az://")):
                ensure_remote_io(con)
            passed = True
            metadata = {"invariants": len(invariants)}
            if invariants and lines:
                for i, inv in enumerate(invariants):
                    (violations,) = con.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM read_parquet('{path}') p
                        LEFT JOIN read_csv_auto('{clean}') k USING ({join_key})
                        WHERE NOT ({inv})
                    """
                    ).fetchone()
                    metadata[f"invariant_{i}_violations"] = violations
                    if violations:
                        passed = False
        return AssetCheckResult(passed=passed, metadata=metadata)

    return _check
