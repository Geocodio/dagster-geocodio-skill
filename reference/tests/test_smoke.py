import os
from pathlib import Path

import duckdb
import pytest
from dagster import materialize
from dagster_duckdb import DuckDBResource

# The 10-row fixture: four rows in partition 2024 (the smoke target), plus 2023 /
# 2025 / 0023 strata. Partition 2024 exercises the geocoding path; the 0023 rows
# exercise the quarantine path. Keep these in sync with data/sample.csv.
SMOKE_PARTITION = "2024"
SMOKE_PARTITION_ROWS = 4  # ID 186, 260, 124, 333 all dated 2024-*
QUARANTINE_ROWS = 3  # ID 631, 374, 146325 dated 0023-*

_CASSETTE = Path(__file__).parent / "fixtures" / "cassettes" / "test_geocoded_smoke.yaml"


@pytest.mark.vcr
def test_geocoded_smoke(tmp_path):
    # This test can run two ways: REPLAY the committed cassette (offline, no key
    # needed — VCR filters api_key, so its value is irrelevant) or RECORD a new
    # one (needs a REAL key). If neither is possible — cassette deleted AND no
    # real key — fail fast with an actionable message instead of sending the
    # "REDACTED" placeholder to the live API and surfacing an opaque 403.
    real_key = os.environ.get("GEOCODIO_API_KEY")
    if not _CASSETTE.exists() and not (real_key and real_key.strip()):
        pytest.fail(
            "Cannot record a cassette: GEOCODIO_API_KEY is unset/empty. "
            "Set a real key in your .env file (GEOCODIO_API_KEY=your_key) — get one "
            "at https://dash.geocod.io/apikey — then re-run. To replay offline "
            "instead, restore the committed cassette: "
            "git checkout tests/fixtures/cassettes/test_geocoded_smoke.yaml",
            pytrace=False,
        )

    # The _redirect_warehouse autouse fixture has set WAREHOUSE_BASE + SOURCE_CSV
    # and reloaded the asset module — import HERE, not at module top, to pick up
    # the tmp-dir-pointing binding.
    from sd_ripa_geocode.assets import geocoded, normalized_addresses, raw_addresses
    from sd_ripa_geocode.cache import SQLiteGeocodingCache
    from sd_ripa_geocode.paths import WAREHOUSE_BASE
    from sd_ripa_geocode.resources import GeocodioResource
    from sd_ripa_geocode.storage import ParquetIOManager

    resources = {
        # On replay the value is filtered out, so the placeholder is fine; on
        # record we reach here only when real_key is set (guarded above).
        "geocodio": GeocodioResource(api_key=real_key or "REDACTED"),
        "cache": SQLiteGeocodingCache(str(tmp_path / "cache.sqlite")),
        "duckdb": DuckDBResource(database=str(tmp_path / "duckdb.db")),
        "warehouse": ParquetIOManager(base_path=WAREHOUSE_BASE),
    }

    # Materialize ONE valid year partition through the upstream chain. The
    # pipeline is year-partitioned now, so a partition_key is required.
    result = materialize(
        [raw_addresses, normalized_addresses, geocoded],
        partition_key=SMOKE_PARTITION,
        resources=resources,
    )
    assert result.success

    table = (
        duckdb.connect()
        .execute(
            f"SELECT * FROM read_parquet('{WAREHOUSE_BASE / 'geocoded' / (SMOKE_PARTITION + '.parquet')}')"
        )
        .to_arrow_table()
    )
    # Only this partition's rows land in the file; LEFT JOIN preserves the count.
    # The corrupt 0023 rows are NOT here — they have no valid partition.
    assert table.num_rows == SMOKE_PARTITION_ROWS
    for col in (
        "geocoded_tract_geoid",
        "geocoded_accuracy",
        "geocoded_accuracy_type",
        "geocoded_stable_address_key",
    ):
        assert col in table.column_names
    # stable_address_key is a base-result attribute (automatic at v1.12), so
    # every matched row carries one — all four 2024 rows match (rooftop). A null
    # would mean the projection path drifted: it's r["stable_address_key"], NOT
    # under fields. append_fields_schema_check guards the appends; this isn't one.
    keys = table.column("geocoded_stable_address_key").to_pylist()
    assert all(k and k.startswith("gcod_") for k in keys), keys


def test_quarantine_captures_only_corrupt_years(tmp_path):
    # Offline: no API, no cassette — quarantined_stops reads the CSV directly.
    from sd_ripa_geocode.assets import quarantined_stops
    from sd_ripa_geocode.paths import VALID_YEARS, WAREHOUSE_BASE
    from sd_ripa_geocode.storage import ParquetIOManager

    resources = {
        "duckdb": DuckDBResource(database=str(tmp_path / "duckdb.db")),
        "warehouse": ParquetIOManager(base_path=WAREHOUSE_BASE),
    }
    result = materialize([quarantined_stops], resources=resources)
    assert result.success

    con = duckdb.connect()
    q = con.execute(
        f"SELECT quarantined_year, COUNT(*) FROM read_parquet('{WAREHOUSE_BASE / 'quarantined_stops.parquet'}') GROUP BY 1"
    ).fetchall()
    by_year = {y: n for y, n in q}
    # Exactly the 0023 stratum is captured; no valid year leaks in.
    assert by_year == {"0023": QUARANTINE_ROWS}
    assert all(y not in by_year for y in VALID_YEARS)

    # And the per-year ingest path EXCLUDES them: materializing the 2024
    # partition's raw_addresses yields only 2024 rows, none dated 0023.
    from sd_ripa_geocode.assets import raw_addresses

    result = materialize([raw_addresses], partition_key="2024", resources=resources)
    assert result.success
    # CAST to VARCHAR: DuckDB's CSV sniffer types STOPDATE as DATE (it even
    # parses "0023-12-21" as year 23 AD), so a string LIKE needs the cast.
    rows = con.execute(
        f"SELECT COUNT(*), COUNT(*) FILTER (WHERE CAST(STOPDATE AS VARCHAR) LIKE '0023%') "
        f"FROM read_parquet('{WAREHOUSE_BASE / 'raw_addresses' / '2024.parquet'}')"
    ).fetchone()
    total, corrupt = rows
    assert total == SMOKE_PARTITION_ROWS  # only the four 2024 rows
    assert corrupt == 0  # no 0023 row leaked into a valid partition
