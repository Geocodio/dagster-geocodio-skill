"""Stable-key refresh: the helper's cache behavior, then the asset end to end.

The helper tests use a fake Geocodio resource (no network) so they can count
calls. The asset test replays a cassette, like the smoke test.
"""

import os
from pathlib import Path

import duckdb
import pytest
from dagster import materialize
from dagster_duckdb import DuckDBResource

_CASSETTE = (
    Path(__file__).parent
    / "fixtures"
    / "cassettes"
    / "test_congressional_districts_by_stable_key.yaml"
)

KEY_A = "gcod_aaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
KEY_B = "gcod_bbbbbbbbbbbbbbbbbbbbbbbbbbbbb"


class FakeGeocodio:
    """Stands in for GeocodioResource.geocode_concurrent and records each call."""

    def __init__(self, district="ca/cd:50", unresolved=()):
        self.calls = []
        self.district = district
        self.unresolved = set(unresolved)

    def geocode_concurrent(self, queries, fields=None, on_batch=None):
        self.calls.append(([q.address for q in queries], fields))
        responses = [
            {}
            if q.address in self.unresolved
            else {
                "stable_address_key": q.address,
                "fields": {"congressional_districts": [{"ocd_id": self.district}]},
            }
            for q in queries
        ]
        if on_batch is not None:
            on_batch(queries, responses)
        return responses


def _district(response):
    return response["fields"]["congressional_districts"][0]["ocd_id"]


@pytest.fixture
def cache(tmp_path):
    from sd_ripa_geocode.cache import SQLiteGeocodingCache

    return SQLiteGeocodingCache(str(tmp_path / "cache.sqlite"))


def test_refresh_fetches_each_key_once_then_serves_from_cache(cache):
    from sd_ripa_geocode.assets import refresh_appends_for_stable_keys

    geocodio = FakeGeocodio()
    first = refresh_appends_for_stable_keys([KEY_A, KEY_B, KEY_A], ("cd",), geocodio, cache)
    # Duplicate keys collapse to one lookup, and only the requested append is sent.
    assert geocodio.calls == [([KEY_A, KEY_B], ["cd"])]
    assert set(first) == {KEY_A, KEY_B}

    second = refresh_appends_for_stable_keys([KEY_A, KEY_B], ("cd",), geocodio, cache)
    assert len(geocodio.calls) == 1  # no new request
    assert second == first


def test_refresh_sends_keys_verbatim(cache):
    # The address normalizer upper-cases its input, and an upper-cased stable
    # key does not match at the API (checked live), so keys must bypass it.
    from sd_ripa_geocode.assets import refresh_appends_for_stable_keys

    geocodio = FakeGeocodio()
    refresh_appends_for_stable_keys([KEY_A], ("cd",), geocodio, cache)
    assert geocodio.calls[0][0] == [KEY_A]


def test_field_sets_get_separate_cache_slots(cache):
    from sd_ripa_geocode.assets import refresh_appends_for_stable_keys

    geocodio = FakeGeocodio()
    refresh_appends_for_stable_keys([KEY_A], ("cd",), geocodio, cache)
    refresh_appends_for_stable_keys([KEY_A], ("school",), geocodio, cache)
    assert [fields for _, fields in geocodio.calls] == [["cd"], ["school"]]


def test_force_refetches_and_overwrites(cache):
    from sd_ripa_geocode.assets import refresh_appends_for_stable_keys

    refresh_appends_for_stable_keys([KEY_A], ("cd",), FakeGeocodio("ca/cd:50"), cache)

    redistricted = FakeGeocodio("ca/cd:51")
    forced = refresh_appends_for_stable_keys([KEY_A], ("cd",), redistricted, cache, force=True)
    assert len(redistricted.calls) == 1
    assert _district(forced[KEY_A]) == "ca/cd:51"

    # The overwrite stuck: an unforced read now returns the new payload.
    later = FakeGeocodio("ca/cd:99")
    reread = refresh_appends_for_stable_keys([KEY_A], ("cd",), later, cache)
    assert later.calls == []
    assert _district(reread[KEY_A]) == "ca/cd:51"


def test_unresolved_key_is_not_cached_and_does_not_clobber(cache):
    from sd_ripa_geocode.assets import refresh_appends_for_stable_keys

    refresh_appends_for_stable_keys([KEY_A], ("cd",), FakeGeocodio("ca/cd:50"), cache)

    # A forced refresh where the key no longer resolves keeps the stored payload.
    broken = FakeGeocodio(unresolved=[KEY_A, KEY_B])
    forced = refresh_appends_for_stable_keys([KEY_A, KEY_B], ("cd",), broken, cache, force=True)
    assert forced == {KEY_A: {}, KEY_B: {}}

    working = FakeGeocodio("ca/cd:99")
    reread = refresh_appends_for_stable_keys([KEY_A, KEY_B], ("cd",), working, cache)
    assert _district(reread[KEY_A]) == "ca/cd:50"  # original survived
    assert working.calls == [([KEY_B], ["cd"])]  # the miss was never pinned


@pytest.mark.vcr
def test_congressional_districts_by_stable_key(tmp_path):
    # Replays the committed cassette, or records one with a real key — the same
    # two modes as test_geocoded_smoke, with the same guard against recording a
    # 403 under the placeholder key.
    real_key = os.environ.get("GEOCODIO_API_KEY")
    if not _CASSETTE.exists() and not (real_key and real_key.strip()):
        pytest.fail(
            "Cannot record a cassette: GEOCODIO_API_KEY is unset/empty. Set a real "
            "key in .env, or restore the committed cassette: "
            f"git checkout {_CASSETTE.relative_to(Path(__file__).parent.parent)}",
            pytrace=False,
        )

    from sd_ripa_geocode.assets import (
        addresses_by_stable_key,
        congressional_districts_by_stable_key,
        geocoded,
        normalized_addresses,
        raw_addresses,
    )
    from sd_ripa_geocode.cache import SQLiteGeocodingCache
    from sd_ripa_geocode.paths import WAREHOUSE_BASE
    from sd_ripa_geocode.resources import GeocodioResource
    from sd_ripa_geocode.storage import ParquetIOManager

    resources = {
        "geocodio": GeocodioResource(api_key=real_key or "REDACTED"),
        "cache": SQLiteGeocodingCache(str(tmp_path / "cache.sqlite")),
        "duckdb": DuckDBResource(database=str(tmp_path / "duckdb.db")),
        "warehouse": ParquetIOManager(base_path=WAREHOUSE_BASE),
    }
    upstream = materialize(
        [raw_addresses, normalized_addresses, geocoded],
        partition_key="2024",
        resources=resources,
    )
    assert upstream.success

    refresh = [addresses_by_stable_key, congressional_districts_by_stable_key]
    assert materialize(refresh, resources=resources).success

    con = duckdb.connect()
    keys = con.execute(
        f"SELECT stable_address_key FROM read_parquet('{WAREHOUSE_BASE / 'addresses_by_stable_key.parquet'}')"
    ).fetchall()
    rows = con.execute(
        f"SELECT stable_address_key, cd_ocd_id FROM read_parquet('{WAREHOUSE_BASE / 'congressional_districts_by_stable_key.parquet'}')"
    ).fetchall()
    # One row per deduped address, each with a California congressional district.
    assert rows and len(rows) == len(keys)
    assert {k for k, _ in rows} == {k for (k,) in keys}
    for _, ocd_id in rows:
        assert ocd_id and ocd_id.startswith("ocd-division/country:us/state:ca/cd:"), ocd_id

    # The refresh agrees with what the base geocode already recorded for the
    # same address — the key resolved to the same place.
    base = dict(
        con.execute(
            f"SELECT geocoded_stable_address_key, any_value(geocoded_cd_ocd_id) "
            f"FROM read_parquet('{WAREHOUSE_BASE / 'geocoded' / '2024.parquet'}') GROUP BY 1"
        ).fetchall()
    )
    for stable_key, ocd_id in rows:
        assert base[stable_key] == ocd_id

    # A second run is served from the cache. With the cassette in record_mode
    # "once", any new HTTP request here would raise.
    assert materialize(refresh, resources=resources).success
