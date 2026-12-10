"""The cache key has to describe the request `geocoded` actually sends.

Offline: geocode_batch is faked, so there is no cassette. The fake records the
append fields of each request and echoes them back in the payload.
"""

import duckdb
from dagster import materialize
from dagster_duckdb import DuckDBResource

PARTITION = "2024"


def _run(tmp_path, cache, default_fields, sent):
    from sd_ripa_geocode.assets import geocoded, normalized_addresses, raw_addresses
    from sd_ripa_geocode.paths import WAREHOUSE_BASE
    from sd_ripa_geocode.resources import GeocodioResource
    from sd_ripa_geocode.storage import ParquetIOManager

    resources = {
        "geocodio": GeocodioResource(api_key="REDACTED", default_fields=default_fields),
        "cache": cache,
        "duckdb": DuckDBResource(database=str(tmp_path / "duckdb.db")),
        "warehouse": ParquetIOManager(base_path=WAREHOUSE_BASE),
    }
    result = materialize(
        [raw_addresses, normalized_addresses, geocoded],
        partition_key=PARTITION,
        resources=resources,
    )
    assert result.success
    return WAREHOUSE_BASE


def _fake_batch(sent):
    def fake_batch(self, queries, fields=None):
        fields = list(self.default_fields if fields is None else fields)
        sent.append(fields)
        return [{"accuracy": 1, "accuracy_type": "rooftop", "asked_for": fields} for _ in queries]

    return fake_batch


def test_query_hash_matches_the_query_stored_beside_it(tmp_path, monkeypatch):
    import json

    from sd_ripa_geocode.cache import SQLiteGeocodingCache
    from sd_ripa_geocode.hashing import NormalizedQuery, query_hash
    from sd_ripa_geocode.resources import GeocodioResource

    sent = []
    monkeypatch.setattr(GeocodioResource, "geocode_batch", _fake_batch(sent))
    cache = SQLiteGeocodingCache(str(tmp_path / "cache.sqlite"))
    base = _run(tmp_path, cache, ["census2023", "cd"], sent)

    hashes = {
        row[0]
        for row in duckdb.connect()
        .execute(
            "SELECT query_hash FROM read_parquet("
            f"'{base / 'normalized_addresses' / (PARTITION + '.parquet')}')"
        )
        .fetchall()
    }
    with cache._connect() as con:
        stored = con.execute("SELECT key, query FROM responses").fetchall()
    assert stored and {key for key, _ in stored} == hashes
    for key, query_json in stored:
        q = json.loads(query_json)
        rebuilt = NormalizedQuery(
            endpoint=q["endpoint"],
            address=q["address"],
            components=None,
            coordinates=None,
            append_fields=tuple(q["append_fields"]),
        )
        assert rebuilt.append_fields == ("cd", "census2023")
        assert query_hash(rebuilt) == key


def test_changing_default_fields_misses_the_cache(tmp_path, monkeypatch):
    from sd_ripa_geocode.cache import SQLiteGeocodingCache
    from sd_ripa_geocode.resources import GeocodioResource

    sent = []
    monkeypatch.setattr(GeocodioResource, "geocode_batch", _fake_batch(sent))
    cache = SQLiteGeocodingCache(str(tmp_path / "cache.sqlite"))

    _run(tmp_path, cache, ["cd"], sent)
    _run(tmp_path, cache, ["cd"], sent)
    assert sent == [["cd"]]  # same fields: the second run is all cache hits

    # A new append is a new request. Before the fix the key stayed the same and
    # the ["cd"]-only payloads were served, leaving the new column empty.
    _run(tmp_path, cache, ["cd", "school"], sent)
    assert sent == [["cd"], ["cd", "school"]]
    assert {tuple(r["asked_for"]) for r in cache.iter_responses()} == {
        ("cd",),
        ("cd", "school"),
    }
