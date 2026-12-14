"""GeocodioResource validation — the api_key guard in _client().

These tests drive the validation path directly (no cassette, no cache), since
the smoke test deliberately falls back to a non-empty placeholder and so never
exercises an empty key. See conftest.py / test_smoke.py.
"""

import pytest

from sd_ripa_geocode.resources import GeocodioResource


@pytest.mark.parametrize("api_key", ["", "   "])
def test_empty_api_key_raises_clear_error(api_key):
    resource = GeocodioResource(api_key=api_key)
    with pytest.raises(ValueError, match="GEOCODIO_API_KEY is missing or empty"):
        resource._client()


def test_valid_api_key_builds_client():
    # Any non-empty key passes the guard; no network call is made by _client().
    client = GeocodioResource(api_key="REDACTED")._client()
    assert client is not None


def _queries(n):
    from sd_ripa_geocode.hashing import NormalizedQuery

    return [
        NormalizedQuery(
            endpoint="forward", address=f"ADDR {i}", components=None, coordinates=None, append_fields=()
        )
        for i in range(n)
    ]


def test_concurrent_batches_overlap_and_keep_order(monkeypatch):
    import threading

    # Two parties: each batch blocks until another batch is in flight with it.
    # A sequential implementation would time out here and break the barrier.
    in_flight = threading.Barrier(2, timeout=5)
    seen_fields = []

    def fake_batch(self, queries, fields=None):
        in_flight.wait()
        seen_fields.append(fields)
        return [{"echo": q.address} for q in queries]

    monkeypatch.setattr(GeocodioResource, "geocode_batch", fake_batch)
    resource = GeocodioResource(api_key="REDACTED", batch_size=2, max_concurrent_batches=2)

    responses = resource.geocode_concurrent(_queries(4), fields=["cd"])
    assert [r["echo"] for r in responses] == ["ADDR 0", "ADDR 1", "ADDR 2", "ADDR 3"]
    assert seen_fields == [["cd"], ["cd"]]  # the override reaches every batch


def test_concurrent_keeps_order_when_batches_finish_out_of_order(monkeypatch):
    import time

    def fake_batch(self, queries, fields=None):
        # The first chunk finishes last.
        time.sleep(0.2 if queries[0].address == "ADDR 0" else 0)
        return [{"echo": q.address} for q in queries]

    monkeypatch.setattr(GeocodioResource, "geocode_batch", fake_batch)
    resource = GeocodioResource(api_key="REDACTED", batch_size=2, max_concurrent_batches=4)

    responses = resource.geocode_concurrent(_queries(7))
    assert [r["echo"] for r in responses] == [f"ADDR {i}" for i in range(7)]


def test_concurrent_empty_input_makes_no_call(monkeypatch):
    def fake_batch(self, queries, fields=None):
        raise AssertionError("no request expected")

    monkeypatch.setattr(GeocodioResource, "geocode_batch", fake_batch)
    assert GeocodioResource(api_key="REDACTED").geocode_concurrent([]) == []
