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


def test_finished_batches_reach_on_batch_before_a_failure_raises(monkeypatch):
    # The paid-for batches must be handed over (for caching) even though a
    # sibling batch fails; the failure still surfaces afterwards.
    import time

    def fake_batch(self, queries, fields=None):
        if queries[0].address == "ADDR 2":
            raise RuntimeError("boom")
        if queries[0].address == "ADDR 4":
            time.sleep(0.3)  # still in flight while the failure is handled
        return [{"echo": q.address} for q in queries]

    monkeypatch.setattr(GeocodioResource, "geocode_batch", fake_batch)
    resource = GeocodioResource(api_key="REDACTED", batch_size=2, max_concurrent_batches=1)

    stored = []
    with pytest.raises(RuntimeError, match="boom"):
        resource.geocode_concurrent(
            _queries(8), on_batch=lambda qs, rs: stored.extend(r["echo"] for r in rs)
        )
    # Batch 1 landed before the failure. Batch 3 was already in flight when the
    # failure was handled, so it finished and was handed over too. Batch 4 was
    # still queued, so it was cancelled rather than sent.
    assert stored == ["ADDR 0", "ADDR 1", "ADDR 4", "ADDR 5"]


def test_queued_batches_are_cancelled_when_on_batch_raises(monkeypatch):
    # A failed cache write must not leave the queued batches to run: they would
    # be billed with nowhere to store the responses.
    import time

    sent = []

    def fake_batch(self, queries, fields=None):
        sent.append(queries[0].address)
        if queries[0].address != "ADDR 0":
            time.sleep(0.3)  # in flight while on_batch raises for batch 1
        return [{"echo": q.address} for q in queries]

    def failing_store(queries, responses):
        raise OSError("cache write failed")

    monkeypatch.setattr(GeocodioResource, "geocode_batch", fake_batch)
    resource = GeocodioResource(api_key="REDACTED", batch_size=2, max_concurrent_batches=1)

    with pytest.raises(OSError, match="cache write failed"):
        resource.geocode_concurrent(_queries(8), on_batch=failing_store)
    # Batch 2 may already be in flight and can't be recalled; batches 3 and 4
    # were still queued and must never be sent.
    assert "ADDR 4" not in sent
    assert "ADDR 6" not in sent


class _FlakyClient:
    def __init__(self, failures):
        self.failures = list(failures)
        self.calls = 0

    def geocode(self, payloads, fields=None):
        from types import SimpleNamespace

        self.calls += 1
        if self.failures:
            raise self.failures.pop(0)
        results = [SimpleNamespace(raw={"echo": p}) for p in payloads]
        return SimpleNamespace(results=results, rate_limit=None)


def test_batch_retries_transient_errors_then_succeeds(monkeypatch):
    import httpx
    from geocodio.exceptions import GeocodioServerError

    client = _FlakyClient(
        [GeocodioServerError("Unrecognized status code 429"), httpx.ReadTimeout("slow")]
    )
    monkeypatch.setattr(GeocodioResource, "_client", lambda self: client)
    resource = GeocodioResource(api_key="REDACTED", retry_backoff_seconds=0)

    assert resource.geocode_batch(_queries(2)) == [{"echo": "ADDR 0"}, {"echo": "ADDR 1"}]
    assert client.calls == 3


def test_batch_gives_up_after_max_retries(monkeypatch):
    from geocodio.exceptions import GeocodioServerError

    client = _FlakyClient([GeocodioServerError("500")] * 5)
    monkeypatch.setattr(GeocodioResource, "_client", lambda self: client)
    resource = GeocodioResource(api_key="REDACTED", max_retries=2, retry_backoff_seconds=0)

    with pytest.raises(GeocodioServerError):
        resource.geocode_batch(_queries(1))
    assert client.calls == 3  # the first try plus two retries


def test_batch_does_not_retry_a_rejected_request(monkeypatch):
    from geocodio.exceptions import AuthenticationError

    client = _FlakyClient([AuthenticationError("bad key")])
    monkeypatch.setattr(GeocodioResource, "_client", lambda self: client)
    resource = GeocodioResource(api_key="REDACTED", retry_backoff_seconds=0)

    with pytest.raises(AuthenticationError):
        resource.geocode_batch(_queries(1))
    assert client.calls == 1
