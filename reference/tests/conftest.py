import importlib

import pytest


@pytest.fixture(scope="module")
def vcr_config():
    # pytest-vcr reads this from a *module*-scoped fixture — function scope
    # raises ScopeMismatch at setup.
    #
    # The official client authenticates with an `Authorization: Bearer <key>`
    # HEADER, so filter_headers is the load-bearing one — filtering only the
    # `api_key` query param (what pygeocodio used, and what this fixture did
    # before the 1.4.0 migration) silently records the real key in plaintext.
    # Both filters ship: query params for any direct/legacy call, headers for
    # the client. A cassette is a committed artifact; check it for your key
    # after any auth change.
    return {
        "filter_headers": [("authorization", "REDACTED")],
        "filter_query_parameters": [("api_key", "REDACTED")],
    }


@pytest.fixture(scope="module")
def vcr_cassette_dir(request):
    # Point pytest-vcr at the reserved tests/fixtures/cassettes/ dir; without
    # this it writes to its default tests/cassettes/.
    return "tests/fixtures/cassettes"


@pytest.fixture(autouse=True)
def _redirect_warehouse(tmp_path, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_BASE", str(tmp_path / "warehouse"))
    monkeypatch.setenv("SOURCE_CSV", "data/sample.csv")
    # Force reload so paths.WAREHOUSE_BASE / SOURCE_CSV re-read the env vars,
    # then reload assets so its `from .paths import ...` picks up new values.
    import sd_ripa_geocode.paths as paths_mod
    import sd_ripa_geocode.assets as assets_mod

    importlib.reload(paths_mod)
    importlib.reload(assets_mod)
    yield
