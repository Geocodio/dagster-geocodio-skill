# Templates — shared files

Files common to both Dagster layouts. Apply this template alongside the layout-specific one — `definitions-layout.md` or `components-layout.md`, per the layout chosen in interview 05.

Each section names a file, says what it contains, and cites the relevant concept doc. **Author code from the concept docs, not from this file.** The prose here names shapes and invariants — the canonical code shape blocks live in `concepts/`, and they're what you copy structure from.

The substitutions referenced as `<pkg>` and `<target>` come from the interview state. `<pkg>` is a Python identifier the user agreed to (default: a sanitized form of the target directory's basename). `<target>` is the directory the scaffold writes into. The interview state also carries the partition axis, geocoding endpoint and appends, accuracy floor, warehouse choice, cache backend, upstream shape, and the grain answer — every section below reads from those.

---

## `pyproject.toml`

`uv`-managed, `ruff` + `pytest` dev deps, Python 3.11+. The full skeleton:

```toml
[project]
name = "<pkg>"
version = "0.0.1"
requires-python = ">=3.11"
dependencies = [
    "dagster",
    "dagster-webserver",         # the dev server; not pulled in by `dagster` alone
    "dagster-duckdb",
    "duckdb",
    "pyarrow",                   # in-memory bridge: list of response dicts → con.register
    "geocodio-library-python>=1.8.0",  # official client; imports as `from geocodio import Geocodio`
    "python-dotenv",             # `definitions.py` loads .env so pytest and `dagster dev` both see GEOCODIO_API_KEY
    "universal-pathlib",         # provides the `upath` namespace
    "usaddress",
]

[project.optional-dependencies]
dev = ["pytest", "pytest-vcr", "ruff"]

[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/<pkg>"]

[tool.dagster]
module_name = "<pkg>.definitions"

[tool.ruff]
line-length = 100
target-version = "py311"

[tool.pytest.ini_options]
testpaths = ["tests"]
```

Conditional extras from interview state:

- Warehouse = S3 / GCS / Azure → add `s3fs` / `gcsfs` / `adlfs` to dependencies, and scaffold the `duckio.py` helpers (see that section) — DuckDB needs `httpfs` **plus** the `aws` extension and a `credential_chain` secret to read/write remote parquet; `httpfs` alone gets HTTP 403. The README gets a matching prerequisite note.
- Cartography polygons answer was "Yes" → no extra dep by default; the scaffold uses DuckDB's spatial extension (`INSTALL spatial; LOAD spatial; ST_Read`) against a Census Cartographic Boundary zip (concept-05 has the URL constants). Add `pygris` only when `geopandas` is already in the user's stack.

Two package-name traps the scaffold has to get right or the project breaks before first install:

- **`geocodio-library-python`, not `geocodio`.** Geocodio's official client is published as `geocodio-library-python` and imports as `from geocodio import Geocodio`. The literal `geocodio` PyPI package is unrelated and has broken py3 imports. PyPI name and import name diverge — a `pillow`-ships-`PIL` situation.
- **Don't install `pygeocodio` alongside it.** The third-party `pygeocodio` package (this skill's client before the 1.4.0 migration) *also* imports as `geocodio`, exporting `GeocodioClient` rather than `Geocodio`. Both installed means one shadows the other at import time, and which one wins depends on install order. Pin exactly one. When auditing an existing project (Track B), a `pygeocodio` dep plus `from geocodio import Geocodio` in the code is this collision, not a typo.
- **`universal-pathlib`, not `upath`.** Same pattern: the `upath` PyPI package is something else; the `from upath import UPath` namespace comes from `universal-pathlib`.

The `[build-system]` and `[tool.hatch.build.targets.wheel]` blocks are required for `src/` layout — without them, `dagster dev` can't find the package. `[tool.dagster] module_name` tells `dagster dev` where to load `Definitions` from; missing this is the most common reason `dagster dev` exits immediately after scaffolding.

## `.env.example`

One line: `GEOCODIO_API_KEY=`. The README points at it.

The file only matters if something loads it. `paths.py` calls `load_dotenv()` once at module top (see the `paths.py` section above), and every other module in the package reaches `paths.py` on first import. That one line covers both `uv run dagster dev` and `uv run pytest`; no `pytest-dotenv` fixture or conftest hook needed.

If the user picked Dagster `secrets.yaml` for API key handling, also emit a `secrets.yaml.example` with the matching key path.

## `src/<pkg>/__init__.py`

Empty.

## `src/<pkg>/paths.py`

Source-of-truth for the warehouse base path — plus, for URL upstreams, the upstream source. One constant per concern, env-var overridable:

```python
import os
from dotenv import load_dotenv
from upath import UPath

# Load .env once, at the package's earliest import point. Both `dagster dev` and
# pytest reach paths.py before anything reads GEOCODIO_API_KEY, so the key set
# in `.env` is in os.environ by the time any resource construction asks for it.
# `override=False` (the default) preserves real shell exports.
load_dotenv()

WAREHOUSE_BASE = UPath(os.environ.get("WAREHOUSE_BASE", "./warehouse"))
```

Both `assets.py` and `definitions.py` import `WAREHOUSE_BASE` from here, so the asset bodies write to the same root the `ParquetIOManager` is configured with. The env-var override is the natural test seam: `pytest` sets `WAREHOUSE_BASE` to a tmp dir via `monkeypatch.setenv` (plus `importlib.reload(paths_mod)`) before importing the asset module, and both layers honor it.

`paths.py` is the universal-import file for the package — every other module reaches it on first import. Putting `load_dotenv()` here means a single line covers both `dagster dev` and `pytest` without a `pytest-dotenv` fixture or a duplicate call in `definitions.py`.

The default `./warehouse` matches the local-warehouse interview answer. Remote-warehouse and staging answers from interview 05 swap the default at scaffold time — `os.environ.get("WAREHOUSE_BASE", "s3://bucket/prefix/")` for S3, `"./warehouse_staging"` for the wire-it-yourself path. Don't add a second resource for the path; one constant, two readers.

**When interview 01 picked a URL or local-file CSV upstream**, add a second constant — `SOURCE_CSV` — alongside `WAREHOUSE_BASE` (its default is the URL for URL upstreams, the user's real file path for local-file CSV):

```python
SOURCE_CSV = os.environ.get(
    "SOURCE_CSV",
    "https://data.example.gov/resource/foo.csv?$limit=2000",  # the user-supplied URL
)
```

`raw_addresses` reads `SOURCE_CSV` instead of having the URL hardcoded inline. The test seam is the same as `WAREHOUSE_BASE` — `conftest.py` monkeypatches it to `data/sample.csv` so the smoke test stays offline. Don't add a Resource for the upstream URL either; the constant-plus-env-var pattern keeps both layers (production code and tests) honest without ceremony.

**URL upstream + partitions → `SOURCE_CSV` becomes a URL template, not a fixed URL.** When the asset is partitioned (interview 02 = year/month/day), the partition window should be pushed into the source URL so each partition's materialization pulls only its window — not the full slice every time. For Socrata sources this means using `$where` parameter substitution:

```python
SOURCE_CSV_TEMPLATE = os.environ.get(
    "SOURCE_CSV_TEMPLATE",
    "https://data.example.gov/resource/foo.csv?"
    "$where=created_date >= '{start}' AND created_date < '{end}'"
    "&$limit=50000",
)
```

The asset interpolates `start` and `end` from `context.partition_key_range` (or `context.partition_time_window` for time-partitioned assets) before passing the URL to `read_csv_auto` — and **percent-encode the query string when you do.** Interpolating `$where=... '{start}'` leaves literal spaces and single-quotes in the URL; handed raw to the DuckDB reader they can break the SQL string literal or get bounced by the server as a malformed request (HTTP 400). Encode just the query portion, keeping the param delimiters literal:

```python
from urllib.parse import quote
base, _, qs = url.partition("?")
url = base + "?" + quote(qs, safe="=&$")
```

This bit a live test: one scaffold encoded the query string and materialized, a sibling against the same kind of Socrata source skipped it and 400'd. The exact safe-set varies by source, so treat this as the *shape* — encode the query string — not a fixed recipe. For non-Socrata sources (or any URL that doesn't support server-side filtering), the asset re-pulls the full slice per partition and DuckDB-filters — name the fallback in a comment and flag the cost: "this URL doesn't support server-side filtering; each partition re-downloads the full N rows. Consider a one-time cache step if N is large."

For parquet or existing-Dagster-asset upstreams, skip `SOURCE_CSV` — those paths land in `definitions.py`. **Local-file CSV upstreams use `SOURCE_CSV` too**, exactly like URL upstreams — its default is the user's real file path rather than a URL, and that constant is what gives the smoke test its offline seam (`conftest.py` monkeypatches it to the sliced `data/sample.csv`). Don't hardcode the local path in the asset body; that leaves the test with no override and runs the smoke test against the user's full file.

## `src/<pkg>/normalize.py`

Source: `concepts/01-normalization-and-hashing.md`.

The seven-step regex pipeline from the concept doc:

1. Uppercase.
2. Strip trailing `.0` on integer-looking tokens (before step 4, or `4400.0` becomes `4400 0`).
3. Replace `&` with ` AND `.
4. Replace punctuation (`. , ; : #`) with a space, anywhere in the string.
5. Abbreviate directionals (`WEST` → `W`, etc.) against a fixed table.
6. Substitute USPS street-type abbreviations against the fixed table.
7. Collapse internal whitespace and strip surrounding whitespace.

Steps 5 and 6 are `\b`-anchored regex substitutions, not a split on spaces: a split misses `AVE.` and `W.`. Compose the steps in a `normalize_address(raw: str) -> str` pipeline. The tables are module-level dicts; expose them as `USPS_STREET_TYPES` and `DIRECTIONS` so the user can override or extend them without forking the file. `reference/src/sd_ripa_geocode/normalize.py` is the worked example.

**`CITY_STATE` constant for city-scoped datasets.** If interview 01a's scan captured a city/state answer (the inline follow-up that fires when sampled addresses lack city/state context), the scaffold bakes it in as a module-level constant: `CITY_STATE = ", Chicago, IL"`. `normalize_address` appends `CITY_STATE` to the input before the regex pipeline. If 01a captured nothing (the user skipped, or the scan didn't flag the issue), the scaffold ships `CITY_STATE = ""` with a comment pointing at concepts/01's "City-scoped datasets" section so the user can fill it in later. The append is per-dataset, not per-record — see [[normalize-keys-at-api-boundary]] and concepts/01 for why this is load-bearing and why getting it wrong fails silently.

**`COUNTRY` constant for non-US datasets.** The same mechanism one level up: a forward query with no country defaults to a US reading and returns confident wrong-country matches (Vancouver, BC → Vancouver, WA at accuracy 0.95; Toronto → May, OK). The scaffold bakes a `COUNTRY` constant that `normalize_address` appends after `CITY_STATE`: `COUNTRY = ", Canada"` (or `", Mexico"`) for non-US data, `COUNTRY = ""` for US (the default — US resolves without it). Capture the country in the interview (default US; bias to a non-US country only if 00 or the data clearly indicates one). **The official client also has a native `country=` kwarg, and it is forwarded on batch requests** (verified at the wire, v1.4.0: `POST /v2/geocode?country=CA`). We keep the query-string anchor anyway, for a reason that isn't about the library: the anchor lives inside `normalize_address`, so it is part of the normalized query and therefore part of the cache key. Change the country and the hash changes, which is correct — those are different lookups that must not share a cache entry. A `country=` kwarg passed at the resource would sit *outside* the hash, so flipping it would silently serve cached results geocoded under the old country. If you do move the country to the kwarg, add it to `NormalizedQuery` in the same change. See concepts/01 "Non-US data needs a country anchor".

`normalize_query(raw, *, endpoint, append_fields=()) -> NormalizedQuery` is the entry point assets call. The `raw` input shape varies by endpoint:

- **Forward** — `raw: str` (free-text address). Run `normalize_address(raw)`; the result lands on `NormalizedQuery.address`.
- **Components** — `raw: Mapping[str, str]` (structured `{number, street, city, state, ...}`). Per-key normalize the dict's values, return a sorted tuple of `(key, normalized_value)` pairs on `NormalizedQuery.components`.
- **Intersection** — `raw: str` (e.g. `"Main St & 5th Ave"`). Split on ` AND ` after the `&` substitution, normalize each side, join. The result lands on `NormalizedQuery.address`. **When the intersection is composed from two columns** (a primary street + a `cross_street`), guard against a null/empty either side before forming the query: `"FIGUEROA ST AND None, Los Angeles, CA"` (Python `None` stringified) or `"FIGUEROA ST AND , …"` doesn't error — Geocodio confidently snaps it to the one named street's centroid, a high-accuracy *wrong* point. Skip rows missing either street (let them land unmatched) or fall back to a single-street forward query; don't send a half-intersection. The LA crime burn had ~9% null `cross_street`. **And anchor the intersection to a city/state, exactly as the forward endpoint does** — a bare `"A & B"` with no locality geocodes *nationwide* and lands confidently in the wrong state: an NYC-collisions burn sent `"FLATLANDS AVENUE & MALTA STREET"` to *Maryland* at accuracy 1.0, and the worst-crash ranking filled up with MD/WA streets. Append the borough/city + state from a column on the row (collision and permit data usually carries one — `borough`, `city`) or a constant for a single-jurisdiction dataset. This is the same confidently-wrong-geocode class the `coord_crosscheck` against authoritative coordinates is built to catch — wire that check whenever the input carries its own lat/lon.
- **Reverse** — `raw: tuple[float, float]` (lat/lon). Round each to 6 decimals (~0.1 m at the equator; finer than Geocodio's response precision and stable across float-printing differences). The result lands on `NormalizedQuery.coordinates`. No string normalization runs — the `CITY_STATE` trap doesn't apply to reverse (coordinates are unambiguous).

A worked reverse-endpoint pipeline is the Chicago crime live-test scaffold: input has reliable lat/lon and block-anonymized addresses (`012XX N STATE ST`) that the regex pipeline has no rule for; reverse skips the address entirely and gets the same tract GEOID via coordinates. When the upstream supplies coordinates, reverse is usually the right answer — deterministic to normalize, fewer ways to get it wrong.

`usaddress` is **not wired by default.** The concept doc names it as the escape hatch for free-text inputs the regex pipeline can't reach. The scaffolded file imports it conditionally (under `if False:` with a comment, or behind a `try: import usaddress` block) so the user can switch it on without an extra install step. The user may have a different library they wish to use -- it is up to them to wire that in.

## `src/<pkg>/hashing.py`

Source: `concepts/01-normalization-and-hashing.md`.

`NormalizedQuery` is a frozen dataclass with one field per shape the four endpoints accept:

- `endpoint: str` — one of `"forward"`, `"components"`, `"intersection"`, `"reverse"`.
- `address: str | None` — set for forward + intersection.
- `components: tuple[tuple[str, str], ...] | None` — set for components (sorted `(key, normalized_value)` pairs).
- `coordinates: tuple[float, float] | None` — set for reverse (`(round(lat, 6), round(lon, 6))`).
- `append_fields: tuple[str, ...]` — sorted, lowercased, deduped.

Exactly one of `address` / `components` / `coordinates` is non-`None` per instance; the dispatch in `normalize_query` decides which. Keeping them as separate fields (rather than overloading one `value` field with three union types) lets the resource's `_payload` method match endpoint to field directly without re-parsing.

`query_hash(query: NormalizedQuery) -> str` returns the SHA-256 hex digest of the canonical string repr of the four fields. Boring on purpose. Don't use Python's built-in `hash()` — it's randomized at process startup and the cache would miss after every restart.

The function is callable at the resource, the asset, and the cache, per [[normalize-keys-at-api-boundary]]. Same hash function, three call sites.

## `src/<pkg>/resources.py`

`GeocodioResource(ConfigurableResource)`:

- `api_key: str`
- `max_concurrent_batches: int = 4` — starting point. The published cap is 1,000/min on pay-as-you-go (`concepts/06-api-billing.md`). Don't hard-code it: the official client hands you your account's real numbers on every response as `response.rate_limit` (`RateLimit(limit=…, remaining=…, period=…)`), so `geocode_batch` logs them and you tune from observation. Measured 2026-09-02: a 4-address batch with 2 appends decremented `remaining` by **1**, so this window counts *requests*, not lookups — which is what makes 4 concurrent batches a conservative default rather than a guess.
- `batch_size: int = 1_000` — addresses per batch. Up to 9 appends fits the 10k lookups-per-request ceiling at this size.
- `max_retries: int = 3` and `retry_backoff_seconds: float = 5.0` — `geocode_batch` retries a 429, a 5xx or a dropped connection, waiting `retry_backoff_seconds * 3**attempt` between tries (5s, 15s, 45s — enough to outlast a one-minute rate-limit window). The official client has no retry option, so this is a small loop in the resource: catch `geocodio.exceptions.GeocodioServerError` (the client raises it for a 429 and every 5xx) and `httpx.TransportError` (timeouts, dropped connections; `httpx` ships with the client). Don't retry other errors — a bad key or a malformed request fails the same way again.
- **No `api_version` field, and none in the cache hash.** The official client pins the API version internally (`/v2.2` as of 1.8.0) and its constructor takes no version kwarg — there is nothing to configure. Don't add the field back "for the cache tag": a constant the pipeline can't vary contributes nothing to a hash. The pinned version moves with the client, so a client upgrade keeps serving entries cached under the older version; clear the cache if a release changes a response path the projection reads. (v2 is Geocodio's current major and carries `stable_address_key` + `match_type` as base-result attributes, which is what this pipeline and the post's stable-key section rely on.)
- Default endpoint and appends from interview state (02). The interview captured these; the resource hardcodes them as Pydantic field defaults so the asset doesn't have to repeat them. **The appends field is `list[str]`, not `tuple[str, ...]`.** Dagster's `ConfigurableResource` config system accepts only primitives (`bool`, `int`, `str`, `float`), `list[X]`, `dict[str, X]`, and nested `ConfigurableResource` instances. Tuple types from `typing` are rejected with a non-obvious error: "Types from the typing module in python are not allowed in the config system." Module-level *constants* can still be tuples — only the resource's annotated config fields are checked.

Methods:

- `geocode_batch(queries: list[NormalizedQuery]) -> list[dict]` — one POST (retried on transient errors, above), returns one response dict per input, aligned with `queries` order.
- `geocode_concurrent(queries: list[NormalizedQuery], on_batch=None) -> list[dict]` — fans `queries` out across `max_concurrent_batches` workers, returns responses in the original order. `on_batch(chunk_queries, chunk_responses)` is called on the calling thread as each batch finishes; the asset passes its cache write here.

**Write `geocode_concurrent` so one failed batch can't discard the others.** Submit each chunk to the pool, loop over `concurrent.futures.as_completed`, and call `on_batch` for each batch that succeeds. On the first failure, remember the error, call `.cancel()` on every future so queued batches are never sent, keep looping so batches already in flight still reach `on_batch`, and raise the error after the loop. Skip futures where `future.cancelled()` is true. Wrap the loop in `try/finally` and cancel every future in the `finally` too: if `on_batch` raises (the cache write failed) or Dagster interrupts the run, the queued batches would otherwise still be sent and billed with nothing storing them. Two traps: `pool.map` re-raises on the first failure and drops every other batch's responses; and `pool.shutdown(cancel_futures=True)` inside the loop never wakes `as_completed`, so the loop hangs — cancel the futures one by one instead.

Both wrap Geocodio's official [`geocodio-library-python`](https://pypi.org/project/geocodio-library-python/) (imports as `from geocodio import Geocodio`), not a hand-rolled `requests` client. See `concepts/06-api-billing.md` for the rate-limit math.

### Constructing the client

Pin the literal `_client()` call; don't leave the model to reinvent it each run. The constructor takes the key and nothing else this pipeline needs:

```python
def _client(self) -> Geocodio:
    # Fail early with an actionable message rather than letting an empty key
    # reach the API as an opaque 401 — or, under VCR replay, surface as a
    # confusing cassette-matching error. EnvVar resolves a set-but-empty var
    # (a blank `GEOCODIO_API_KEY=` line in .env) to "", which otherwise
    # passes through silently.
    if not self.api_key or not self.api_key.strip():
        raise ValueError(
            "GEOCODIO_API_KEY is missing or empty. Set it in your environment "
            "or .env file (GEOCODIO_API_KEY=your_key). Get a key at "
            "https://dash.geocod.io/apikey."
        )
    return Geocodio(api_key=self.api_key)
```

**The empty-key guard matters because construction is lazy.** `dagster definitions validate` builds the resource but never calls `_client()`, so a blank `.env` line validates clean and dies on the first real geocode — where what the user sees is a 401, or a VCR match error naming neither the key nor the file. Raise where the message can say what to set.

The full signature is `Geocodio(api_key, hostname="api.geocod.io", single_timeout=None, batch_timeout=None, list_timeout=None, verify_ssl=True)`. `hostname` is the seam if you front the API with a proxy; the three timeouts are worth setting on large batches. **There is no `version` kwarg** — the API version (`/v2.2` as of 1.8.0) is pinned inside the client.

**Endpoint dispatches to two client methods.** Forward, components, and intersection all use `client.geocode(payloads, fields=...)`; reverse uses `client.reverse(payloads, fields=...)`. The payload shape varies by endpoint:

- Forward / intersection — `payloads: list[str]` (the normalized address strings from `NormalizedQuery.address`).
- Components — `payloads: list[dict]` (per-query dicts assembled from `NormalizedQuery.components`).
- Reverse — `payloads: list[tuple[float, float]]` (pass `NormalizedQuery.coordinates` through unchanged). Don't stringify to `"lat,lon"`; the client formats the tuple itself.

Add a small `_payload(query)` helper on the resource that branches on `self.endpoint` and returns the right shape, then pick the client method (`geocode` vs `reverse`) the same way.

**Always pass a *list*, even for one query.** The argument type decides the request mode, and the two modes behave differently in ways that matter:

| | `client.geocode([addr])` — batch | `client.geocode(addr)` — single |
|---|---|---|
| HTTP | `POST /v2.2/geocode` | `GET /v2.2/geocode?q=…` |
| no match | returns a result with `matched=False` | returns a result with `matched=False` (1.8.0+; earlier versions raised `InvalidRequestError`) |
| empty query | returns a result with `matched=False` | **raises `InvalidRequestError`** |
| `country=` | forwarded (`POST …?country=CA`) | forwarded |

Never write `payloads[0]` as a one-element shortcut. A single empty query would then raise instead of returning data (as would any other input-error 422), and one bad row would kill the whole asset — the exact failure this pipeline exists to survive. `geocode_batch` always hands the client a list.

**`fields` is forgiving now — pass `fields=list(self.default_fields)` anyway.** Under pygeocodio an empty append list collapsed to `None` raised `TypeError: can only join an iterable` on the first real call, and a live NYC-collisions run died on it. The official client accepts `[]`, `None`, and an omitted argument identically (verified 2026-09-02), so the trap is gone. Keep the explicit `list(...)` regardless: it costs nothing, it keeps the resource's declared config as the single source of what gets appended, and it reads the same whether or not appends are configured.

### The response shape — return `.raw`, not the models

A batch call returns a `GeocodingResponse` with three attributes: `.results` (one `GeocodingResult` per input, position-aligned), `.raw`, and `.rate_limit`. The response itself is not a list — no `len()`, no indexing, no iteration. Go through `.results`.

**`geocode_batch` returns `[r.raw for r in response.results]` — plain dicts, not the typed models.** This looks like throwing away the best part of the official client, so here is the reasoning, because a scaffolder that doesn't know it will "improve" the code back into a bug:

> The cache stores JSON. On a cache hit the asset holds a **dict**, never a model. Returning the models from `geocode_batch` would give the projection two input shapes — models for fresh results, dicts for cache hits — and two code paths that have to agree forever, on every append-field change. One shape through cache, projection, and asset is worth more here than attribute access.
>
> If the user wants typed access, keep `.raw` in the cache and rebuild in the projection: `GeocodingResult.from_api(d)` (client 1.8.0+; `GeocodingResponse.from_api()` and `GeocodioFields.from_api()` exist too) is the inverse of `.raw`, and `from_api({})` gives a `matched=False` result. Fresh and cached results then still take one path. Don't add it unprompted — the projection reads a dozen keys.

`.raw` is **already the top result**, unwrapped — the client strips the per-input `{"input", "results"}` envelope and picks `results[0]` (Geocodio sorts by descending accuracy). Two consequences:

- **Don't reach for `response["results"]` in the projection.** That key does not exist on `.raw`. Every `geocoded_*` column would come back `None` — the expensive silent failure: at 10k+ rows you burn the API budget on a run that produces nothing.
- **An unmatched input gives `{}`**, not `None` and not `{"results": []}`. Falsy either way, so `if not r: return out` is the right guard, and the lists never drift in length.

The keys *inside* `.raw` are identical to what the old client returned at `results[0]` — `location.lng`, `accuracy`, `accuracy_type`, `formatted_address`, `stable_address_key`, and the whole `fields` tree (`census["<vintage>"]["full_fips"]`, `acs.demographics`, `acs.economics`, `congressional_districts[]`, `state_legislative_districts` as `{"house": [...], "senate": [...]}`). The projection below is unchanged from the pygeocodio era except its unwrapping preamble.

Note the typed models *do* reshape some of this — `.fields.state_legislative_districts` is a flat list with a `.chamber` attribute rather than a house/senate dict. That reshaping applies only to the model, never to `.raw`. Read one or the other; don't mix paths from both.

**Two more client behaviors worth knowing (both verified 2026-12-11, v1.8.0):**

- **A dict argument is either address *components* or a keyed batch.** The client reads a dict as one structured address only when every key is a component name (`street`, `city`, `state`, `postal_code`, …) and every value is a plain string. Any other dict is a keyed batch: `client.geocode({"row-7": "123 Main St"})` and `{"row-7": {"street": …}}` both work from 1.8.0 (earlier versions failed on both), and each result carries the caller's id as `result.key`. The scaffold still sends a list and aligns rows positionally — see the projection's alignment note — because `.raw` doesn't carry the key. Don't pick row ids that are all component names.
- **A coarse no-match is a *low-accuracy wrong match* in batch mode, not an error.** `100 Queen St W, Toronto` comes back as `Toronto, OH 43964`, single or batch — `accuracy_type="place"`, accuracy 0.5, `matched=True`. Adding `country="CA"` does not change it. This is why `accuracy_type` gating matters more than the `matched` flag: `matched` is true, the row is populated, and only the coarse `place` type reveals that the pipeline just put a Canadian address in Ohio. See concepts/04's coarse-fallback check.

`DuckDBResource` from `dagster_duckdb` is wired in `definitions.py` (layout-specific). Its connection string points at a local DuckDB file under `./warehouse/duckdb.db`. The asset bodies call `with duckdb.get_connection() as con:` per the dagster_duckdb convention.

## `src/<pkg>/cache/`

Three files: `__init__.py`, `protocol.py`, and one backend module (`sqlite.py`, `duckdb.py`, or `remote.py`) chosen from interview state.

### `cache/protocol.py`

Source: `concepts/03-cache-policy.md`.

Six-method Protocol, `runtime_checkable`:

```
class GeocodingCache(Protocol):
    def get(self, key: str) -> dict | None: ...
    def get_many(self, keys: Sequence[str]) -> dict[str, dict]: ...
    def put(self, key: str, query: NormalizedQuery, response: dict) -> None: ...
    def put_many(self, items: Sequence[tuple[str, NormalizedQuery, dict]]) -> None: ...
    def delete(self, key: str) -> None: ...
    def iter_responses(self) -> Iterator[dict]: ...
```

`get_many` and `put_many` are the load-bearing pair. Per-row I/O is fine at hundreds of rows; at tens of thousands the bulk methods are the difference between a coffee break and an afternoon. Chunk size constant is 5,000.

### `cache/sqlite.py` (if interview picked SQLite)

`SQLiteGeocodingCache(GeocodingCache)`. Single table: `(key TEXT PRIMARY KEY, query JSON, response JSON, created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP)`. WAL mode on first connect. Add-only by default — `put` ignores conflicts on `key`. Explicit invalidation goes through `delete(key)` / `iter_responses()` directly; the scaffold ships no cache CLI (see `concepts/03` for the four invalidation models and which primitive each one needs).

### `cache/duckdb.py` (if interview picked DuckDB)

`DuckDBGeocodingCache(GeocodingCache)`. Same shape as SQLite but the table lives in a DuckDB file. The user picked this if they wanted one fewer backend in the stack — emphasize in the docstring that the cache and the warehouse are still separate concerns even when they happen to share a backend type.

### `cache/remote.py` (if interview picked Remote / shared)

`RemoteGeocodingCache(GeocodingCache)`. Stub: each method has the right signature, a docstring, and a `raise NotImplementedError("wire your backend here")`. Add a top-of-file comment with implementation hints: PostgreSQL via `psycopg`, Redis via `redis.Redis`, S3 with key-lookups via `boto3`. The Protocol guarantees the asset code doesn't change.

### `cache/__init__.py`

Re-export the Protocol and the chosen backend. So `from <pkg>.cache import GeocodingCache, SQLiteGeocodingCache` works.

## `src/<pkg>/storage.py`

Source: `concepts/07-analytical-surface.md`.

`ParquetIOManager(UPathIOManager)`:

- `extension = ".parquet"`
- `dump_to_path(context, obj: UPath, path: UPath) -> None` — the asset has already written the parquet via DuckDB `COPY TO`; this method just confirms the path is where Dagster expects it. No-op body, possibly with a `_ = obj` to silence linters.
- `load_from_path(context, path: UPath) -> UPath` — return the path itself, not a loaded object. Downstream assets open DuckDB and read from the path.

Partition layout: `<base_path>/<asset>/<partition>.parquet`. `<base_path>` is the warehouse choice from interview state — `./warehouse` for local, `s3://bucket/prefix/` (etc.) for remote, `./warehouse_staging` for the "wire-it-yourself" path.

The IOManager doesn't load DataFrames. That's the whole point — the asset body owns the read, with DuckDB, on the columns it actually needs.

`UPathIOManager` imports from the top-level package: **`from dagster import UPathIOManager`** (public since Dagster 1.x). Don't reach into `dagster._core.storage.upath_io_manager` — the private path works today but isn't a stable contract.

## `src/<pkg>/duckio.py` — only when interview 05 picked a remote warehouse (S3/GCS/Azure)

Two helpers every DuckDB body shares once the warehouse is remote. Skip this module entirely for a local `./warehouse`; the bare `con.execute(...)` paths below are correct for local and the file would be dead weight.

```python
def ensure_remote_io(con) -> None:
    """Bootstrap a DuckDB connection for remote (S3) read/write.

    httpfs is the transport; the `aws` extension + an s3 secret using the AWS
    SDK credential chain (ambient profile / env vars / instance role) are the
    auth. httpfs ALONE issues anonymous requests and S3 returns HTTP 403 — the
    guard must configure credentials, not just load the extension.
    """
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL aws; LOAD aws;")
    con.execute(
        "CREATE OR REPLACE SECRET warehouse_s3 "
        "(TYPE s3, PROVIDER credential_chain, REGION '<bucket-region>');"
    )

def warehouse_path(base, *parts) -> str:
    """Compose `base / parts...` as a string for read_parquet / COPY TO.

    UPath division, NOT f-string interpolation: an `S3Path` keeps a trailing
    slash, so `f"{base}/{name}.parquet"` yields `s3://bucket//name.parquet` — a
    DIFFERENT key on S3 than `base / name`. POSIX collapses the `//`, so the
    f-string form passes locally and only diverges on a remote warehouse.
    """
    p = base
    for part in parts:
        p = p / part
    return str(p)
```

**Two traps this encodes, both invisible until you run against real S3** (verified by the SD RIPA live test, 2026-06-01):

- **`INSTALL httpfs; LOAD httpfs;` alone → HTTP 403.** It issues *anonymous* requests; the first `COPY ... TO 's3://...'` fails `Forbidden`. You also need the `aws` extension and a `credential_chain` secret so DuckDB picks up the ambient AWS credentials. **Never hardcode keys** — `credential_chain` reads the same profile/env/role the rest of the host uses.
- **Compose remote paths with UPath division, never f-strings.** `WAREHOUSE_BASE` is a `UPath`; an `S3Path` keeps a trailing slash, so `f"{WAREHOUSE_BASE}/geocoded/{key}.parquet"` double-slashes the S3 key and reads/writes the wrong object. The per-asset *write* paths usually already use division (`WAREHOUSE_BASE / "geocoded" / f"{key}.parquet"` — correct); the **read paths are where the f-string creeps in** — the check factories, the analytical assets' glob (`f"{WAREHOUSE_BASE}/geocoded/*.parquet"`), and the cartography reads all tended to interpolate. Route every one through `warehouse_path` — e.g. `warehouse_path(WAREHOUSE_BASE, "geocoded", "*.parquet")` for the glob (UPath treats `*.parquet` as a plain segment; DuckDB does the globbing).

**This applies everywhere DuckDB touches the remote warehouse** — `assets.py` bodies, the `checks.py` factories, and the cartography assets. Each opens its own connection, so each calls `ensure_remote_io(con)` first (guarded `if str(path).startswith(("s3://", "gs://", "az://")):` so local/test runs stay offline). One bootstrap, imported everywhere; don't inline a partial `INSTALL httpfs` per body.

## `src/<pkg>/checks.py`

Source: `concepts/04-asset-checks.md`.

Four factories, each returning an `AssetChecksDefinition` configured for an asset:

- `accuracy_floor_check(asset, *, floor=0.8, max_below_pct=5.0)` — runs `SELECT 100.0 * AVG((geocoded_accuracy < {floor})::DOUBLE) FROM read_parquet('<asset path>')`. Default floor is 0.8 (street-level expectation); the interview captured the accuracy floor answer from 02 and the factory call site uses that value.
- `unmatched_rate_check(asset, *, max_unmatched_pct=2.0)` — `SELECT 100.0 * AVG((accuracy_type = 'unmatched')::DOUBLE) FROM read_parquet(...)`. The boolean **needs the `::DOUBLE` cast** — DuckDB rejects `AVG(BOOLEAN)` with a binder error (`accuracy_floor_check` one line up already casts; keep the two consistent). On the threshold: **2% is aspirational and almost certainly wrong for real data.** Clean municipal data runs ~4–5% unmatched (NYC 311 measured 4.3%); civic address data commonly lands 5–15%; messy user-entered higher. Ship 2% as the default anyway — it's a conservative regression tripwire, not an absolute quality bar — but the scaffolding flow must *tell the user it needs retuning* (a comment at the wiring site in `definitions.py`, a line in the post-scaffold message; see `definitions-layout.md` and `scaffolding.md`). The first real run failing this check is the check working, not a bug; the user sets it to their observed baseline + headroom afterward.
- `place_fallback_rate_check(asset, *, max_place_pct=5.0)` — `SELECT 100.0 * AVG((geocoded_accuracy_type = 'place')::DOUBLE) FROM read_parquet(...)` (same `::DOUBLE` cast as above). Counts city/place-centroid fallbacks — the blank-block/street rows that snap to the city center. **Keep this separate from `accuracy_floor_check`, don't fold it in:** a `place` match often scores *above* the floor, so the accuracy check misses it — SD RIPA ran 18.2% `place` against only 7.0% below 0.8. These rows match (so `unmatched_rate` is clean too), pile up on one map point, and carry a meaningless tract. Same "aspirational default, retune to baseline" caveat as `unmatched_rate_check` — block-level sources legitimately run high. Wire it whenever the upstream is composed/block-level addressing; it's the canonical fifth check.
- `append_fields_schema_check(asset, *, required_columns, sentinel_check_columns=(), max_null_pct=5.0)` — one `SELECT COUNT(*) FILTER (WHERE <col> IS NULL)` per required column. `required_columns` derives from the appends picked in interview 03; the factory call site passes the list. The `COUNT(*) FILTER` form is canonical here — if you instead reach for `AVG(<col> IS NULL)`, it needs the same `::DOUBLE` cast as `unmatched_rate_check` or it hits the `AVG(BOOLEAN)` binder error. **Numeric ACS columns also need a sentinel guard.** Census jam-values (`-666666666` = unavailable, and the `-999999999` family) come through the ACS append *raw* — non-null, so the `IS NULL` count waves them through, but semantically null and poison to any downstream mean/median (the Chicago food live-test measured 11.6% of `median_income` carrying `-666666666`, dragging the raw median from $81k to $91k once excluded). For each column in `sentinel_check_columns`, also `COUNT(*) FILTER (WHERE <col> < 0)` and fold it into the same tolerance; wire the numeric ACS columns there whenever ACS appends are requested. Validated against the Chicago food live-test (2026-05-31).
- `expected_behavior_check(asset, *, known_answers_csv, join_key, invariants=None)` — LEFT JOINs a small known-answer CSV against the asset's parquet on `join_key` and asserts each invariant. Invariants are SQL boolean expressions the user writes; default to an empty list (the check passes vacuously when there's nothing to assert). **Strip `#`-prefixed and blank lines from the CSV before DuckDB reads it** — the scaffolded `known_answers.csv` stub uses `#` for explanatory comments (see the section below), and DuckDB's CSV sniffer reads comment lines as data and trips on the column-count mismatch. Easiest shape: read the file in Python, write a comment-free copy to `<csv>.clean`, then `read_csv_auto('<csv>.clean')` in the JOIN. (The CSV ships as a header-only stub from the scaffold — the check passes vacuously on it.)

Each check's body opens DuckDB, runs **one** SELECT against `read_parquet(<asset path>)`, returns an `AssetCheckResult`. **No `pd.read_parquet` of the asset's output. No pandas aggregation.** The SQL form is faster, scales with the warehouse, and reads more honestly — `AVG(geocoded_accuracy < floor)` is the question; `df["geocoded_accuracy"].fillna(0) < floor` is ceremony.

The `_materialization_path_for(asset)` helper resolves the parquet path the check reads. **Checks run unpartitioned** — don't pass `partitions_def` to an `@asset_check` (it's a not-for-production Dagster preview API that warns on every run). So the helper validates the whole surface in one pass: glob `<base>/<asset>/*.parquet` when the asset is partitioned (`asset.partitions_def is not None`), single `<base>/<asset>.parquet` when it isn't. Compose via `warehouse_path` (UPath division), never an f-string — an `S3Path` trailing slash would double-slash the key. The trade-off is aggregate-not-per-partition results; opt back into per-partition checks only if you need the granularity and accept the preview warning.

**Impossible-location (point-in-jurisdiction) checks ride on `expected_behavior_check`, not a separate factory** — and only when interview 04 shipped polygons. The boundary is the scoped cartography polygon set dissolved to one shape; the invariant is a buffered `ST_Within` (see `concepts/04-asset-checks.md` for the recipe and the "outside is not wrong" caveat). The check body needs `INSTALL spatial; LOAD spatial;` (the scaffold already loads it when polygons are on). Skip it for national datasets — no single meaningful boundary — and when 04 = lat/lon only.

## `checks/known_answers.csv`

Header-only stub the user fills in to enforce expected-behavior invariants. Scaffold writes:

```
# Replace this stub with rows of known answers. The expected_behavior_check
# (concepts/04) LEFT JOINs this CSV against the geocoded parquet on the
# join key; invariants reference both p.* (parquet) and k.* (CSV) columns
# as SQL boolean expressions.
<join_key>,<expected_column_1>,<expected_column_2>
```

`<join_key>` is the primary key from interview 01a's scan (`case_number`, `incident_id`, etc.). The example column names are placeholders; the user picks columns whose values they want to assert against. Also emit `checks/.gitkeep` so the directory ships even when the CSV is empty.

The check passes vacuously on the empty stub: LEFT JOIN returns zero CSV rows, invariants that don't reference `k.*` still fire against the parquet rows alone. Scaffold materializes green on first run without forcing the user to write known-answers up front.

## `src/<pkg>/assets.py`

Four base assets, plus analytical assets conditional on interview state. The base shape: `raw_addresses` (tabular upstream only) → `normalized_addresses` → `geocoded` → optional analytical assets.

**`context` stays untyped in every `@asset` AND `@asset_check` signature.** Dagster validates the `context` parameter's annotation by *class identity* against a fixed allowlist (`AssetExecutionContext`, `AssetCheckExecutionContext`, `OpExecutionContext`, etc.). Under `from __future__ import annotations` (PEP 563), the annotation is a *string*, not a class — so the check fails with a self-contradictory error: "must be AssetExecutionContext, but you used AssetExecutionContext." Leave the parameter bare in both decorators — `def geocoded(context, upstream: UPath, ...)` and `def accuracy_floor_check(context, ...)`. Type the resource and data params freely; just not `context`. The trap fires for `@asset_check` even when `@asset` is clean (both decorators use the same identity check on the context allowlist).

**Pin the non-obvious imports — `DuckDBResource` is NOT in the `dagster` namespace.** Every asset and check body annotates `duckdb: DuckDBResource`, but it lives in the separate `dagster-duckdb` package: `from dagster_duckdb import DuckDBResource`. Guessing `from dagster import DuckDBResource` raises `ImportError`, and it bites every file that takes the resource at once — `assets.py`, `checks.py`, the cartography assets, `definitions.py`, and `test_smoke.py`. The `assets.py` import header is:

```python
import pyarrow as pa
from dagster import MetadataValue, ResourceParam, StaticPartitionsDefinition, asset
from dagster_duckdb import DuckDBResource
from upath import UPath
# plus the <pkg> modules each asset uses: paths (SOURCE_CSV/WAREHOUSE_BASE/
# CENSUS_VINTAGE/VALID_YEARS), cache, hashing, normalize, resources, duckio.
```

The same `from dagster_duckdb import DuckDBResource` line belongs at the top of `checks.py` and the cartography module — anywhere a body annotates the resource. (`dagster-duckdb` is already in the dep list; the import is what's easy to fumble.)

**Output paths come from `WAREHOUSE_BASE`, never a hardcoded `UPath`.** Every asset that writes parquet imports `from <pkg>.paths import WAREHOUSE_BASE` and composes `out = WAREHOUSE_BASE / "<asset-name>.parquet"`. Hardcoding `UPath("./warehouse/<asset>.parquet")` looks the same on a local default run, but the `ParquetIOManager`'s `base_path` swap (S3, staging, tmp dirs for tests) is then decorative — the IOManager moves but the asset doesn't follow. The two have to agree by construction, and `WAREHOUSE_BASE` is the shared source.

**Asset bodies own the partition-aware path composition.** Because the IOManager's `dump_to_path` is a no-op, the asset has to write where Dagster expects — `<base>/<asset>/<partition>.parquet` when partitioned, `<base>/<asset>.parquet` when not. One-line branch on `context.has_partition_key`; `raw_addresses`, `normalized_addresses`, and `geocoded` use it; analytical assets are always unpartitioned.

**Every path-returning asset declares `io_manager_key="warehouse"` — `raw_addresses` and `normalized_addresses`, not just `geocoded`.** These assets return a `UPath`. Under the default IOManager that path is *pickled* into Dagster's run storage; materialize a downstream asset in a separate process and that storage is gone, so the next asset dies with `FileNotFoundError` on the pickle — not the parquet, which is sitting safe in the warehouse. The `warehouse` `ParquetIOManager` instead recomputes the deterministic path on load (`load_from_path` returns the `UPath` unchanged), so it survives across runs. Inside one `dagster dev` session the pickle happens to persist and the gap hides; it surfaces the first time someone materializes `geocoded` (or `normalized_addresses`) on its own — the normal per-asset workflow. Wire all three the same way.

### `raw_addresses` — CSV upstream only

Only generated when interview 01 picked Tabular file or URL. Skipped for parquet or existing-asset upstreams.

```
from <pkg>.paths import SOURCE_CSV, WAREHOUSE_BASE   # SOURCE_CSV for URL or local-file CSV

@asset(io_manager_key="warehouse")
def raw_addresses(context, duckdb: DuckDBResource) -> UPath:
    if context.has_partition_key:
        out = WAREHOUSE_BASE / "raw_addresses" / f"{context.partition_key}.parquet"
    else:
        out = WAREHOUSE_BASE / "raw_addresses.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        # Load httpfs only when the source is actually a URL — keeps the test
        # path (data/sample.csv via SOURCE_CSV monkeypatch) offline.
        if str(SOURCE_CSV).startswith("http"):
            con.execute("INSTALL httpfs; LOAD httpfs;")
            # Bypass DuckDB's HEAD-probe-then-ranges pattern. Some sources
            # (e.g. data.cityofnewyork.us Socrata endpoints) respond very
            # slowly to HEAD or return Content-Length: 0, which times the
            # read out before the body ever streams. force_download grabs
            # the whole file in one GET. Cost: re-pulls per materialization,
            # cheap at this scale; for partition-rewriting URL templates
            # the per-partition pull is what you wanted anyway.
            con.execute("SET force_download=true")
        con.execute(f"""
            COPY (SELECT * FROM read_csv_auto('{SOURCE_CSV}'))
            TO '{out}' (FORMAT PARQUET)
        """)
    return out
```

For URL and local-file CSV upstreams alike, the asset reads `SOURCE_CSV` from `paths.py` (see that section above) — the env-var override is the same offline seam for both, letting tests point at the sliced local fixture. Only the default differs: the URL for URL upstreams, the user's real path for local files. The `httpfs` `INSTALL`/`LOAD` is conditional on `SOURCE_CSV` starting with `http`, so the local-file and offline-fixture paths don't pay the extension cost.

**Live URL upstreams are wobbly substrate for testing.** Socrata in particular (most US city open-data portals) has uneven HEAD/range behavior and silently-deprecated resource IDs that 404 with no redirect. Prefer **local CSV fixtures** for any test scaffold the user expects to exercise reliably — pre-stage a 1k–2k row sample in `data/` and point `SOURCE_CSV` at it. The URL upstream is for the production path; the test path stays local. (Verified empirically against `data.cityofnewyork.us` and `data.sfgov.org` in the 2026-05-29 live test sweep.)

For Excel (`.xlsx`/`.xls`) and TSV inputs, swap `read_csv_auto(...)` for the right DuckDB reader (`read_xlsx(...)` after `INSTALL excel; LOAD excel;`, or `read_csv(..., delim='\t')`). DuckDB's Excel reader is the **`excel`** extension — there is no `xlsx` extension (`INSTALL xlsx` 404s on current DuckDB). The format-detection ladder lives in interview 01's branch rules.

**Read identifier-like columns as `VARCHAR` — `read_csv_auto`'s type sniffer drops leading zeros.** A ZIP, FIPS code, phone number, or zero-padded account id is digits but not a *quantity*; the sniffer reads it as `BIGINT` and `02134` silently becomes `2134`. That's wrong everywhere and invisible until someone joins on it or geocodes it — and it's lossy at the ingest layer, which [[preserve-raw-at-ingest]] forbids. When interview 01a's scan flags an identifier-like column (it reports ZIP/FIPS/phone-shaped columns), pin its type instead of letting the sniffer guess:

```sql
-- read_csv_auto, but force the identifier columns to text
SELECT * FROM read_csv_auto('{SOURCE_CSV}', types={{'zip': 'VARCHAR', 'fips': 'VARCHAR'}})
```

Pin only the flagged columns, not `all_varchar=true` — blanket-stringifying the whole file throws away the genuinely-numeric columns' types and pushes the cast cost downstream. If the scan flagged nothing identifier-shaped, the bare `read_csv_auto` is fine. (The `types=` dict lives inside the same f-string that interpolates `{SOURCE_CSV}`, so its braces double to `{{ }}` to survive as literal braces — exactly as the `_miss_query` and JOIN f-strings elsewhere in this template do.)

**Most CSVs are UTF-8 — leave `read_csv_auto` on its default; only fall back to `encoding=` when it actually chokes. Do NOT add `encoding='latin-1'` defensively.** It is not a safe superset: DuckDB validates the bytes and *rejects a UTF-8 file* under it (`Invalid Input Error: File is not latin-1 encoded`), so hardcoding it breaks the common case — any file with UTF-8 accents (`é`, `ñ`), i.e. most international data (verified, DuckDB 1.5.3). `read_csv_auto` assumes UTF-8 and aborts on the first non-UTF-8 byte (`Invalid unicode (byte sequence mismatch) detected. This file is not utf-8 encoded.`), so latin-1 belongs only in an `except`, never as a parameter you always pass:

```python
try:
    con.execute(f"COPY (SELECT * FROM read_csv_auto('{SOURCE_CSV}')) TO '{out}' (FORMAT PARQUET)")
except duckdb.InvalidInputException:   # '…not utf-8 encoded' → exported-from-Excel / scraped
    con.execute(f"COPY (SELECT * FROM read_csv_auto('{SOURCE_CSV}', encoding='latin-1')) TO '{out}' (FORMAT PARQUET)")
```

Exported-from-Excel and scraped data are routinely **latin-1 / iso-8859-1 / windows-1252** — accented names, smart quotes, °/£/é in free-text columns — and that's what the `except` catches (DuckDB supports `utf-8` / `latin-1` / `utf-16`). Don't reach for `ignore_errors=true` — it silently *drops every row* with a non-UTF-8 byte, which is lossy at ingest ([[preserve-raw-at-ingest]]) and undercounts. Verified both directions: a 33,396-row McDonald's review export (latin-1) read 1 row before aborting on line 4 with the bare reader, all 33,396 with `encoding='latin-1'`; and a UTF-8 Guadalajara file with accented street names reads clean on the default but is *rejected* by an eager `encoding='latin-1'`.

`SOURCE_CSV` (or the equivalent local path) substitutes the user-supplied source from interview 01. Fall back to the bundled fixture under `data/sample.csv` if upstream = "Just give me the sample fixture" or the path resolves to empty.

### `normalized_addresses` — the pillar made visible

Between `raw_addresses` (the upstream copy) and `geocoded` (the API call), the pipeline materializes one row per upstream row that has a non-null address. The asset composes the input the geocoder should see, runs the regex pipeline against it, computes the canonical query hash, and writes parquet with everything needed to audit the normalize step from SQL.

```python
@asset(io_manager_key="warehouse")
def normalized_addresses(
    context, raw_addresses: UPath, duckdb: DuckDBResource
) -> UPath:
    if context.has_partition_key:
        out = WAREHOUSE_BASE / "normalized_addresses" / f"{context.partition_key}.parquet"
    else:
        out = WAREHOUSE_BASE / "normalized_addresses.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        rows = con.execute(f"""
            SELECT <id_column>, <address_column>
                   {extra_compose_columns}
            FROM read_parquet('{raw_addresses}')
            WHERE <address_column> IS NOT NULL
        """).fetchall()

        records = []
        for row in rows:
            composed = _compose(row)             # constant suffix or per-row
            normalized = normalize_address(composed)
            # endpoint + append_fields come from the resource, with the SAME
            # canonical transform _miss_query uses — see the consistency note below.
            q = normalize_query(
                composed,
                endpoint=geocodio.endpoint,
                append_fields=tuple(sorted({f.lower() for f in geocodio.default_fields})),
            )
            records.append({
                "<id_column>": row[0],
                "raw_address": row[1],
                "composed_address": composed,
                "normalized_address": normalized,
                "query_hash": query_hash(q),
                # plus the per-row compose inputs (borough/zip/...) when present
            })

        con.register("normalized", pa.Table.from_pylist(records))
        con.execute(f"COPY (SELECT * FROM normalized) TO '{out}' (FORMAT PARQUET)")
    return out
```

Schema (the column list flexes with what was composed):

| column | purpose |
| --- | --- |
| `<id_column>` (or row index) | join handle back to upstream; never collide on duplicate addresses |
| `raw_address` | what the source CSV had; preserve for audit |
| `composed_address` | the string sent through normalize; per-row compose or constant-suffix |
| `normalized_address` | post-regex form |
| `query_hash` | SHA-256 the cache and `geocoded` key off |
| per-row compose inputs | borough / city / zip / state — whatever the asset consumed |

**Compute `endpoint` and `append_fields` identically here and in `_miss_query` — both off the resource.** `normalized_addresses` therefore takes `geocodio: GeocodioResource` in its signature, exactly like `geocoded`. The `query_hash` written here is what the cache is keyed on; if this asset tags the hash with hardcoded coarse names (`("census", "acs")`) while `_miss_query` reconstructs from `geocodio.default_fields` (wire names like `census2023`, `acs-demographics`), the hash no longer reflects the fields actually requested. Two failure modes: changing the resource's `default_fields` (e.g. bumping the census vintage) doesn't invalidate the cache, so a stale response is served silently; and the hash and the stored query disagree about what was asked. Use the one canonical expression — `tuple(sorted({f.lower() for f in geocodio.default_fields}))` — in both places, and read the endpoint from `geocodio.endpoint`, never a hardcoded `"forward"`.

**The payload columns flex by endpoint** — this parquet has to carry whatever `geocoded`'s miss-queue rebuilds the `NormalizedQuery` from (see "endpoint-aware miss-queue reconstruction"). Forward/intersection keep `normalized_address`; **reverse** drops it and writes `source_lat` / `source_lon` (the rounded coordinates, also handy for distance cross-validation downstream); **components** writes `comp_street` / `comp_city` / `comp_state` / `comp_postal_code`. `query_hash` and the id column are constant across all four. `normalize_query` still runs per row to compute the hash — only the *carried* payload columns differ.

Why an asset and not a function call inside `geocoded`:

- **Dedup is queryable.** `SELECT count(*), count(DISTINCT query_hash) FROM read_parquet('warehouse/normalized_addresses.parquet')` answers "how many distinct API calls will fire" in one query, no Python. Surfaces the dedup-as-cost-lever signal from `concepts/06` without re-running anything.
- **Composition is auditable.** When per-row composition is in play (`concepts/01`'s "City-scoped" section), the composed string is intermediate state. Emitting it as a column lets the user SELECT a sample and see what got sent to Geocodio versus what was in the source.
- **Regex rewrites are auditable.** `WHERE composed_address != normalized_address LIMIT 20` shows what the USPS table actually did to the data — the kind of audit that catches a misclassification before $20+ of API calls confirm it.
- **Data warts surface for free.** Running this asset against any real dataset answers "what's in my data" before you commit budget — top-N most-duplicated addresses, share of street-only entries the geocoder will return unmatched for, share of rows missing the composition columns. The user explicitly chooses what to do about these signals; the asset just makes them visible.
- **Doctrine alignment.** Every other pillar of the skill is an asset (preserve raw, cache, geocoded, analytical surface). When this one wasn't, the asset graph contradicted the prose.

Wall-clock cost on real data: ~1.4s for 78k rows. The asset boundary is effectively free compared to the API call downstream.

`<id_column>` substitutes from interview 01a's scan (`stop_id`, `unique_key`, `incident_id`, etc.). The join handle has to exist so `geocoded` can attach responses to upstream rows without depending on the (possibly non-unique) address column. Three cases, in order of preference:

1. **A single unique column exists** — use it directly.
2. **No single column is unique, but a composite is** — synthesize a stable composite key, *not* `ROW_NUMBER()`. The common shape is a parent id that repeats across child rows plus a discriminator: `CAST(<parent_id> AS VARCHAR) || '-' || CAST(<child_idx> AS VARCHAR) AS <id_column>`. San Diego RIPA is exactly this — `UID` and `ID` each repeat (4,872 distinct over 5,000 rows; one incident, several people stopped, one row each) while `(ID, PID)` is unique, so the key is `ID || '-' || PID`. Check the scan: if the flagged "key" column has fewer distinct values than rows, look for the discriminator before falling through to case 3.
3. **Genuinely keyless** — emit a `row_index` from `ROW_NUMBER() OVER ()`. Last resort: a row-number key is *positional*, so it shifts if the input is re-ordered or re-sliced and can't round-trip to a known-answers CSV. Prefer a natural composite (case 2) whenever one exists.

`extra_compose_columns` substitutes from the composition decision in 01a's branch: empty when the constant-suffix path is chosen, the locality/postal-code columns when the per-row path is chosen. See `concepts/01`'s "Per-row composition" section for the two compose shapes.

Concretely, the two shapes substitute as:

**Constant-suffix shape** (`CITY_STATE` is non-empty in `normalize.py`, or no locality work needed):

```python
def _compose(row):
    return str(row[1])   # row[1] is the address column; CITY_STATE applies in normalize_address
```

**Per-row shape** (locality columns surfaced in 01a's scan; `CITY_STATE = ""` in `normalize.py`):

```python
def _compose(row):
    # row[0]=<id_column>, row[1]=address, row[2..]=locality columns
    addr, *locality = row[1:]
    parts = [str(addr)]
    # Title-case borough/city tokens; leave zip as-is; default the state.
    # Substitute the exact locality columns 01a flagged.
    for col in locality:
        if col:
            parts.append(str(col).title() if not col[0].isdigit() else str(col).strip())
    parts.append("NY")   # state defaults from 01a's follow-up or scaffold default
    return ", ".join(p for p in parts if p)
```

The per-row helper's exact body depends on which columns 01a captured — a `Borough` + `Zip` pair (NYC 311) generates the borough-then-zip-then-state shape; a `City` + `State` + `Zip` triple generates a different ordering. The scaffolder writes the helper concretely from interview state; this prose names the pattern, not the literal substitution.

`geocoded` then reads three columns out of this parquet (`<id_column>`, `normalized_address`, `query_hash`) and does the cache-lookup + API + join — see the next section.

### `geocoded` — the heart of the scaffold

> **`cache` must keep its `ResourceParam[GeocodingCache]` annotation — it is load-bearing, not decorative.** Dagster decides resource-vs-asset-input from each parameter's type: `geocodio`/`duckdb` are resources by their `…Resource` annotation, and `raw_addresses`/`normalized_addresses` are upstream assets by name. `cache` is a Protocol with no Dagster-resource type of its own, so a bare `cache` — or the annotation demoted to a trailing `# ResourceParam[...]` comment — is read as *another asset dependency*, and `dg check defs` (or `Definitions` load) fails with `DagsterInvalidDefinitionError: Input asset "cache" is not produced by any of the provided asset ops`. Keep the annotation on the parameter, and import both names: `from dagster import ResourceParam` and `from <pkg>.cache import GeocodingCache`. (Round-4 matrix: 2 of 3 components scaffolds dropped this annotation.)

```
@asset(io_manager_key="warehouse")
def geocoded(
    context,
    raw_addresses: UPath,
    normalized_addresses: UPath,
    geocodio: GeocodioResource,
    cache: ResourceParam[GeocodingCache],
    duckdb: DuckDBResource,
) -> UPath:
    if context.has_partition_key:
        out = WAREHOUSE_BASE / "geocoded" / f"{context.partition_key}.parquet"
    else:
        out = WAREHOUSE_BASE / "geocoded.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        # Filter unfillable inputs at the SQL boundary — real upstream data
        # has missing geocode input (NULL/empty addresses for forward; NULL
        # coords on anonymized rows for reverse). Only the API call skips them;
        # the LEFT JOIN at the final SELECT preserves them with NULL geocoded_*
        # cols. See concepts/04 §"What we measure, and why".
        rows = con.execute(f"""
            SELECT <id_column>, normalized_address, query_hash
            FROM read_parquet('{normalized_addresses}')
            WHERE normalized_address IS NOT NULL
              AND TRIM(normalized_address) <> ''
        """).fetchall()
        ids = [r[0] for r in rows]          # values of <id_column>, carried as the join key
        normalized_addrs = [r[1] for r in rows]
        keys = [r[2] for r in rows]         # query_hash values for the cache
        context.log.info(f"geocoding {len(rows)} rows with non-empty input")

        hits = cache.get_many(keys)
        # Dedupe misses so duplicate hashes don't pay the API twice.
        miss_map: dict[str, str] = {}
        for k, addr in zip(keys, normalized_addrs):
            if k not in hits and k not in miss_map:
                miss_map[k] = addr

        if miss_map:
            miss_keys = list(miss_map.keys())
            # _miss_query branches on geocodio.endpoint to land the payload on the
            # right NormalizedQuery field (address / coordinates / components) —
            # see "endpoint-aware miss-queue reconstruction" below. This shown
            # example is forward; miss_map's value type flexes by endpoint.
            miss_queries = [_miss_query(geocodio, miss_map[k]) for k in miss_keys]
            key_for = dict(zip(miss_queries, miss_keys))

            # Store each batch as it lands, not once at the end: a finished
            # batch is already billed, and a later batch that fails would
            # otherwise take it down with it.
            def store(batch_queries, batch_responses):
                cache.put_many([
                    (key_for[q], q, r)
                    for q, r in zip(batch_queries, batch_responses)
                ])

            responses = geocodio.geocode_concurrent(miss_queries, on_batch=store)
            hits.update(dict(zip(miss_keys, responses)))

        responses_in_order = [hits[k] for k in keys]
        # `_responses_to_arrow` labels its join column `<id_column>` (the same
        # name normalized_addresses and raw both carry) — not a literal
        # `unique_key`. One key name end-to-end; the JOIN below relies on it.
        con.register("responses", _responses_to_arrow(responses_in_order, ids, normalized_addrs))
        con.execute(f"""
            COPY (
                SELECT u.*, r.geocoded_lat, r.geocoded_lon,
                       r.geocoded_accuracy, r.geocoded_accuracy_type,
                       r.geocoded_formatted, r.geocoded_stable_address_key, ...
                FROM read_parquet('{raw_addresses}') u
                LEFT JOIN responses r ON u.<id_column> = r.<id_column>
            ) TO '{out}' (FORMAT PARQUET)
        """)
    return out
```

**LEFT JOIN, not INNER JOIN, at the final SELECT** — the missing-input filter above means some upstream rows never made it into `responses`. INNER JOIN would silently drop them; LEFT JOIN preserves the row count with NULL `geocoded_*` columns. The 17 anonymized-coord rows in a 2,000-row Chicago crime pull belong in the output parquet — downstream consumers expect 2,000 rows, not 1,983. Same shape for forward: blank-address rows survive with NULL geocodes, ready for the user to count or filter explicitly.

**For the reverse endpoint**, swap the `WHERE` clause to filter on the normalized coordinate input the upstream asset carried instead of `normalized_address`. Same LEFT JOIN doctrine downstream.

**The first two input parameters declare the Dagster dependencies.** Dagster matches asset inputs to outputs by parameter *name* (or via `AssetIn` mapping). `raw_addresses` carries every upstream column for the LEFT JOIN projection; `normalized_addresses` carries the three columns the API call and cache need (`<id_column>`, `normalized_address`, `query_hash`). Don't construct upstream paths inside the function body without an asset input or `deps=[...]` declaration; the result is disconnected nodes in the asset graph and no upstream materialization signal.

The asset signature is **path-in, path-out**. No `pd.DataFrame` in the parameters or return type. The body reads `(<id_column>, normalized_address, query_hash)` from the normalized parquet (no inline normalize loop — that work lives in the upstream asset), dedupes misses to a `dict[hash, address]` before the API call so duplicate rows don't pay the API twice, fans the misses out across concurrent batches, writes each batch to the cache as it returns, joins responses back to the upstream rows via DuckDB SQL on `<id_column>`, writes parquet. The projection lives in the SQL: pick the `geocoded_*` columns you want and add them to the SELECT.

**Endpoint-aware miss-queue reconstruction.** The hash is already in the parquet — that's enough to look up the cache. But `cache.put_many` takes `(key, query, response)` tuples for the JSON column, so the asset rebuilds the `NormalizedQuery` for the misses from the resource's `endpoint` / `default_fields` plus the *payload* that `normalized_addresses` carried forward. That payload — and the columns `geocoded` selects out of the normalized parquet — differ by endpoint. The forward code block above hardcoded `address=`, which silently sends the wrong thing for reverse and components; branch instead:

```python
def _miss_query(geocodio, payload) -> NormalizedQuery:
    fields = tuple(sorted({f.lower() for f in geocodio.default_fields}))
    kw = dict(endpoint=geocodio.endpoint, append_fields=fields,
              address=None, components=None, coordinates=None)
    if geocodio.endpoint == "reverse":
        kw["coordinates"] = payload                        # (lat, lon)
    elif geocodio.endpoint == "components":
        kw["components"] = tuple(sorted(payload.items()))  # dict -> sorted pairs
    else:                                                  # forward / intersection
        kw["address"] = payload                            # normalized address str
    return NormalizedQuery(**kw)
```

| endpoint | columns `geocoded` SELECTs from `normalized_addresses` | `miss_map` value | reconstruction |
| --- | --- | --- | --- |
| forward / intersection | `normalized_address` | the address `str` | `address=` |
| reverse | `source_lat`, `source_lon` | `(lat, lon)` tuple | `coordinates=` |
| components | `comp_street`, `comp_city`, `comp_state`, `comp_postal_code` | the components `dict` | `components=tuple(sorted(...))` |

The shown block reads `normalized_address`; the reverse and components scaffolds swap both the `SELECT` and the `miss_map` value type to match (validated against the 2026-05-31 live-test burn — Chicago crimes for reverse, FDIC banks for components). Intersection rides the forward path unchanged: it lands on `NormalizedQuery.address` exactly like forward. Light coupling to `NormalizedQuery` internals; acceptable because the only consumer is the cache layer, and the alternative (pickle the query into the parquet) is uglier.

**Join key is `<id_column>`, not the address column.** The legacy form of this asset joined responses to upstream rows on the address string — fine when addresses were unique, broken when multiple rows shared an address (the LEFT JOIN cross-products them). Joining on `<id_column>` is correct in all cases; the cost is having to surface the id column in the `normalized_addresses` parquet, which is free.

**Use `.fetchall()`, not `.fetchnumpy()`.** The plain Python tuple form needs no extra deps and is fine through the low millions of rows. `.fetchnumpy()` would require `numpy` as a dep just to materialize the column lists, and the column-oriented optimization doesn't pay for itself until tens of millions of rows. At that scale a user shouldn't be reading the whole column into Python at once anyway — bail to them with a note ("at this size, stream batches via `con.execute(...).fetch_arrow_reader(batch_size=...)` instead of pulling everything in memory") rather than scaffolding the streaming path by default.

Raw responses go to the cache verbatim (see [[preserve-raw-at-ingest]]). Projection happens in this asset, not in the cache.

`<id_column>` substitutes from interview state (01a's scan flagged it, or the user named it during the free-text follow-up). The same value substitutes in `normalized_addresses` upstream so the join key is consistent.

**Composed-address upstreams — when no single column holds the address.** Real data often splits address parts across columns: SF building permits has `street_number` + `street_name` + `street_suffix`; San Diego RIPA has `BLOCK` + `STREET` + `CITYNAME`; FEC donors has `contributor_street_1` + `contributor_city` + `contributor_state` + `contributor_zip`. Interview 01a's scan reports this as "no single address column found." Two branches when this fires:

- **Synthesize a composite in `raw_addresses`** (default for forward endpoint). The asset reads the component columns, builds an `address` column via DuckDB `CONCAT_WS(' ', ...)`, writes the result to parquet, and downstream `geocoded` reads that `address` column normally. Filter empty components inside the CONCAT — `NULLIF(TRIM(CAST(<col> AS VARCHAR)), '')` per component — so blank parts become NULL and CONCAT_WS skips them rather than producing `"3200  MARKET ST"` with the doubled space:

  ```sql
  CONCAT_WS(' ',
      NULLIF(TRIM(CAST(BLOCK AS VARCHAR)), ''),
      NULLIF(TRIM(STREET), ''),
      NULLIF(TRIM(CITYNAME), '')
  ) AS address
  ```

  When all components are NULL/blank, the result is the empty string, which the `geocoded` asset's WHERE clause filters out (per the missing-input doctrine above).

  **But partial-blank components go *low-accuracy*, not *unmatched* — and that's the failure mode to watch.** A composed address is only empty when *every* part is blank. When just some are blank — San Diego RIPA has ~14% blank `BLOCK` and ~17% blank `STREET`, but `CITYNAME` is essentially always present — `CONCAT_WS` still yields a non-empty string like `"SAN DIEGO"`, and Geocodio confidently snaps it to the city centroid: `accuracy_type='place'`, low `accuracy`, a real-but-coarse point, not an unmatched row. So for composed-address upstreams the missing-input WHERE filter catches almost nothing; the signal lives in `accuracy` / `accuracy_type`. Lean on `accuracy_floor_check` (and consider filtering low-accuracy rows out of fine-grained geographic aggregates — a city-centroid point lands in *some* tract, but not a meaningful one), and expect the default thresholds to need retuning. The SD RIPA 2024 partition ran **0.3% unmatched but 5.6% below accuracy 0.8** — 170 of 1,000 were city-centroid `place` matches — which correctly failed the default `accuracy_floor` (floor 0.8, max-below 5%).

- **Drop to the Components endpoint** when the upstream's structure aligns with Geocodio's components shape (`{number, street, city, state, zip}`) and you want Geocodio to do the address parsing. Change interview 03's endpoint to Components and emit a `dict` per row instead of a composed string. Heavier but more precise on structured-source data.

Pick (a) by default — most upstreams just need the CONCAT and the forward endpoint handles parsing fine.

The append-field column list in the SELECT derives from interview 03. Census appends bring `geocoded_tract_geoid`, `geocoded_block_geoid`, etc.; ACS appends bring `geocoded_total_pop`, `geocoded_median_income`, etc.; school appends bring `geocoded_school_district`. The `census`, ACS, and political response shapes are pinned below — **don't guess the nested paths** from the package's schema docs; the ACS leaf structure in particular fails *silently* when guessed.

**`geocoded_*_geoid` columns are the full Census GEOIDs, not the raw component codes.** Geocodio's `census` append (nested under the vintage year, e.g. `census["2025"]` — pin the vintage explicitly; see below) contains individual FIPS components (`state_fips`, `county_fips`, `tract_code`, `block_code`, `block_group`, ...) and a composed `full_fips` field. **`full_fips` is a 15-digit string**, not a nested dict — `state(2) + county(3) + tract(6) + block(4) = 15`. Slice it; don't reassemble from components:

- Tract (11-digit): `full_fips[:11]`.
- County (5-digit): `full_fips[:5]`.
- State (2-digit): `full_fips[:2]`.
- Block (15-digit): `full_fips` whole.

**Don't reassemble GEOIDs by concatenating the component fields** (`state_fips + county_fips + tract_code`). It looks equivalent and isn't: `county_fips` is the **5-digit** state+county code (`"17031"` for Cook County, IL — it already embeds the state), not the bare 3-digit county. Concatenating doubles the state prefix and produces a garbage GEOID — `"17" + "17031" + "836900"`. Verified across 100% of the FEC-WA and Chicago caches (2026-06-01): `county_fips` is 5-digit in every row, `full_fips` is present in every row. Slice `full_fips`; if it's somehow absent, leave the column NULL rather than guessing from components. **And don't write `full_fips.tract` / `full_fips["tract"]`** — the field is a string, so those raise `AttributeError` / `KeyError` at runtime. Concept-05's county-prefix filter (`WHERE tract_geoid LIKE '17031%'`) needs the full 11-digit form; the raw 6-digit `tract_code` collides across counties — there's a tract `001902` in every state.

**Pin the `census` vintage explicitly.** The bare `census` field defaults to the latest available vintage (currently `census2025`), and that default rolls forward whenever Geocodio cuts new boundaries. Cartography vintage *must* match the geocoding vintage — see `concepts/05-cartography.md` for the trap. Request `census2023` (or whatever vintage your polygon files match) by passing the year-suffixed form rather than bare `census`; `default_fields = ["census2023", "acs-demographics", "acs-economics"]` keeps the GEOID-to-polygon join honest across `census` default changes.

**Political appends (`cd`, `stateleg`) return district objects, not GEOIDs.** Unlike `census`, the political appends carry no FIPS code, so there is no `*_geoid` column to project and no polygon-join key. The response is nested and list/dict-typed:

- `fields.congressional_districts` — a **list** of district objects; take the first (`_first(...)`).
- `fields.state_legislative_districts` — a **dict** `{"house": [...], "senate": [...]}` (`house` = lower chamber, `senate` = upper); each value is a list, take the first of each.

Each district object carries `ocd_id` (the globally-unique Open Civic Data division id — it embeds the state, so it's safe to group on across a national dataset), `district_number` (an `int` for `cd`, a `str` for `stateleg` — coerce to `str` for a stable column type), and `name`. Project `geocoded_cd_ocd_id` / `_number` / `_name` and the `geocoded_stateleg_lower_*` / `_upper_*` pair; the analytical assets group by the `*_ocd_id`, never the name (`District 5` exists in dozens of states). Validated against the FDIC banks live-test (2026-05-31).

**ACS appends (`acs-demographics`, `acs-economics`) nest under human-readable metric names, not snake_case fields.** The shape is `fields.acs.<category>[<metric>]["Total"]["value"]` — `<category>` is `demographics` or `economics`; `<metric>` is a human-readable string (`"Median household income"`, `"Population by age range"`); each metric carries a `"Total"` block with a `value` and a sibling `margin_of_error`, alongside breakdown keys (`Male`/`Female`/age bands). There is **no** top-level `"Total Population"` metric — total population lives under the age-range table. The two canonical projections:

- **Total population:** `acs.demographics["Population by age range"]["Total"]["value"]` (Census table B01001).
- **Median household income:** `acs.economics["Median household income"]["Total"]["value"]` (table B19013).

Guessing this shape fails **silently**: a wrong path yields a column that is present but 100% null, so the schema looks right and nobody notices until the demographics get used downstream. `append_fields_schema_check` is what surfaces it — wire it with the ACS columns in `required_columns` whenever ACS appends are requested, and set `max_null_pct` a little above the unmatched rate (ACS legitimately nulls on suppressed tracts and unmatched rows). Validated against nyc-311-geocode-02 (2026-05-31): the guessed `acs.demographics["Total Population"]["Total Population"]` path produced 100%-null columns; the projections above took `geocoded_total_pop`/`geocoded_median_income` to 4.41% null (vs. 4.3% unmatched), median 1,375 pop / $77,542 income.

**ACS `value`s carry the Census "jam value" `-666666666`.** When the Bureau can't publish an estimate (suppressed for a small/sensitive population, or simply unavailable for the tract), the ACS API substitutes a large negative sentinel — `-666666666` is the common one; `-999999999`, `-888888888`, `-555555555`, `-333333333`, `-222222222` are the rest of the family — and Geocodio passes it straight through into `["Total"]["value"]`. This is the **worst** kind of silent failure: the column is present, non-null, and numeric, so `append_fields_schema_check` passes and the schema looks healthy — but a `SUM`/`AVG`/`MIN` over the column is now nonsense. A single `-666666666` drags an average income negative; `MIN` reports it verbatim. Population and dollar amounts are never legitimately negative, so coerce any negative `value` to `None` at projection time (the `_acs_value` helper below). Measured in the 2026-06-01 caches: the sentinel hit **2.0%** of FEC-WA income rows (11/546) and **11.7%** of Chicago's (1,089/9,337) — high enough that leaving it in visibly skews the aggregate, common enough that you will hit it on any real pull.

#### The projection — `_responses_to_arrow` and `_project_response`

The `geocoded` asset calls `_responses_to_arrow(responses_in_order, ids, normalized_addrs)` to flatten the response dicts into an Arrow table for the DuckDB JOIN. That projection is **the single most silent-failure-prone function in the pipeline** — it encodes every pinned nested path above, and a wrong path ships a 100%-null or jam-poisoned column past a green smoke test. Author it from the shape below, not from the package's schema docs. Keep only the append blocks interview 03 selected and delete the rest; the column names match what the `geocoded` SELECT and the analytical assets reference.

`CENSUS_VINTAGE` is one constant (define it in `paths.py` next to `WAREHOUSE_BASE`, e.g. `CENSUS_VINTAGE = "2023"`) read in three places — the `census<YEAR>` append in `default_fields`, the projection's `census[CENSUS_VINTAGE]` lookup, and the cartography polygon vintage — so the GEOID-to-polygon join can't drift (see `concepts/05-cartography.md`).

```python
import pyarrow as pa
from <pkg>.paths import CENSUS_VINTAGE

# Census "jam values": the ACS API substitutes large negative sentinels
# (-666666666 = estimate unavailable, plus -999999999/-888888888/...) for
# suppressed or unavailable estimates, and Geocodio passes them through.
# Population and dollars are never negative — coerce any negative to None, or
# the sentinel silently poisons every downstream SUM/AVG/MIN on the column.
def _acs_value(metric: dict | None):
    v = (metric or {}).get("Total", {}).get("value")
    return v if isinstance(v, (int, float)) and v >= 0 else None

def _first(seq):
    return seq[0] if isinstance(seq, list) and seq else None

def _project_response(response: dict) -> dict:
    """Flatten ONE Geocodio response into the geocoded_* columns.

    Pinned nested paths — do NOT re-derive them from the package docs. A wrong
    ACS path yields a present-but-100%-null column; a missing jam-value coerce
    yields a present-but-poisoned column. Both fail silently past the smoke
    test. append_fields_schema_check is the tripwire for the null case.
    """
    out = {
        "geocoded_lat": None, "geocoded_lon": None,
        "geocoded_accuracy": None, "geocoded_accuracy_type": "unmatched",
        "geocoded_formatted": None,
        # stable_address_key: Geocodio's per-address id (base result, NOT a
        # `fields` append → not in APPEND_COLS). The canonical dedup key; see
        # concepts/01 and the addresses_by_stable_key analytical asset.
        "geocoded_stable_address_key": None,
        # --- census appends ---
        "geocoded_tract_geoid": None, "geocoded_county_geoid": None,
        # --- acs appends ---
        "geocoded_total_pop": None, "geocoded_median_income": None,
        # --- political appends ---
        "geocoded_cd_ocd_id": None, "geocoded_cd_number": None, "geocoded_cd_name": None,
        "geocoded_stateleg_lower_ocd_id": None, "geocoded_stateleg_lower_number": None,
        "geocoded_stateleg_upper_ocd_id": None, "geocoded_stateleg_upper_number": None,
    }
    # `.raw` is ALREADY the top result — the client strips the per-input
    # {"input", "results"} envelope and picks results[0] (Geocodio sorts by
    # descending accuracy). Do NOT reach for response["results"] here; that key
    # does not exist and every column would come back None. An unmatched or
    # empty input gives {}, which stays the all-None row.
    r = response or {}
    if not r:
        return out

    loc = r.get("location") or {}
    out["geocoded_lat"] = loc.get("lat")
    out["geocoded_lon"] = loc.get("lng")        # Geocodio names it "lng", not "lon"
    out["geocoded_accuracy"] = r.get("accuracy")
    out["geocoded_accuracy_type"] = r.get("accuracy_type")
    out["geocoded_formatted"] = r.get("formatted_address")
    out["geocoded_stable_address_key"] = r.get("stable_address_key")  # top-level, not under fields

    fields = r.get("fields") or {}

    # --- census: slice GEOIDs out of the 15-digit full_fips string ---
    # Slice, don't concat components: county_fips is 5-digit (it already embeds
    # the state, e.g. "17031"), so state_fips + county_fips would double it.
    vintage = (fields.get("census") or {}).get(CENSUS_VINTAGE) or {}
    full_fips = vintage.get("full_fips")
    if isinstance(full_fips, str) and len(full_fips) >= 11:
        out["geocoded_tract_geoid"] = full_fips[:11]    # state(2)+county(3)+tract(6)
        out["geocoded_county_geoid"] = full_fips[:5]     # state(2)+county(3)

    # --- acs (pinned paths; _acs_value strips the jam sentinel) ---
    acs = fields.get("acs") or {}
    out["geocoded_total_pop"] = _acs_value(
        (acs.get("demographics") or {}).get("Population by age range"))
    out["geocoded_median_income"] = _acs_value(
        (acs.get("economics") or {}).get("Median household income"))

    # --- political: district objects, no GEOID; group on ocd_id, never name ---
    cd = _first(fields.get("congressional_districts") or [])
    if cd:
        out["geocoded_cd_ocd_id"] = cd.get("ocd_id")
        dn = cd.get("district_number")          # int for cd, str for stateleg
        out["geocoded_cd_number"] = str(dn) if dn is not None else None
        out["geocoded_cd_name"] = cd.get("name")
    sl = fields.get("state_legislative_districts") or {}   # {"house": [...], "senate": [...]}
    house, senate = _first(sl.get("house") or []), _first(sl.get("senate") or [])
    if house:
        out["geocoded_stateleg_lower_ocd_id"] = house.get("ocd_id")
        dn = house.get("district_number")
        out["geocoded_stateleg_lower_number"] = str(dn) if dn is not None else None
    if senate:
        out["geocoded_stateleg_upper_ocd_id"] = senate.get("ocd_id")
        dn = senate.get("district_number")
        out["geocoded_stateleg_upper_number"] = str(dn) if dn is not None else None
    return out

def _responses_to_arrow(responses, ids, normalized_addrs) -> pa.Table:
    """Row-aligned by position: responses[i] ↔ ids[i] ↔ normalized_addrs[i].
    The join column is named <id_column> — the same name `normalized_addresses`
    and `raw_addresses` carry — so the LEFT JOIN in `geocoded` lines up."""
    records = []
    for id_value, addr, resp in zip(ids, normalized_addrs, responses):
        rec = {"<id_column>": id_value, "normalized_address": addr}
        rec.update(_project_response(resp))
        records.append(rec)
    return pa.Table.from_pylist(records)
```

**Row alignment is by position, and it has to stay that way.** `responses_in_order` is rebuilt as `[hits[k] for k in keys]` in the `geocoded` asset, so it is index-aligned with `ids` and `normalized_addrs` — `zip` is correct only because all three lists came off the same `rows` in the same order. Don't reorder or filter one without the others; an unmatched address still produces an entry (an empty `{}` dict), so the lists never drift in length. `_project_response` returns the all-None row for that empty case, which the LEFT JOIN then carries through as NULL `geocoded_*` columns.

Validated against three real caches (2026-06-01): FEC-WA (forward, `census2023`+ACS, 570 responses → 100% tract/county GEOID, 93.9% income after jam coerce), Chicago food (forward, census+ACS, 9,349 → tract GEOIDs all 11-digit, income median $91,058 with no negatives), FDIC banks (components, `cd`+`stateleg`, 749 → 98.9% `cd_ocd_id`, `district_number` coerced to `str`). The blocks are independent: a forward+census+ACS scaffold keeps the census and acs blocks and deletes the political one; an FDIC-style political scaffold does the reverse. `_project_response` itself is endpoint-agnostic — it reads `results[0]`, which forward, reverse, components, and intersection all return.

### Analytical assets — when interview 04 = "Tabular only" or 04a picked geographies

The interview's cartography answer drives which analytical assets ship.

For the GEOIDs-only path or for each geography picked in 04a, ship one `stops_per_<geography>` asset. The canonical shape, with the grain-aware aggregation from interview 01b:

```
@asset(deps=[geocoded], io_manager_key="warehouse")
def stops_per_tract(context, duckdb: DuckDBResource) -> UPath:
    out = WAREHOUSE_BASE / "stops_per_tract.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    # Upstream layout follows the partition convention: `geocoded/*.parquet`
    # when partitioned, `geocoded.parquet` when not. The scaffold picks the
    # right form from interview 02.
    upstream = f"{WAREHOUSE_BASE}/geocoded/*.parquet"   # partitioned case
    # upstream = f"{WAREHOUSE_BASE}/geocoded.parquet"   # unpartitioned case
    with duckdb.get_connection() as con:
        con.execute(f"""
            COPY (
                SELECT geocoded_tract_geoid AS tract_geoid,
                       COUNT(DISTINCT stop_id) AS stop_count,
                       COUNT(*)                AS person_count
                FROM read_parquet('{upstream}')
                WHERE geocoded_tract_geoid IS NOT NULL
                  AND COALESCE(geocoded_accuracy_type, '') <> 'place'
                GROUP BY 1
                ORDER BY stop_count DESC
            ) TO '{out}' (FORMAT PARQUET)
        """)
    return out
```

Exclude `place`-accuracy rows here too. A city-only input snaps to the city centroid, and its GEOID is whichever tract or district that centroid sits in, so counting it inflates one geography with rows that belong nowhere in particular. The `place_fallback_rate` check reports how many rows this drops; the filter is harmless on reverse geocodes, which never return `place`.

`deps=[geocoded]` (not `geocoded: pd.DataFrame`) — preserves Dagster ordering without forcing the IOManager to load. DuckDB reads what the asset needs via `read_parquet(...)` against the upstream's parquet layout and writes the aggregate as parquet via `COPY ... TO`. Path-in/path-out, same as the `geocoded` asset.

A `pd.DataFrame` return here goes through Dagster's pickle IOManager — opaque to every downstream `read_parquet` call. Choropleth or dashboard assets would then either re-pickle-load (slow, runtime-locked) or re-aggregate from `geocoded/*.parquet` directly, defeating the point of the aggregate. See `concepts/07-analytical-surface.md`.

**`addresses_by_stable_key` — the dedup analytical asset.** Ship it when the data has repeated real-world addresses worth collapsing (most stop / incident / permit data does). It groups `geocoded` on `geocoded_stable_address_key` — Geocodio's per-address id — down to one row per real address: the canonical "dedupe by stable key" the post's normalization section is about. Same path-in/path-out shape as `stops_per_*`:

```
@asset(deps=[geocoded], io_manager_key="warehouse")
def addresses_by_stable_key(context, duckdb: DuckDBResource) -> UPath:
    out = WAREHOUSE_BASE / "addresses_by_stable_key.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    upstream = warehouse_path(WAREHOUSE_BASE, "geocoded", "*.parquet")
    with duckdb.get_connection() as con:
        con.execute(f"""
            COPY (
                SELECT geocoded_stable_address_key    AS stable_address_key,
                       any_value(geocoded_formatted)  AS formatted,
                       COUNT(DISTINCT <address_col>)  AS variant_count,
                       COUNT(DISTINCT <id_column>)    AS stop_count,
                       COUNT(*)                       AS person_count
                FROM read_parquet('{upstream}')
                WHERE geocoded_stable_address_key IS NOT NULL
                  AND COALESCE(geocoded_accuracy_type, '') <> 'place'
                GROUP BY geocoded_stable_address_key
                ORDER BY stop_count DESC
            ) TO '{out}' (FORMAT PARQUET)
        """)
    return out
```

`variant_count` (distinct raw inputs that folded into one key) is the headline — it quantifies the dedup. Exclude `place`-accuracy rows: address-less inputs all snap to one city centroid and would collapse onto a single bogus key. See concepts/01's "second dedup layer" and [[normalize-keys-at-api-boundary]].

**Grain branching** from interview 01b:

- `Both` (default when 01a's scan flagged duplicate-key inflation) — emit two COUNT expressions as above, ordered by the distinct-key count.
- `Just <key>_count` — `COUNT(DISTINCT <key>) AS <key>_count` only. Skip `COUNT(*)`.
- `Just row_count` — `COUNT(*) AS n` only. Skip the `DISTINCT`.
- `DIY` — emit the both-counts body verbatim with a `-- grain: pick stop_count, person_count, or both` comment above the COUNT expressions.
- 01b didn't fire (scan was skipped or came back clean) — default to `COUNT(*) AS n`, no grain question, no DISTINCT.

The `<key>` placeholder substitutes the actual column name from 01a's scan (`stop_id`, `incident_id`, etc.).

For each geography picked in 04a (tracts, ZCTAs, school districts, state legislative districts), generate the corresponding asset with the matching GEOID column from the Geocodio appends, **aliased to the bare `<geography>_geoid` name** (`geocoded_tract_geoid AS tract_geoid`). The aggregate and the polygon parquet then share one join key, so the choropleth join below is a clean `USING (tract_geoid)`. Without the alias the aggregate ships `geocoded_tract_geoid` while `tract_polygons` writes `tract_geoid`, and the choropleth join — which the stub leaves to you — trips a `BinderException` on the name mismatch.

### Cartography polygon assets — when interview 04 = "Spatial — include polygons"

Source: `concepts/05-cartography.md`.

For each polygon set picked in 04a, ship a pair: a fetch asset and a choropleth export asset.

```
@asset(io_manager_key="warehouse")
def tract_polygons(context, duckdb: DuckDBResource) -> UPath:
    # Wire your fetch here. Default: download the Census Cartographic Boundary
    # zip TO A LOCAL FILE first (urllib.request.urlretrieve, guarded by
    # `if not local_path.exists()`), then read it via /vsizip/<local_path>/<shp>.
    # DuckDB spatial's GDAL bundle does NOT support /vsicurl/ over HTTP for
    # zipped shapefiles — see concepts/05 §"Fetching the polygons".
    # Vintage must match Geocodio's census_year. When city/county-scoped,
    # filter at ST_Read time — see "City/county scope filter" below.
    ...

@asset(deps=[stops_per_tract, tract_polygons], io_manager_key="warehouse")
def tract_choropleth(context, duckdb: DuckDBResource) -> UPath:
    geojson_out = WAREHOUSE_BASE / "tract_choropleth.geojson"
    geojson_out.parent.mkdir(parents=True, exist_ok=True)
    agg = f"{WAREHOUSE_BASE}/stops_per_tract.parquet"
    polys = f"{WAREHOUSE_BASE}/tract_polygons.parquet"
    with duckdb.get_connection() as con:
        con.execute("INSTALL spatial; LOAD spatial;")
        con.execute(f"""
            COPY (
                SELECT ST_GeomFromWKB(p.geom_wkb) AS geom,   -- a real GEOMETRY column
                       p.tract_geoid, a.n, a.total_amount    -- feature properties
                FROM read_parquet('{polys}') p
                LEFT JOIN read_parquet('{agg}') a USING (tract_geoid)
            ) TO '{geojson_out}' (FORMAT GDAL, DRIVER 'GeoJSON')
        """)
    _maybe_write_pmtiles(context, geojson_out)   # see "PMTiles export" below
    return geojson_out
```

**Pass GDAL a real geometry column — never `ST_AsGeoJSON(...) AS geometry`.** The GDAL GeoJSON driver picks the `GEOMETRY`-typed column out of the SELECT and writes it as each Feature's top-level `geometry`. If you instead wrap it in `ST_AsGeoJSON(...)`, you hand GDAL a *text* column: it writes that string as an ordinary property named `geometry` and emits Features with **null** top-level geometry. The file looks plausible, but every renderer (and `tippecanoe`, which reports "0 valid geometries" and exits non-zero) rejects it. Select `ST_GeomFromWKB(p.geom_wkb) AS geom` and let the driver serialize — don't pre-stringify. (Verified against the 2026-06-01 FEC WA live test: the `ST_AsGeoJSON AS geometry` form produced 1,772 null-geometry features; the form above renders correctly.)

The fetch asset is partition-axis-agnostic — CB vintages are annual but most analyses pin one. The choropleth export asset depends on the analytical asset and the polygon asset, joins them, writes GeoJSON, then (when `tippecanoe` is on PATH) also writes PMTiles.

**Vintage matching is the trap.** Geocodio's `census_year` must equal the polygon vintage; otherwise GEOIDs collide but refer to different shapes. The stub comment in `tract_polygons` calls this out.

**PMTiles export with graceful tippecanoe degradation.** `tract_choropleth` always writes `<asset>.geojson`. When `shutil.which("tippecanoe")` returns non-`None`, it also shells out to write `<asset>.pmtiles`:

```python
def _maybe_write_pmtiles(context, geojson_out):
    if not shutil.which("tippecanoe"):
        context.log.warning(
            "tippecanoe not on PATH; wrote GeoJSON only. Install tippecanoe "
            "(https://github.com/felt/tippecanoe) to emit PMTiles for tiled "
            "web maps."
        )
        return
    pmtiles_out = geojson_out.with_suffix(".pmtiles")
    try:
        subprocess.run(
            ["tippecanoe", "-o", str(pmtiles_out), "--force",
             "-zg", "--projection=EPSG:4326",
             "-l", "tracts", str(geojson_out)],
            check=True,
        )
    except subprocess.CalledProcessError as e:
        # The GeoJSON is the primary artifact and already shipped; a tile-tooling
        # failure shouldn't fail the whole asset. Log and move on.
        context.log.warning(f"tippecanoe failed ({e}); wrote GeoJSON only.")
```

`tippecanoe` isn't a pip dep — it's a separate binary (`brew install tippecanoe` or build from source). The asset ships GeoJSON unconditionally and logs the missing-binary case so the user knows what they'd get by installing it.

**City/county scope filter.** When the dataset is city- or county-scoped (interview 01a captured `CITY_STATE`, or 00 named a single jurisdiction), filter the Census Cartographic Boundary shapefile to the relevant state + county FIPS at `ST_Read` time rather than loading every US tract:

```python
COOK_COUNTY_STATE_FIPS = "17"
COOK_COUNTY_FIPS = "031"

con.execute(f"""
    COPY (
        SELECT GEOID AS tract_geoid, ST_AsWKB(geom) AS geom_wkb
        FROM ST_Read('{shp}')
        WHERE STATEFP = '{COOK_COUNTY_STATE_FIPS}'
          AND COUNTYFP = '{COOK_COUNTY_FIPS}'
    ) TO '{out}' (FORMAT PARQUET)
""")
```

The US tract file is ~80k polygons; Cook County is ~1,300. Filtering at download time saves disk, load time, and downstream JOIN work without changing the analytical answer. The state + county FIPS pair derives from the interview context.

**Most US cities are multi-county. Use `COUNTYFP IN (...)`, not single-equality.** Chicago is the easy case (Cook County only = 17/031); NYC spans 5 boroughs = 5 counties, Houston spans 3 (Harris+Fort Bend+Montgomery), LA spans 2 (LA + Orange for "Greater LA"). Only Manhattan (36/061), SF (06/075), and a handful of single-county metros work with a literal equality. Multi-county SQL:

```python
NYC_STATE_FIPS = "36"
NYC_COUNTY_FIPS = ("005", "047", "061", "081", "085")   # Bronx, Kings, NY, Queens, Richmond

con.execute(f"""
    COPY (
        SELECT GEOID AS tract_geoid, ST_AsWKB(geom) AS geom_wkb
        FROM ST_Read('{shp}')
        WHERE STATEFP = '{NYC_STATE_FIPS}'
          AND COUNTYFP IN ({", ".join(f"'{c}'" for c in NYC_COUNTY_FIPS)})
    ) TO '{out}' (FORMAT PARQUET)
""")
```

For state-wide datasets, filter on STATEFP only and skip COUNTYFP. For national datasets, skip both — but watch the polygon count (the 80k US-tract file is the cost; render-time JOIN doesn't care). The full FIPS catalog and city → counties lookup are in concepts/05.

The interview prompts for jurisdiction scope when the dataset's city has more than one county; see [`04a-cartography-geographies.md`](../04a-cartography-geographies.md) for the follow-up question.

For 04a = "Other," emit a stub: a single asset with a `# wire your polygon source here` comment and a `raise NotImplementedError`. The user wires the custom geometry themselves.

**Polygon stubs in `assets.py` pair with commented-out entries in `definitions.py`.** When the polygon body is `...` (genuinely a stub), the matching import and `Definitions(assets=[...])` line both ship commented so the asset graph doesn't include a broken node. When the polygon body is fully implemented (the dispatch has all the inputs it needs — geography picked, scope known, vintage pinned), wire the imports and asset list live. Don't ship stubs as live nodes; don't ship implementations as commented stubs.

## `tests/conftest.py`

A small fixture that configures `pytest-vcr`: cassettes live in `tests/fixtures/cassettes/`, requests against `api.geocod.io` get recorded and replayed. The Geocodio API key is redacted to `REDACTED` so the cassettes are safe to commit — **redact the `Authorization` header, not just the `api_key` query param**, because that is where the official client puts the key. A filter aimed at the wrong place fails silently: the tests still pass, and the cassette you commit contains a live credential. Grep a freshly recorded cassette for your key after any auth-related change. The redaction lives in a `vcr_config` fixture, which **must be `scope="module"`** — pytest-vcr reads it from a module-scoped request object, and a function-scoped `vcr_config` raises `ScopeMismatch` at setup before any test runs. A sibling `vcr_cassette_dir` fixture points pytest-vcr at `tests/fixtures/cassettes/`; without it pytest-vcr writes to its default `tests/cassettes/` and the reserved (`.gitkeep`-ed) directory stays empty.

**For a partitioned pipeline the cassette is partition-specific.** The smoke test materializes one partition key, and because `geocoded` zips API responses to rows by position, the recorded request body and response count are tied to exactly that partition's rows. Pin the choice with a `SMOKE_PARTITION` constant (and the expected row count) in `test_smoke.py`, and make sure `data/sample.csv` actually has rows under that key — change which partition the test runs and you must re-record the cassette, or VCR's default method+URI match replays a stale response against a different request and the row alignment silently drifts.

`conftest.py` also redirects `WAREHOUSE_BASE` to a per-test tmp dir so the asset bodies don't write to the real project warehouse during tests. For URL upstreams, it also redirects `SOURCE_CSV` to a local fixture so the smoke test never hits the live source:

```python
import importlib
import pytest

@pytest.fixture(scope="module")
def vcr_config():
    # pytest-vcr reads this from a *module*-scoped fixture — declaring it
    # function-scoped raises ScopeMismatch at setup.
    #
    # filter_headers is the LOAD-BEARING one: the official client
    # authenticates with `Authorization: Bearer <key>`, so filtering only the
    # `api_key` query param records your real key into the cassette in
    # plaintext. Ship both — query params cover any direct/legacy call.
    return {
        "filter_headers": [("authorization", "REDACTED")],
        "filter_query_parameters": [("api_key", "REDACTED")],
    }

@pytest.fixture(scope="module")
def vcr_cassette_dir(request):
    # pytest-vcr defaults cassettes to <test-file-dir>/cassettes/. Point it at
    # the reserved tests/fixtures/cassettes/ (the dir the scaffold .gitkeeps);
    # without this the cassette lands in tests/cassettes/ and the reserved
    # directory stays empty.
    return "tests/fixtures/cassettes"

@pytest.fixture(autouse=True)
def _redirect_warehouse(tmp_path, monkeypatch):
    monkeypatch.setenv("WAREHOUSE_BASE", str(tmp_path / "warehouse"))
    monkeypatch.setenv("SOURCE_CSV", "data/sample.csv")   # URL or local-file CSV upstream
    # Force reload so paths.WAREHOUSE_BASE / SOURCE_CSV re-read the env vars,
    # then reload assets so its `from .paths import ...` picks up new values.
    import <pkg>.paths as paths_mod
    import <pkg>.assets as assets_mod
    importlib.reload(paths_mod)
    importlib.reload(assets_mod)
    yield
```

For local-file upstreams the seam is identical — the asset reads `SOURCE_CSV` (defaulting to the user's real path), and the monkeypatch above points it at the sliced `data/sample.csv`. Both upstream shapes share one seam; nothing special-cases local files.

**Import-order caveat for tests.** Because `WAREHOUSE_BASE` is a module-level constant, anything that imports the asset module *before* the fixture fires holds a stale binding. In pytest that means `from <pkg>.assets import geocoded` at the top of `test_smoke.py` runs at collection time, *before* the autouse fixture — the test then materializes the pre-reload asset and writes to the project warehouse anyway. Two shapes that respect the fixture: import the asset *inside* the test function body (after the autouse fixture has run for that test), or construct a fresh `Definitions(...)` inside the test that re-imports the reloaded asset module. The scaffolded `test_smoke.py` ships the import-inside shape.

The module-reload dance is the price of `WAREHOUSE_BASE` being a module-level constant rather than a Resource. The tradeoff: scaffold code stays simple (one import, no Resource ceremony), tests pay one reload per test plus the import-inside discipline.

## `tests/test_smoke.py`

One test: instantiate the resources, materialize `raw_addresses` (if tabular upstream), `normalized_addresses`, and `geocoded` against a tiny fixture CSV (a handful of addresses), assert the output parquet has the expected columns and row count. The three assets together cover the canonical pipeline shape; running them under one cassette catches breakage at any of the boundaries. The assets are imported *inside* the test function — not at module level — so the `_redirect_warehouse` autouse fixture has reloaded the asset module first.

**Pin this whole body, including the resource dict — never scaffold a placeholder API key.** The test has two legitimate modes: *replay* a committed cassette (offline, no key needed — `vcr_config` filters `api_key` out of the request match, so its value is irrelevant) and *record* a new one (needs a real key). A hardcoded `api_key="test-key"` looks fine in the first mode and is fatal in the second: the live API returns 403, and VCR records failures as faithfully as successes, so the 403 *becomes* the cassette. Every later run replays it, and setting a real key doesn't help until the user deletes the file by hand. Guard the record path instead — if there's no cassette *and* no key, fail with a message that says what to do:

```python
import os
from pathlib import Path

import duckdb
import pytest
from dagster import materialize
from dagster_duckdb import DuckDBResource

_CASSETTE = Path(__file__).parent / "fixtures" / "cassettes" / "test_geocoded_smoke.yaml"


@pytest.mark.vcr
def test_geocoded_smoke(tmp_path):
    # REPLAY (cassette on disk) needs no key; RECORD needs a real one. With
    # neither, fail fast — sending a placeholder key to the live API records a
    # 403 into the cassette, and that poisoned fixture outlives fixing the key.
    real_key = os.environ.get("GEOCODIO_API_KEY")
    if not _CASSETTE.exists() and not (real_key and real_key.strip()):
        pytest.fail(
            "Cannot record a cassette: GEOCODIO_API_KEY is unset/empty. Set a "
            "real key in .env (GEOCODIO_API_KEY=your_key) — get one at "
            "https://dash.geocod.io/apikey — then re-run.",
            pytrace=False,
        )

    # _redirect_warehouse autouse fixture has set WAREHOUSE_BASE and reloaded
    # the asset module — import here, not at module top, to pick up the
    # tmp-dir-pointing binding.
    from <pkg>.assets import geocoded, normalized_addresses, raw_addresses
    from <pkg>.cache import SQLiteGeocodingCache
    from <pkg>.paths import WAREHOUSE_BASE
    from <pkg>.resources import GeocodioResource
    from <pkg>.storage import ParquetIOManager

    resources = {
        # On replay the value is filtered out of the match, so the placeholder
        # is inert; on record we only get here with a real key (guarded above).
        "geocodio": GeocodioResource(api_key=real_key or "REDACTED"),
        "cache": SQLiteGeocodingCache(str(tmp_path / "cache.sqlite")),
        "duckdb": DuckDBResource(database=str(tmp_path / "duckdb.db")),
        "warehouse": ParquetIOManager(base_path=WAREHOUSE_BASE),
    }
    result = materialize(
        [raw_addresses, normalized_addresses, geocoded], resources=resources
    )
    assert result.success

    table = duckdb.connect().execute(
        f"SELECT * FROM read_parquet('{WAREHOUSE_BASE / 'geocoded.parquet'}')"
    ).to_arrow_table()
    assert table.num_rows == <fixture_row_count>
    for col in ("geocoded_tract_geoid", "geocoded_accuracy", "geocoded_accuracy_type"):
        assert col in table.column_names
```

`"REDACTED"` is the placeholder on purpose — it matches the string `vcr_config` writes into the cassette for the filtered `api_key` param, so the recorded and replayed requests read the same. It is never sent to the live API; the guard above is what makes that true.

A top-level `from <pkg>.assets import geocoded` would defeat the fixture — pytest evaluates module-level imports at collection time, before any fixture has run, and the test would hold the pre-reload binding.

**Materialize the full upstream chain, not a single asset.** `materialize([geocoded])` errors at runtime: `Input asset 'raw_addresses' is not produced by any of the provided asset ops.` Pass every asset in the chain the test exercises — `materialize([raw_addresses, normalized_addresses, geocoded], resources={...})`. The test imports all three inside the function body so the autouse fixture has reloaded them first.

**Partitioned scaffolds pass a `partition_key`.** If interview 02 picked a partition axis, the `geocoded` asset's body reads `context.partition_key` and writes to `<base>/geocoded/<key>.parquet` (per the asset template). `materialize(...)` without `partition_key=` errors. Pick the first real partition the fixture covers and pass it explicitly:

```python
result = materialize(
    [raw_addresses, normalized_addresses, geocoded],
    partition_key="2024-06-01",   # first month/day/year covered by the fixture
    resources={...},
)
out = WAREHOUSE_BASE / "geocoded" / "2024-06-01.parquet"
```

**Use `to_arrow_table()` and assert against `.column_names` / `.num_rows`. Never `.fetchdf()` or `.df()`** — those route through pandas, which routes through numpy, neither of which is in the dependency closure (and the post-#114 doctrine keeps it that way: pandas only at the small-result edge, not in tests). pyarrow already ships as a transitive dep through DuckDB; the assertion shape above pays no extra weight.

**Dagster's `Definitions` graph-introspection API.** In current Dagster `Definitions.get_asset_graph()` is renamed to `Definitions.resolve_asset_graph()`. If the smoke test asserts the asset graph loads (as a lighter alternative to a full materialize), use the current name:

```python
from <pkg>.definitions import defs
graph = defs.resolve_asset_graph()
assert "geocoded" in {key.to_user_string() for key in graph.all_asset_keys}
```

The cassette is **not** pre-recorded by the scaffold. The user runs `pytest` for the first time with a real API key; `pytest-vcr` records the cassette; subsequent runs replay from disk and never hit Geocodio. The `tests/fixtures/cassettes/.gitkeep` placeholder reserves the directory.

## `tests/fixtures/cassettes/.gitkeep`

Empty file. Reserves the directory for VCR cassettes.

## `data/sample.csv`

Generated when interview 01 picked Tabular file or URL. Three shapes depending on what the user supplied:

- **Local file** → write a small HEAD slice (header + 5–10 rows) of the user's file to `data/sample.csv`; the asset reads the real file via `SOURCE_CSV`'s default, and `conftest.py` monkeypatches `SOURCE_CSV` to this slice so the smoke test stays small and offline. Don't copy the whole file — a 75k-row "smoke" test isn't a smoke test. Slice by parsed rows, not by lines: `head` cuts multi-line quoted fields mid-record. Use `COPY (SELECT * FROM read_csv_auto('<file>', all_varchar=true) LIMIT 10) TO 'data/sample.csv' (HEADER)`, and set the test's expected row count from the slice you wrote.
- **URL** → download a small slice (5–10 rows) from the URL at scaffold time and write it to `data/sample.csv`. This is the offline-test fixture: `tests/conftest.py` monkeypatches `SOURCE_CSV` to point at this file so the smoke test never hits the live source. The production code still reads the URL via `SOURCE_CSV`'s default; only tests redirect.
- **"Just give me the sample fixture" or empty path** → fall back to the bundled fixture and add a comment in `assets.py` at the swap site.

The few-row URL slice is sufficient for the smoke test's purpose (asserting the asset graph materializes, columns are present, row count matches). Anything bigger pulls weight without earning it; anything smaller risks missing edge cases the API returns.

**Include at least one missing-input row in the slice.** Real upstream data has NULL coords (reverse) or blank addresses (forward); the scaffold's `geocoded` asset filters those at the SQL boundary and LEFT JOINs them back (see the `geocoded` section above + [[anticipate-scale]]). If the smoke-test fixture has all-clean inputs, the auto-smoke-test (scaffolding.md step 3) will never exercise the filter — and a regression on that branch ships to the first user with a real dataset (chicago crime anonymizes ~1% of coords; San Diego RIPA has ~20% blank addresses). When the URL's first 10 rows are all populated, pull a wider slice and prune to keep at least one missing-input row in the fixture. For local-file upstreams where you don't get to pick rows, leave a `# TODO: ensure fixture covers at least one missing-input row` comment.

**For composed-address upstreams a fully-empty input is rare** — when a city column is essentially always present, no row composes to the empty string, so the missing-input filter is near-impossible to exercise and a clean `# TODO` is the honest outcome. The path that *does* matter there is the low-accuracy centroid snap (see the composed-address note above): prefer a fixture row with a blank `BLOCK`/`STREET` but present city, so the smoke test exercises a `place`/low-`accuracy` match rather than chasing an unmatched row that composed data won't produce.

## `warehouse/.gitkeep`

Empty file. Reserves the warehouse directory so it exists on a fresh clone. `DuckDBResource` opens `./warehouse/duckdb.db` but won't create its parent — `duckdb.connect()` against a missing dir raises `IO Error: Cannot open file ".../warehouse/duckdb.db": No such file or directory`. The asset bodies `mkdir` the dir before writing parquet, so materializing an asset first is fine; but the **checks** and the **preview/viewer command** open DuckDB without a mkdir, so on a clean checkout one of those can hit the connection before the dir exists. The tracked `.gitkeep` removes the ordering dependency entirely.

## `.gitignore`

Ignore the warehouse and cache contents (not the directories themselves):

```
warehouse/**/*.parquet
warehouse/duckdb.db
cache/*.sqlite
cache/*.duckdb
.env
__pycache__/
.pytest_cache/
.ruff_cache/
```

The `warehouse/.gitkeep` stays tracked; everything inside doesn't.
