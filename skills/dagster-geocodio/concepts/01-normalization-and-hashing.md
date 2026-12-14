# Normalization and hashing

Addresses come in many spellings of the same place. `5332 S Blackstone`, `5332 South Blackstone Ave.`, `5332 S. BLACKSTONE AVENUE` — same building, three strings as far as Python is concerned. Normalization is the step that collapses variant spellings to one canonical form before anything downstream — cache, API, asset dedup — looks at them. The cache key is a hash of that normalized form: two reformatted-but-equivalent addresses produce the same hash and share a cache entry. Get this wrong and the cache is decorative — every variant pays the API again.

## Normalize is an asset

The scaffolded pipeline materializes normalize as its own `normalized_addresses` asset between `raw_addresses` and `geocoded`. The asset reads the upstream rows, composes the input the geocoder should see, runs the regex pipeline against it, computes `query_hash`, and writes parquet whose columns are auditable from SQL: `unique_key`, `raw_address`, `composed_address`, `normalized_address`, `query_hash`, plus any per-row columns the composition consumed (borough, zip, ...).

The pillar belongs as an asset in the graph, not in a function call inside `geocoded`. Two queries the asset makes free:

```sql
-- dedup ratio: how many distinct API calls will fire
SELECT count(*) AS rows,
       count(DISTINCT query_hash) AS distinct_hashes
FROM read_parquet('warehouse/normalized_addresses.parquet');

-- what the regex did
SELECT composed_address, normalized_address
FROM read_parquet('warehouse/normalized_addresses.parquet')
WHERE composed_address != normalized_address
LIMIT 20;
```

Burying normalize inside `geocoded` hides both these cases. With the asset, they're SQL one-liners — and they're the kind of audit that catches a misclassification (`5623 AVENUE I → 5623 AVE I` — is that wrong?) before $20+ of API calls confirm it.

The materialization cost (in time) is effectively free compared to the API call downstream.

**Empty / NULL inputs are filtered *before* normalization, not normalized to empty strings.** A blank address that gets normalized to `""` still hashes to a stable key — and "misses" the cache forever, because every blank input collides into one entry whose response is whatever Geocodio returned for the first blank. The `geocoded` asset filters unfillable rows at the SQL boundary before the cache lookup and LEFT JOINs them back so they survive in the output with NULL `geocoded_*` columns. See [`04-asset-checks.md`](./04-asset-checks.md) §"What we measure, and why" for the unifying missing-values doctrine. The `geocoded` asset should log unfillable rows clearly in Dagster.

## The regex pipeline

Seven steps, applied in order:

1. Uppercase everything.
2. Strip trailing `.0` on integer-looking tokens. This catches the common CSV-to-string wart where a house number or street number gets read as a float and stringified. It has to run before step 4, or `4400.0` becomes `4400 0`.
3. Replace `&` with ` AND `. The ampersand collides between conjunction and street operator; the spelled-out form is unambiguous.
4. Replace punctuation (`. , ; : #`) with a space, anywhere in the string. Trimming only trailing punctuation misses `AVE.` once a `CITY_STATE` suffix pushes it mid-string, and `W.` never matches the direction table.
5. Abbreviate directionals: `NORTH` → `N`, `SOUTH` → `S`, `EAST` → `E`, `WEST` → `W`. Without this, `5332 S BLACKSTONE` and `5332 SOUTH BLACKSTONE` never share a key. Known over-reach: it also abbreviates a direction that is part of a street *name* (`WEST END AVE` → `W END AVE`). Both spellings still land on one key and Geocodio resolves the abbreviated form, but this is the point to stop adding hand-rolled rules: past it, the geocoder's own parser does the job better.
6. Substitute USPS street-type abbreviations against a small fixed table — `STREET` → `ST`, `AVENUE` → `AVE`, `BOULEVARD` → `BLVD`, and so on. The table maps *full* names to abbreviations; it does **not** canonicalize already-abbreviated forms, so municipal data that ships pre-abbreviated (`BL` for boulevard, `AV` for avenue, `PL`) passes through untouched — the LA crime burn saw 68% of rows keep a non-USPS `BL`/`AV`. Geocodio tolerates these (it matched fine), so this is a cleanliness gap, not a correctness one; if you want canonical output, add a second abbrev→abbrev pass (`BL` → `BLVD`, `AV` → `AVE`) to the table. This is an area where the user's local/domain knowledge could be useful.
7. Collapse internal whitespace and strip surrounding whitespace.

Steps 5 and 6 match whole words with a `\b`-anchored regex, not a split on spaces, so they still fire on a token that had punctuation attached. The reference implements exactly this pipeline: `reference/src/sd_ripa_geocode/normalize.py`.

The pipeline is deterministic — same input, same output, every run — and exhaustively testable. That's why it's the default. A probabilistic parser would be more flexible but harder to reason about; you'd never quite know whether a regression came from the input or the parser.

## Anecdote: Chicago parking tickets

A first run against millions of Chicago parking-ticket rows became ~40k distinct Geocodio calls by snapping addresses to the nearest 100-block intersection (`5332 S Blackstone` → `5300 S Blackstone`). Chicago's grid made this safe; Geocodio happily resolved the snapped addresses even when the exact 00-block didn't exist. (Chicago context was appended at normalize time so the geocoder knew which city to resolve against — see the next section.)

Normalization isn't just deduplication — it's a cost knob you tune to your data's shape. The default pipeline above is the conservative tuning. Aggressive snapping is a deliberate next step the user opts into when the data justifies it.

## City-scoped datasets need city/state context

Try the regex pipeline against `012XX N STATE ST` (a Chicago crime-incident block) and Geocodio answers Idaho:

```
012XX N STATE ST       → 47.50, -116.75  (Coeur d'Alene, ID)
026XX W DIVISION ST    → 47.15, -116.43  (Idaho)
044XX W MADISON ST     → 43.14,  -89.40  (Madison, WI)
```

The geocoder isn't wrong — it doesn't know which city the data came from. The output is especially deceptive: Geocodio returns a valid tract GEOID for the wrong-city placement, the accuracy_floor and unmatched_rate checks pass, the schema validates. Only the map reveals the bug.

The fix is one line at normalize time: append the dataset's city/state before hashing. `012XX N STATE ST` becomes `012XX N STATE ST, Chicago, IL`. The append is deterministic, idempotent, and **per-dataset, not per-record** — a module-level constant in `normalize.py`, not a column. Applies to any dataset where the publishing agency assumes the city is implicit: city PD logs, municipal open-data CSVs, parking-ticket exports.

```python
CITY_STATE = ", Chicago, IL"

def normalize_address(raw: str) -> str:
    return _regex_pipeline(raw + CITY_STATE)
```

## Non-US data needs a country anchor

The same trap one level up. Geocodio covers the US, Canada, Mexico, and the UK,
but a forward query with no country defaults to a US reading and returns
*confident wrong-country* matches. With no anchor:

```
453 West 12th Avenue, Vancouver, BC V5Y 1V4 → Vancouver, WASHINGTON  (acc 0.95, rooftop)
100 Queen Street West, Toronto, ON M5H 2N2  → May, OK                (acc 0.50, place)
Avenida Vallarta 1300, Guadalajara, Jalisco → Cleveland, OH 44160    (acc 0.50, place)
```

The Vancouver case is the dangerous one: there's a real Vancouver, WA with a
W 12th St, so the wrong-country match scores **0.95** — above any accuracy floor.
Same shape as the city-scoped bug, and as the intersection-needs-a-city rule
(concepts/04): an under-anchored query geocodes confidently to the wrong place.

Same one-line fix, at the country level — append the country, per dataset:

```python
COUNTRY = ", Canada"   # or ", Mexico"; "" for US (the default — US resolves without it)

def normalize_address(raw: str) -> str:
    return _regex_pipeline(raw + CITY_STATE + COUNTRY)
```

`COUNTRY` rides into the normalized string and therefore the cache hash, so it's
consistent across the resource, the asset, and the cache. Appending to the query
string also keeps the country *inside the cache key*, which the client's native
`country=` kwarg would not. The kwarg works — it is forwarded on both single and
batch requests (verified at the wire, v1.4.0) — but a parameter passed at the
resource sits outside `NormalizedQuery`, so flipping the country would silently
serve entries geocoded under the old one. Two different countries are two
different lookups; the hash has to see the difference. Move the country to the
kwarg only if you add it to `NormalizedQuery` in the same change. (UK is covered but is a separate paid subscription — an
account without it gets an explicit "UK access not enabled" error, not a wrong
match, so no anchor saves you there.)

## Per-row composition: when locality lives in its own columns

The `CITY_STATE` constant is the right answer when the *publishing agency* assumes city context. Plenty of datasets — NYC 311, Cook County clerk filings, state-level employment data — split locality into per-row columns: a `Borough` or `City` column, a `Zip` or `Postal_Code` column, sometimes a `State` column too. Throwing those columns away and appending a constant city is lossy: the geocoder gets less context per row than the source data already had, and matches degrade.

The fix is per-row composition in the `normalized_addresses` asset:

```python
def _compose_address(addr, borough, zip_code):
    parts = [str(addr)]
    if borough: parts.append(str(borough).title())
    state_zip = "NY"
    if zip_code:
        zc = str(zip_code).strip()
        if zc and zc.lower() != "none":
            state_zip = f"NY {zc}"
    parts.append(state_zip)
    return ", ".join(p for p in parts if p)
```

The composition runs once per row before the regex pipeline; the regex pipeline still does the work it did before (uppercasing, USPS abbreviations, whitespace collapse). The `CITY_STATE` constant is **empty** in this mode — the compose function handles all the locality context.

The interview's `01a` scan offers this branch when it sees both: (a) no city/state context in the sampled address strings, AND (b) likely locality columns in the source schema (header names matching `borough|city|municipality|zip|postal_code|state`, case-insensitive). When it sees only (a), the `CITY_STATE` constant branch is the right fallback. When it sees neither, no normalize-time locality work is needed — the source addresses already carry it.

The dedup ratio is honest under per-row composition. Two `666 MILLER AVE` rows in different boroughs hash to *different* keys — which is correct, not a regression. The `normalized_addresses` asset's `count(DISTINCT query_hash)` reflects the real distinct-API-call count.

A worked example: against 78,506 NYC 311 rows, per-row composition (borough + zip) yields 41,958 distinct hashes (1.79× dedup); appending `", New York, NY"` as a constant would have collapsed many of those to false-positives and quietly handed the geocoder less context. The asset boundary made the difference visible.

## When regex isn't enough

Free-text addresses that don't fit a substitution table — intersection strings, landmark references, heavily decomposed component inputs — need more than a regex pipeline. [`usaddress`](https://github.com/datamade/usaddress) is an older but workable option for US inputs: cheap to run, decomposes free-text into typed parts (number, street, suffix, city, state, ZIP), no LLM dependency.

It is US-only. Geocodio supports Canada and Mexico, and the scaffolded normalize step ships with US conventions baked in. Inputs that cross borders, mix scripts, or rely on landmark names go past what this skill can guide you on — a multi-region parser, domain-specific code, or an LLM call lives there, and the choice is yours to dial in.

Reach for any of these deliberately. Each carries a dependency the regex pipeline doesn't, and each is harder to reason about than a substitution table. Use them for the rows the default can't reach, not as the default.

## Stable address keys: a second dedup layer

Normalization collapses the variants *you* can canonicalize — the spellings your regex pipeline has rules for. It can't catch what it has no rule for: a typo (`cardino` → `Cardeno`), an abbreviation it doesn't know, a unit number that moved. Geocodio's **`stable_address_key`** (a base-result attribute since API v1.11 — returned automatically, not a `fields` append) is the geocoder's own id for a real-world address: every spelling it recognizes as the same place gets the same key, including ones your normalizer left distinct.

The two layers stack. Normalize *before* the API to cut lookups on the variants you can collapse cheaply and deterministically; group on `stable_address_key` *after* to collapse the rest. The canonical form is one analytical asset — `addresses_by_stable_key` — that does `SELECT … GROUP BY geocoded_stable_address_key`, one row per real address, with a `variant_count` showing how many distinct inputs folded into each. That count is the honest measure of the geocoder-side dedup, the same way `count(DISTINCT query_hash)` measures the normalize-side dedup. Exclude `place`-accuracy rows first: address-less inputs all snap to one city centroid and would otherwise pile onto a single meaningless key (see [`04-asset-checks.md`](./04-asset-checks.md) for the accuracy-type signals). It's the same dedup-by-stable-key discipline the cache itself runs on — [`03-cache-policy.md`](./03-cache-policy.md).

## Why hash, not compare

Python's built-in `hash()` is randomized at process startup. A persistent cache that keys off `hash(query)` would see every row miss after a restart. Use SHA-256 from `hashlib`. Boring on purpose — throughput isn't the constraint at the scale this pattern targets.

The hash covers four fields:

- The normalized address, or the sorted tuple of `(key, normalized_value)` pairs for the components endpoint.
- The endpoint name — `geocode`, `intersection`, `components`.
- The API version.
- The append-fields tuple, sorted, deduped, lowercased so its order doesn't change the hash.

Each field matters. Two queries with the same address but different append-fields are different API calls, different responses, different cache entries. Two queries against different API versions are treated as different — if Geocodio changes accuracy semantics or response shape, the cache doesn't silently return the old payload.

## Where the hash dedupes

The hash isn't only a cache key. The same `query_hash()` runs at every fan-out point in the pipeline:

- **In the `normalized_addresses` asset**, once per upstream row, written to parquet as a column. This is the first call site and the only one in the scaffolded code that *computes* the hash — every downstream consumer reads it.
- **In the `geocoded` asset**, before the cache lookup. A 100k-row input with 40k distinct queries should hit the cache 40k times, not 100k — the asset dedupes the misses to a `dict[hash, address]` before the API call.
- **At the cache**, as the persistent key — the obvious one, but last in order.
- **At the resource** (for callers outside the scaffold), when building a batch. Two rows that normalize identically should ride a single batch entry, not two.

Deduping only at the cache means every row pays a SQLite roundtrip even when the cache could return the same response ten times in a row. Computing in `normalized_addresses` and re-using in `geocoded` is the load-bearing pattern; the cache and resource are downstream consumers.

## Query identity vs place identity

The `query_hash` is the canonical ID of the *query* we send to Geocodio — pre-fetch. Same normalized address, same endpoint, same API version, same append fields → same hash. Change any of those and the hash flips. The cache uses it; we compute it.

The canonical ID of the *place* is `stable_address_key` — post-fetch. Geocodio returns it at the top of each result (an opaque token like `gcod_usnq64zwqq59uh73zujpu2aydleg9`), and it's the same for every input that resolves to the same real-world address. We don't compute it; we read it off the response.

The two identifiers do different work. The normalize pipeline collapses pre-fetch variation so reformatted-but-equivalent inputs share a cache hit. `stable_address_key` collapses post-fetch variation, catching cases where two inputs normalized differently but Geocodio matched them to the same canonical address.

Cache by query hash. Dedupe analytical assets by stable address key when you want one row per place.

## The scan pattern

Before writing the normalization pipeline for a new dataset, look at the data. Track A's interview offers to read a 100-row sample and surface normalization issues — mixed casing, leading zeros, PO boxes embedded in the street column, suite/unit drift, rows that already hash to the same key, columns named like `*_id` with duplicates (the grain signal the interview's grain follow-up reacts to).

The scan reads via DuckDB, not pandas:

```sql
SELECT * FROM read_csv_auto('data/sample.csv') USING SAMPLE 100 ROWS;
```

DuckDB sniffs the schema, samples without materializing the whole file, and lets the scan apply normalization rules through SQL string functions before printing findings. The scan stays read-only and bounded to the sample — multi-gigabyte CSVs don't trigger a slow load.

One DuckDB gotcha if you sample a *filtered* subset (e.g. a test slice of rows where some column is non-null): `USING SAMPLE n` and a `WHERE` clause in the same `SELECT` can return fewer than `n` rows, because the sample is drawn from the table and the filter is applied after. To get exactly `n` rows matching a predicate, filter in a subquery first, then sample the result: `SELECT * FROM (SELECT * FROM read_csv_auto('…') WHERE <pred>) USING SAMPLE n ROWS`.

The scan is advisory. The scaffolded `normalize.py` handles recognized patterns regardless of what the scan surfaces; the scan exists so the user knows what's in their data, not so the code branches on it.

## Code shape

```python
@dataclass(frozen=True, slots=True)
class NormalizedQuery:
    endpoint: str
    address: str | None                              # forward / intersection
    components: tuple[tuple[str, str], ...] | None   # sorted (k, v) pairs
    coordinates: tuple[float, float] | None          # reverse — (lat, lon)
    append_fields: tuple[str, ...]                   # sorted, deduped, lowercased


def normalize(
    raw: str | Mapping[str, str] | tuple[float, float],
    *,
    endpoint: str,
    append_fields: Iterable[str] = (),
) -> NormalizedQuery: ...


def query_hash(q: NormalizedQuery) -> str:
    """SHA-256 over JSON-encoded asdict(q) with sort_keys=True."""
```

Exactly one of `address` / `components` / `coordinates` is populated per query. The components form keeps `(key, normalized_value)` as a sorted tuple so dict ordering doesn't change the hash. The coordinates form rounds to 6 decimals (`round(lat, 6), round(lon, 6)`) — about 0.1 m at the equator, finer than Geocodio's reverse-response precision, and stable across float-printing differences (so coordinates that print identically also hash identically). `append_fields` follows the same sort-dedupe-lowercase pipeline.

**Reverse skips the regex pipeline entirely.** The string normalization rules above (uppercasing, `&` → ` AND `, USPS abbreviations, the `CITY_STATE` suffix trap) all assume a free-text address. Reverse inputs are unambiguous numerically, so the only normalization is the 6-decimal round. This is what makes reverse the right answer when the upstream has reliable coordinates: there's no `CITY_STATE` trap, no float-formatting drift, no street-type ambiguity. The downside is reverse can't help when the user only has an address string; you can't reverse-geocode what you don't have coordinates for.
