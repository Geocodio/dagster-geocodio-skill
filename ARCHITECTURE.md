# Architecture

This document is the single source of truth for the technical shape of
`dagster-geocodio`. It's deliberately short. If you're an agent picking
up a ticket and something here disagrees with what the ticket says,
surface the conflict rather than guessing.

What follows are **pillars**, not laws. They're hard-won lessons from
real pipelines. Each one has a "when this bends" note so you can tell
the rule from the heuristic. The post and the skill use the same
five-pillar framing.

## Scope

The repo ships two coupled artifacts:

- `reference/` — a runnable, self-contained Dagster project on a real
  public dataset (RIPA / San Diego traffic stops). Cloneable;
  demonstrates the pillars end-to-end. This is also where the canonical
  code lives. There is no separately installable library — the
  reference *is* the worked example.
- `skills/dagster-geocodio/` — a Claude Code filesystem skill (also a plugin, via `.claude-plugin/`), with its self-test harness in `skill/`. Markdown-driven (concepts,
  interview tracks, self-tests). When generating code for a user, the
  skill writes from its own patterns and points at `reference/` as the
  worked example, rather than copying file templates.

Target audience: mid-scale data shops handling 1k–low millions of rows.
That sizing rules in DuckDB + parquet + single-machine pipelines and
rules out Spark-flavored infrastructure.

## Reference dataset

The reference pipeline runs on the **San Diego Police Department RIPA
stops dataset**, published quarterly by the City of San Diego at
[data.sandiego.gov](https://data.sandiego.gov/datasets/police-ripa-stops/)
under the ODC Public Domain Dedication and Licence (ODC-PDDL).

The source ships as two rolling CSVs:

- `https://seshat.datasd.org/police_ripa_stops/ripa_stops_datasd.csv` —
  current; rolling, updated quarterly.
- `https://seshat.datasd.org/police_ripa_stops/ripa_stops_historic.csv` —
  prior years; rewritten on each quarterly roll.

Why this dataset, not a cleaner one: RIPA has **no street-level
addresses**. Location columns are `INTERSECTION`, `BLOCK` (a
hundred-block number like `4400`), `STREET`, `LANDMARK`, `HIGHWAYEXIT`,
`CITYNAME`, `BEAT`. The reference has to compose queryable strings —
`BLOCK` + `STREET` + `CITYNAME` → `"4400 Ladera Street, San Diego, CA"`,
or an `INTERSECTION` string passed to Geocodio's intersection endpoint.
That's the pattern pillar 2 and the Chicago anecdote describe, made
concrete on a public dataset. The data also carries real warts — over
a thousand rows with year `0023` in `STOPDATE`, for one — that pillar
4's checks are designed to surface.

**What's committed:** `reference/data/ripa_stops_sample.csv` — a
deterministic stratified sample (~5000 rows across years, ~1.2 MB) so
the pipeline boots offline against bundled data.

**Refresh or fetch the full file:**
`uv run reference/scripts/fetch_ripa.py [--historic] [--sample N]`. The
script writes to `reference/data/`; the full CSVs are gitignored.

## The five pillars

### 1. Partition on the axis your data's logic varies along

Pick the partition dimension where the *upstream schema or processing
logic* actually changes. In civic data that's most often **year**,
because annual data releases drift in shape. But it might be **state**
(per-state schemas in a national dataset), **county**, **agency**, or
**source system**.

The point of the partition is independent re-materialization across the
boundary where logic differs — and a place to hang per-partition
defaults (column maps, accuracy thresholds, append-field sets).

**When this bends:** big undifferentiated streams with no real schema
boundary don't benefit. Don't partition for partition's sake. The
question to ask: "If next year's data has a new column or one is
renamed, how disruptive is that?" If "very," partition by year. If
"not at all," skip it.

### 2. Normalize deterministically before you cache

The cache key should be a hash of a **normalized query**, not raw
input. Two reformatted-but-equivalent addresses should hit the same
cache entry. This is correctness *and* cost control: aggressive
normalization can collapse millions of rows into tens of thousands of
distinct lookups.

The "deterministic" qualifier matters. Regex-based substitution
(`Street` / `St.` / `St` → one canonical form, uppercase, whitespace
collapse) is the credible default: easy to test exhaustively,
predictable across runs, won't surprise you when input shape changes.
A probabilistic parser like
[usaddress](https://github.com/datamade/usaddress) is the escape hatch
when regex isn't enough (intersection strings, landmark strings,
heavily decomposed component fields). Reach for it deliberately, not
by default; its outputs are stable but harder to reason about.

> **Anecdote (Chicago parking tickets).** A first run against millions
> of Chicago parking-ticket rows became ~40k distinct Geocodio calls by
> snapping addresses to the nearest 100-block intersection (`5332 S
> Blackstone` → `5300 S Blackstone`). Chicago's grid made this safe;
> Geocodio happily resolved the snapped addresses even when the exact
> 00-block didn't exist. Normalization isn't just deduplication — it's
> a deliberate cost knob you tune to your data's shape.

**A note on multiple results.** A single forward-geocode query can
return more than one match. Geocodio orders them by descending
accuracy and [explicitly says](https://www.geocod.io/docs/#accuracy-score)
it's always safe to pick `results[0]` — the reference follows that
guidance. For the edge cases where you don't trust the API's ranking
— partial addresses, generic street names, or rows where another
input column (state, ZIP, county) carries disambiguating signal —
pillar 4's `expected_behavior_check` is the regression net that
catches wrong picks downstream. If you need custom result-picking
logic, the cache stores the full raw response (pillar 3), so
revisiting `results[1..n]` never costs another API call.

The hashed-normalized-query pattern is what makes the default
invalidation model (add-only) credible — see pillar 3 for the full
discussion of caching policy.

**When this bends:** if your input addresses are already canonical
(e.g. you're geocoding a vendor-cleaned address list), the
normalization layer may be a no-op. Keep the hash anyway — it costs
nothing and protects you when the input changes shape.

### 3. Spend time thinking about caching

Caching policy is a decision, not a detail to skip past. The cheap
move — "I'll stick a dict somewhere" or "I'll write a quick table" —
ages badly the moment your data shape, vendor pricing, or accuracy
thresholds change. Sit with the four decisions explicitly before you
write the first line of cache code:

- **Where does the cache live?** Co-locating with your existing
  storage is the credible default — if you're already running an
  IOManager that lands assets in DuckDB, parquet, or Postgres, the
  cache table should live there too. One backup story, one access
  pattern, one place to look when something is wrong.
- **What does the cache store?** The reference stores the **full raw
  API response** (JSON), not a parsed projection. Adding a new derived
  column then never requires a re-fetch. The alternative (cache only
  the parsed fields you currently need) is faster to write and far
  more expensive when requirements change.
- **When does an entry become invalid?** The default is **add-only
  with query-hashed keys** (pillar 2 explains why this is credible):
  reformatted-but-equivalent input hits the same entry; a new append
  field, endpoint, or API version produces a new hash and fetches
  fresh; old entries stay. Accuracy-threshold changes are a downstream
  filter on the cached response, not a cache concern. Other legitimate
  invalidation models when query-hashing isn't enough:
  - **Time-based** (re-fetch entries older than N months) for data
    that drifts geographically — new construction, road renames.
  - **Manual flush** (CLI / Dagster op) for known-bad cache states or
    vendor incidents. The reference ships this as a CLI shipped with
    the cache module — run from `reference/`:

    ```bash
    # Delete entries fetched strictly before a cutoff.
    uv run python -m dagster_geocodio.cache --before 2026-01-01 --yes

    # Wipe the cache wholesale (vendor incident, accuracy retrain).
    uv run python -m dagster_geocodio.cache --all --yes
    ```

    `--yes` is required for either; the cache is the cheap layer, but
    flush is still irreversible. Backend is inferred from the file
    extension (`.sqlite`/`.db` → SQLite, `.duckdb` → DuckDB).
  - **Accuracy-driven retry** (re-fetch rows that scored below
    threshold, in case Geocodio's algorithm improved).

  Default to query-hashing; reach for the others when you have a
  reason. Pick deliberately; don't inherit the default by accident.
- **How does it stay swappable?** A small `GeocodingCache` protocol
  (`get(key) / put(key, query, response) / delete(key)`) keeps the
  cache backend swappable. The reference defaults to SQLite (stdlib,
  one file, no extra dep) and ships a DuckDB alternative
  (`cache/duckdb.py`) for users who'd rather keep a single tool in
  the stack. Postgres, Redis, or S3-as-cache are obvious follow-ons.

If you don't have a strong opinion about storage yet, the reference's
default is **parquet files for the warehouse, SQLite for the cache**.
Fast, simple, single-machine, no service to run. That's a credible
answer to "where" — but it's still a decision; own it.

Why parquet for the warehouse? Two reasons specific to this kind of
pipeline:

1. **No type inference at the storage seam.** pyarrow round-trips the
   dtypes you declare in your asset (`Float64` for accuracy, `string`
   for zero-padded GEOIDs, plain `int64` for counts). The
   obvious-looking alternative — `dagster-duckdb-pandas` writing into
   a DuckDB table — re-infers types from the *values* in the first
   partition written and crashes on later partitions whose values
   don't fit (an all-numeric column in one year, alphanumeric in the
   next). Parquet doesn't have this failure mode.
2. **Inspectable from anywhere.** Any tool that reads parquet — DuckDB
   CLI, pandas, polars, a notebook — can poke at the warehouse without
   booting Dagster. Per-partition files mean investigating one year of
   data is one file.

The reference wires this in via a small `PandasParquetIOManager`
(subclass of Dagster's `UPathIOManager`) and the cache as a Resource:

```python
from dagster import Definitions, EnvVar
from upath import UPath

from dagster_geocodio.cache.sqlite import SQLiteGeocodingCache
from dagster_geocodio.resources import GeocodioResource
from dagster_geocodio.storage import PandasParquetIOManager

defs = Definitions(
    assets=[...],
    resources={
        "io_manager": PandasParquetIOManager(base_path=UPath("warehouse")),
        "geocodio": GeocodioResource(api_key=EnvVar("GEOCODIO_API_KEY")),
        "cache": SQLiteGeocodingCache("data/cache/geocoding_cache.sqlite"),
    },
)
```

Each asset lands as `warehouse/<asset_name>/<partition_key>.parquet`.
Swap the warehouse path for `UPath("s3://bucket/warehouse")` to write
to cloud storage without touching anything else. The cache moves
independently via the `GeocodingCache` protocol; the two stores don't
need to know about each other.

**When this bends:** if you're geocoding inside a serverless context
or somewhere the IOManager pattern doesn't apply, a stand-alone
key/value store (Redis, S3-as-cache) is fine — same protocol, different
backend. What doesn't bend: the "spend time on this" part.

### 4. Test outputs, test logic, test integration

The whole reason this pillar exists: **real-world addresses are dirty,
and the geocoder can be confidently wrong.** Source data contains
typos, impossible streets, and addresses that don't quite exist — a
parking-ticket row reading "3200 East 35th Street" in Chicago, where
35th Street east only runs a few hundred blocks before hitting Lake
Michigan. Geocodio's best guess is 3200 West 35th, but the original
could just as easily have been 320 East 35th with a stray digit added
on entry. From the data alone there is no way to know which. Both
score well. Checks are the only line of defense between dirty input
and a clean-looking-wrong output. They don't eliminate the problem;
they make some failure modes visible.

Three things to test, three places to do it:

- **Outputs** — Dagster asset checks at materialization time. The
  canonical four: (a) accuracy floor + accuracy-type mix, (b)
  null/unmatched rate, (c) append-field schema integrity, (d)
  expected-behavior checks (known-answer rows loaded from a CSV, plus
  invariants like "all Chicago addresses geocode to Illinois").
  **Caveat:** a clean accuracy score on a wrong address is the failure
  mode none of these catch. Cross-reference against external
  directories (parcel data, known street networks, neighbor consistency
  within a region) when the stakes warrant it — and budget for human
  review at the tail.
- **Logic** — unit tests on pure functions: normalization golden
  cases, cache-key stability, response parsing.
- **Integration** — VCR-recorded API responses (`api_key` scrubbed)
  replayed offline. No key, no budget, no network. The reference's
  full pipeline boots and materializes against these.

**When this bends:** never. If something doesn't fit one of the three,
that's usually a sign the design is wrong, not the testing model.

### 5. Join with other data: GEOIDs first, polygons when you need them

Geocodio's append fields are the underrated killer feature. Census
tract, block group, congressional district, school district, time
zone — all returned inline with the geocoding response, all keyed by
**GEOID**. For most analytical work you don't need polygons at all:

```sql
SELECT tract_geoid, COUNT(*)
FROM incidents_geocoded
GROUP BY tract_geoid;
```

No spatial join. No polygon library. DuckDB handles it in a single
line. That's the move.

**Variance is the authoring check.** Before adding a
`stops_per_<geography>` (or any analogous aggregation) asset, confirm
the geography actually varies across your data. A `stops_per_state`
asset on a single-state dataset will correctly produce `[(CA, 5000)]`
and teach nothing. The reference ships `stops_per_tract_per_year`,
`stops_per_zip_per_year`, `stops_per_school_district_per_year`, and
`stops_per_state_legislative_district_per_year` because each varies
meaningfully across both axes in the San Diego sample — the
`_per_year` suffix is load-bearing: every aggregation keeps the
upstream year partition as a column so trend analysis stays one
groupby away. It deliberately doesn't ship
`stops_per_state` or `stops_per_county` (single value, one row each),
`stops_per_place` (city) because San Diego the city dominates the SD
County data so heavily the asset adds noise without signal, or
`stops_per_congressional_district` because traffic enforcement is
fundamentally local and federal jurisdictions aren't the right grain.
Use the same kind of dataset-aware check before adding your own.

A related note: aggregations on the same dataset can have different
row totals than the input. `stops_per_school_district_per_year`
denormalizes the multi-district-per-point structure (an address with
both an elementary and a secondary district contributes two rows),
and `stops_per_state_legislative_district_per_year` similarly emits
two rows per address (house + senate). Their totals exceed the input
row count. `stops_per_zip_per_year` totals match input row count;
`stops_per_tract_per_year` runs well under it: rows that don't
resolve into a tract drop out, and so do place-fallback rows (city-only
inputs whose centroid tract is meaningless), which in San Diego RIPA
is roughly one row in six. The relation to input row count is part of what each
asset means.

**You need cartography polygons when:**
- You're rendering maps (choropleth, heatmap).
- You're joining to non-Census geographies you have shapes for (custom
  school zones, neighborhood boundaries, internal districts).
- You're doing geometric operations (buffers, distance-to-feature,
  area-weighted aggregations across overlapping boundaries).

For everything else, the GEOID join wins.

**Reference:** demonstrates both — a GEOID-only aggregation (cheap,
fast, sufficient for analysis) and a cartography join (loads a
TIGER/Line tracts file, joins on GEOID, renders or exports polygons
for downstream mapping). Users see when each is appropriate.

**Skill:** Track A asks "do you need polygons (maps, custom
geometries), or are GEOID-based aggregations enough?" If GEOIDs are
enough, the skill doesn't generate cartography assets and saves the
user from TIGER/Line vintage-matching headaches.

**When this bends:** when you're doing geometric operations from the
start (vector-tile generation, spatial analytics, anything that wants
shapes regardless of analytical aggregation), load the cartography
file up front and treat the GEOID-only path as the rare optimization.

## Repository layout

```
reference/
  pyproject.toml           # self-contained: cloneable as its own project
  src/dagster_geocodio/    # the canonical code (normalize, hashing, cache, ...)
  tests/                   # unit + integration (VCR fixtures)
  fixtures/cassettes/      # recorded API responses
  data/                    # sample dataset (RIPA / San Diego stops)
  definitions.py           # Dagster definitions for the demo pipeline
  README.md
.claude-plugin/            # plugin + marketplace manifests
skills/dagster-geocodio/
  SKILL.md
  concepts/                # normalization-and-hashing, partitioning, asset-checks, cartography
  interview/track_a/       # new-pipeline interview
  interview/track_b/       # existing-pipeline audit + minimal-diff playbook
skill/                     # self-test harness + recorded cassettes
ARCHITECTURE.md            # this file
AGENTS.md                  # collaboration conventions + shipped-skill docs
README.md
```

The root has no installable package and no shared `tests/`. Each
artifact is self-contained.

### Why this layout, not components

The post's code samples — normalization, hashing, the cache protocol,
the asset factory, the four canonical checks, the GEOID groupby — are
all **layout-independent**. They drop into a `Definitions`-style
project or a components-style project unchanged. Only the wiring shell
(the `Definitions(...)` block in pillar 3) is layout-specific.

The reference itself uses `Definitions`-style. Dagster has shipped a
newer project model (`dg dev` + `[tool.dg]` + a `src/<project>/defs/`
components folder), and `dagster dev` now emits a deprecation warning
pointing at `dg dev`. We deliberately did not migrate.

The decision rule: **match what readers will find in the wild, not
what Dagster Labs is shipping next.** Dagster's project layout has
moved several times — `repository.py`, `__init__.py`-decorator,
`Definitions`, components — and each canonical-current pattern leaves
the previous one working for years after. Most existing Dagster code
in the wild today is `Definitions`-style; a reference that teaches
the *next* layout would force readers to back-translate every example
to the layout their own code actually uses.

When components-style adoption catches up with what's in the wild,
revisit. Until then, both layouts get to use the same integration
patterns — that's by design.

## Configuration: API keys and secrets

Geocodio needs an API key on every request. The default here is Dagster's
`EnvVar` resolved into the resource — `GeocodioResource(api_key=EnvVar("GEOCODIO_API_KEY"))`
— with the key in a `.env` the repo ignores and a committed `.env.example`
documenting the variable name. It's the portable, Dagster-canonical choice, and
it's what the reference and the scaffolded projects use. Tests never need a real
key: they replay recorded cassettes, and the reference boots against fixtures
with no key set at all.

Be honest about what `EnvVar` doesn't protect, because it isn't much. An
environment variable is readable by **any process in the same context** —
including a coding agent that can call `os.environ` — and it bleeds into log
lines, tracebacks, and inherited subprocess environments. For a teaching repo
that tradeoff is fine; the alternatives all cost portability. Two are worth
knowing when you need more:

- **Secret file at a configurable path** (e.g. `~/.config/geocodio/api_key`):
  doesn't appear in an `os.environ` dump or inherit into subprocesses, though
  it's still readable by anything with filesystem access. Reach for it to keep
  the key out of the process environment without taking on a dependency.
- **OS keyring** (the `keyring` package, backed by macOS Keychain / the
  freedesktop Secret Service / Windows Credential Manager): strongest on a
  developer desktop, awkward in headless containers and CI, where you fall back
  to an env var or mounted secret anyway. Reach for it for local dev on a shared
  machine.

Whichever you pick, the seam is the same: the resource takes an `api_key`
string. Swap how that string is produced; nothing downstream changes.

## Deployment target

Primary: OSS Dagster, deployable. The reference boots with
`uv run dagster dev` from inside `reference/` and materializes the
demo pipeline against recorded fixtures with no API key set.
Secondary: Dagster+ notes where they materially differ.

## Non-goals

- **Spark / Ray / distributed execution.** Not the target scale.
- **A general-purpose geocoding abstraction across providers.** This
  is Geocodio-specific on purpose. Multi-provider abstractions tend to
  flatten the things that make Geocodio interesting (append fields,
  batch ergonomics).
- **Anything Dagster+ -specific that breaks the OSS path.** Notes are
  fine; hard dependencies are not.

Things that *aren't* non-goals (in case you were wondering): streaming
or event-driven pipelines work fine with this model — Geocodio prefers
batches anyway, so you'd just trigger batched runs from events. Cache
backends beyond DuckDB are plug-and-play if and when needed. Don't
over-scope.
