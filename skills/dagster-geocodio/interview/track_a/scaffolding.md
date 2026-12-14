# Scaffolding — Track A

The handoff from interview to filesystem. When `06-confirm.md` returns "Yes, scaffold it," follow the steps in this file.

This file is a dispatch layer. It reads the interview state from prior context, decides which templates-prose docs apply, and orchestrates the writes. The actual content of each generated file comes from the templates-prose docs (`templates-prose/shared.md` and `templates-prose/definitions-layout.md`), and the canonical code shapes come from `concepts/`. Author code from those — this file is the conductor, not the score.

**The reference implementation now matches these templates.** It was rebuilt as a template-faithful instance — `geocodio-library-python` + `GeocodioResource`, SQL/parquet checks, path-passing IOManager — so you can read it as a worked example and cross-check against it. Still author each file from `templates-prose/` + `concepts/` as the source of truth; the reference confirms, it doesn't substitute. One exception: its `viewer` asset group (`viewer.py`, `preview.py`, `web/`) is demo cartography the skill does **not** scaffold — don't copy that into a fresh project unless the user asked for an interactive map.

## Inputs from interview state

By the time control reaches this file, the conversation context holds answers from:

- `00-goal.md` — free-text goal, cadence, scale, any non-temporal flag
- `01-data-and-secrets.md` — upstream shape, upstream path, API key handling
- `01a-scan-sample.md` — (conditional) scan findings, including the flagged key column if any
- `01b-grain-followup.md` — (conditional) grain choice for analytical assets
- `02-domain-and-partition.md` — partition axis, scale bracket, key column(s)
- `03-geocoding-shape.md` — endpoint, appends, accuracy floor
- `04-cartography.md` — polygons yes/no
- `04a-cartography-geographies.md` — (conditional) which polygon sets
- `05-layout-and-warehouse.md` — Dagster layout, warehouse location, cache backend

The user also picked a target directory `<target>` and a Python package name `<pkg>`. Resolve `<pkg>` in this order:

1. **An explicit name from conversation context.** If the prompt or any prior turn named the package — free-text shapes like "Python package name: foo", "call the package bar", "use `baz` as the package name" — honor it after confirming it's a legal Python identifier. This is the dominant path when the user pre-supplies answers in a single prompt; missing it ships the scaffold under a basename the user didn't pick.
2. **The sanitized basename of `<target>`** (lowercase, non-identifier characters → `_`). The fallback when no explicit name was supplied.
3. **Ask the user** if step 2 produces something illegal (e.g. starts with a digit, or the sanitized form is empty).

## Preflight

Before writing anything:

1. **Check the target directory.** If `<target>` already contains files (other than `.git/`, `.gitignore`, `README.md`, `LICENSE`), print:

   > `<target>` already contains files. Pick one: **abort**, **overwrite** (delete conflicts then write), or **merge** (skip conflicts, write the rest with a list of skipped files at the end).

   Fire one `AskUserQuestion` with those three options. Then proceed per the answer. The default-safe response is abort.

2. **Confirm `<pkg>` is a legal Python identifier** per the resolution order in Inputs above. The explicit-name path validates the supplied value; the basename path falls through to asking the user if the sanitized form is illegal.

3. **If `<target>` doesn't exist, create it.** Don't error.

## Dispatch order

Six dispatch decisions, then the writes. The decisions don't have to happen in order — they just have to all happen before the first file lands.

### 1. Warehouse → IOManager `base_path` and dep extras

From interview 05:

- `Local` → `base_path = UPath("./warehouse")`. No extras.
- `Remote (s3 / gs / az)` → `base_path = UPath(<user-supplied URI>)`. Add the matching extra to `pyproject.toml` deps (`s3fs` for s3, `gcsfs` for gs, `adlfs` for az). The README gets a note about `INSTALL httpfs; LOAD httpfs;` for DuckDB's remote-parquet support.
- `Already using a warehouse (BigQuery, Snowflake, etc.)` → `base_path = UPath("./warehouse_staging")`. The README gets a paragraph: "Pipeline writes to `./warehouse_staging/`; wire that directory into your existing warehouse however you normally do."

Wrap every `base_path` value in `UPath(...)` — `UPathIOManager` calls `.joinpath()` on it at materialization time, and a plain string raises `AttributeError`.

### 2. Upstream → conditional `raw_addresses` asset

From interview 01. Whichever shape the upstream takes, `normalized_addresses` always ships and reads from it — only the `raw_addresses` ingest step is conditional, and the `normalized_addresses` parameter signature swaps to match.

- `Tabular file or URL` → emit the `raw_addresses` asset per `shared.md`. `normalized_addresses` takes `raw_addresses: UPath` as its upstream parameter. The asset's DuckDB reader (`read_csv_auto` / `read_csv` with delim / `read_xlsx` / `httpfs`) gets picked from the format-detection ladder in `01-data-and-secrets.md`'s branch rules. Path handling forks on what the user supplied:
  - **Local file** → add a `SOURCE_CSV` constant to `paths.py` (alongside `WAREHOUSE_BASE`), defaulting to the user's real file path; the asset reads `SOURCE_CSV`. Write a small HEAD slice (header + 5–10 rows) to `data/sample.csv` at scaffold time as the offline test fixture — `conftest.py` monkeypatches `SOURCE_CSV` to it so the smoke test runs on a handful of rows, not the user's full file. (For non-CSV local formats, cut a small sample by hand; a whole-file copy turns the smoke test into a full-dataset run.)
  - **URL** → add a `SOURCE_CSV` constant to `paths.py` (alongside `WAREHOUSE_BASE`), pointing at the URL by default; the asset reads `SOURCE_CSV`. Also download a small slice (5–10 rows) from the URL at scaffold time and write it to `data/sample.csv` as the offline test fixture — `conftest.py` monkeypatches `SOURCE_CSV` to that file so tests stay offline.
- `Parquet file or directory` → no `raw_addresses` asset. `normalized_addresses` is wired with a `SourceAsset` (or `AssetKey`) input pointing at the user-supplied parquet path; `geocoded` then takes both `normalized_addresses: UPath` AND the same SourceAsset reference for the LEFT JOIN against the raw rows.
- `Existing Dagster asset (AssetKey)` → no `raw_addresses` asset. `normalized_addresses` gets `deps=[AssetKey(<user-supplied key>)]` plus a body that reads the upstream's parquet at its known output path; `geocoded` reads the same upstream path for the LEFT JOIN.
- `Just give me the sample fixture` → use the bundled fallback CSV as `data/sample.csv`; treat it as the CSV path. Add a comment in `assets.py` at the upstream-substitution site: `# swap upstream: replace data/sample.csv with your actual upstream path`.

### 3. Layout → Definitions or components

From interview 05:

- `Definitions` → apply `templates-prose/shared.md` then `templates-prose/definitions-layout.md`. Done.
- `Components` → apply `templates-prose/shared.md` then `templates-prose/components-layout.md`. The shared library is byte-for-byte identical; only the wiring shell differs (a custom `GeocodioComponent` whose `build_defs` assembles the same assets/checks/resources, a `defs/geocode/defs.yaml` instance, the `load_from_defs_folder` loader in `definitions.py`, and `[tool.dg]` in pyproject). Done.

Components is the recommended default for a *new* project (see interview 05's rationale); Definitions stays fully supported and is the right pick for a user matching an existing Definitions-style codebase.

### 4. Cache → backend module

From interview 05 (third sub-question):

- `SQLite` → write `cache/sqlite.py` per `shared.md`. `definitions.py` instantiates `SQLiteGeocodingCache("./cache/geocoding.sqlite")`.
- `DuckDB` → write `cache/duckdb.py`. `definitions.py` instantiates `DuckDBGeocodingCache("./cache/geocoding.duckdb")`.
- `Remote / shared backend` → write `cache/remote.py` as a Protocol-conforming stub (every method raises `NotImplementedError` with implementation hints in the docstring). `definitions.py` instantiates `RemoteGeocodingCache(...)` with a `# TODO: wire your backend` comment pointing at the stub. README gets a paragraph: "Cache implementation is yours — wire `cache/remote.py` against PostgreSQL, Redis, S3 with key-lookups, or whatever your team uses. The Protocol guarantees the asset code doesn't change."

`cache/protocol.py` and `cache/__init__.py` always ship.

### 5. Cartography → polygons or analytical-only

From interview 04 and (conditionally) 04a:

- `04 = Tabular only` → for each geography implied by the appends picked in interview 03, emit one `stops_per_<geography>` analytical asset per `shared.md`. No polygon assets. No `pygris` dep. No DuckDB spatial extension.
- `04 = Spatial — include polygons` and `04a = <one or more from the canonical set>` → for each picked geography, emit BOTH the analytical asset AND the polygon fetch asset AND the GeoJSON export asset per `shared.md`. Add `pygris` to deps. Add `INSTALL spatial; LOAD spatial;` to the polygon asset's setup.
- `04a = Other` → in addition to whatever else 04a picked, emit one stub polygon asset (single function with `raise NotImplementedError` and a `# wire your polygon source here` comment).
- The geography-to-GEOID-column mapping comes from `concepts/05-cartography.md`:
  - Census tracts → `geocoded_tract_geoid` (from `census` append)
  - ZCTAs → `geocoded_zcta_geoid` (from `census` append at ZIP level — note ZCTAs aren't USPS ZIPs)
  - School districts → `geocoded_school_district_geoid` (from `school` append)
  - State legislative districts → **no Census GEOID** (from `stateleg` append; two assets, one per chamber). The political appends return district *objects*, not FIPS codes — key the analytical assets on `geocoded_stateleg_lower_ocd_id` / `geocoded_stateleg_upper_ocd_id` (the globally-unique OCD division id), not a `*_geoid`. See "Political appends" in `shared.md`'s `geocoded` section for the response shape.
  - Congressional districts → **no Census GEOID** (from `cd` append). Key on `geocoded_cd_ocd_id`. Same object-not-FIPS shape as state-leg.

### 6a. Composition → constant suffix vs per-row in `normalized_addresses`

From interview 01a's locality-context follow-up (or its absence):

- **01a captured per-row composition** (locality columns found, user picked or defaulted to per-row) → emit `_compose_address(addr, *locality_cols)` helper in `assets.py`. `normalized_addresses` SELECTs the address column + the locality columns and passes them to `_compose_address` per row. `normalize.py` ships `CITY_STATE = ""` with a comment explaining the locality work moved into the asset's compose helper.
- **01a captured a constant suffix** (no locality columns, user supplied "Chicago, IL" / similar) → `normalize.py` ships `CITY_STATE = ", Chicago, IL"` per the literal answer. `normalized_addresses` SELECTs only the address column; the compose helper is a one-line passthrough that returns `str(addr)`.
- **01a captured "skip"** (user declined the city/state ask) → `normalize.py` ships `CITY_STATE = ""`. `normalized_addresses` passthrough. The accuracy_floor and unmatched_rate checks may fail on city-scoped data with no scope; the README explains the tradeoff.
- **01a didn't fire** (sample scan skipped) → behave as "skip". The user gets the empty-CITY_STATE shape and can edit later if they realize their data needs it.

### 6. Grain → COUNT branching in analytical assets

From interview 01b (or its absence):

- `01b didn't fire` (scan was skipped or came back clean) → analytical assets default to `COUNT(*) AS n`. No grain question, no `DISTINCT`.
- `01b fired, answer = Both` → emit two columns per analytical asset: `COUNT(DISTINCT <key>) AS <key>_count` and `COUNT(*) AS row_count`. Order by `<key>_count DESC`. `<key>` substitutes the column name 01a flagged.
- `01b fired, answer = Just <key>_count` → emit `COUNT(DISTINCT <key>) AS <key>_count` only.
- `01b fired, answer = Just row_count` → emit `COUNT(*) AS n` only.
- `01b fired, answer = DIY` → emit the both-counts body verbatim with a `-- grain: pick stop_count, person_count, or both` comment above the COUNT expressions.

## Writes

Apply the templates in this order. Each step writes the files that template names.

1. `templates-prose/shared.md` — every file the template names, with substitutions from interview state and the dispatch decisions above.
2. The layout template chosen in dispatch step 3 — `templates-prose/definitions-layout.md` (the `Definitions(...)` export) **or** `templates-prose/components-layout.md` (the component + `defs.yaml` + loader + `[tool.dg]`), with the wiring decisions from steps 1–6.
3. Stragglers:
   - `README.md` — from `assets/scaffold-README.md.tmpl`, substituting the `{{...}}` placeholders: the goal paragraph from interview 00, the upstream shape from 01, the partition axis from 02, the appends from 03, the cartography decision from 04, the warehouse / cache choices from 05, the `{{layout}}` from 05, and `{{dev_command}}` (`dg dev` for components, `dagster dev` for Definitions).
   - `.env.example` — `GEOCODIO_API_KEY=`.
   - `secrets.yaml.example` — only if API key answer was `secrets.yaml`.
   - `data/sample.csv` — only for CSV upstream (user-supplied or fallback).
   - `warehouse/.gitkeep` — empty file.
   - `cache/.gitkeep` — empty file (the SQLite or DuckDB cache file lands at first materialization, not at scaffold time).
   - `tests/fixtures/cassettes/.gitkeep` — empty file.
   - `.gitignore` — per `shared.md`'s list.

After every file lands, print a one-line status per file as it goes:

```
wrote: pyproject.toml
wrote: README.md
wrote: src/<pkg>/normalize.py
...
```

## Post-scaffold

Four steps, in order. Steps 1 and 3 (install + smoke test) *verify* the scaffold — and **you run them.** The scaffold isn't finished until the code it just wrote has executed once.

That's worth the spend because the scaffold is re-derived from prose on every run, and the failures that matter most are invisible to static checks. `version=` vs `api_version=`, `fields=None` on an empty append list, a wrong nested path in the response projection, a placeholder API key in the test fixture — each of those imports clean, passes `dagster definitions validate`, and dies on the first live call. Printing a command the user may or may not run means the next user finds the bug instead. The cost is bounded and knowable up front: one `uv sync`, and one batched Geocodio request for the 5–10 row fixture. Interview 06 already got an explicit yes to scaffold; this is the last step of that same yes, not a new one.

**The one hard gate: never run `pytest` without a resolvable API key.** Step 2 resolves it, which is why it comes before step 3. With no key the first run sends a placeholder to the live API, gets a 403, and VCR records the 403 *as the cassette* — a poisoned fixture that outlives fixing the key. The scaffolded test guards this itself (it `pytest.fail`s rather than send a placeholder), but don't lean on the guard: check first, and when there's no key, print the command and say why you didn't run it.

### 1. Install deps

Run it:

```
cd <target> && uv sync --extra dev
```

`--extra dev` is required — pytest and pytest-vcr live in `[project.optional-dependencies] dev`, and step 3 needs them.

If `uv sync` fails, stop and quote the resolver error verbatim. A dependency that won't resolve is a template bug worth surfacing intact, and every step after it will fail in some more confusing way.

### 2. Resolve the API key

Check, in order:

1. **Shell env.** `GEOCODIO_API_KEY` already exported. Nothing to do.
2. **Conversation.** The user typed a key during interview 01 (or any later turn). Write `GEOCODIO_API_KEY=<value>` into `<target>/.env`. `paths.py`'s `load_dotenv()` picks it up.
3. **Absent.** Skip step 3 — see the hard gate above — and say so in the final message: "No API key in conversation or shell, so I didn't run the smoke test. Set one in `.env`, then `uv run pytest -x` to verify."

Do not prompt the user for a key here. Interview 01 already covered key handling; asking again is friction for a user who deliberately deferred wiring.

### 3. Smoke test (run it)

Run it — this is the step that proves the generated code executes:

```
cd <target> && uv run pytest -x
```

The first run records a VCR cassette by calling the **live Geocodio API** (real lookups against the fixture's handful of rows); later runs replay offline. Skip the whole step when step 2 found no key.

**Report the result; don't quietly iterate on it.** A pass records the cassette under `tests/fixtures/cassettes/` — say so and move on. A failure prints the failing test and the `file:line` it points at; quote that, tell the user the scaffold is written either way, and *offer* to look at it. Do not loop on the generated code until the test goes green on its own initiative: a silent auto-fix patches the user's copy and leaves the template regression invisible, which is exactly the failure this step exists to expose.

A failure here is also worth reporting *back* — a scaffold that doesn't pass its own smoke test is a skill bug, not a user error.

### 4. Final next-steps message

```
> Scaffolded `<target>`.

> Verified:
>   `uv sync --extra dev` — ok
>   {if ran + passed} `uv run pytest -x` — ok (cassette recorded at `tests/fixtures/cassettes/`; later runs replay offline)
>   {if ran + failed}  `uv run pytest -x` — FAILED: <test name> at <file:line>. The scaffold is written; this is a real failure, not a setup artifact. Want me to dig in?
>   {if skipped}       `uv run pytest -x` — not run: no Geocodio API key in the conversation or your shell. Set one in `.env`, then run it. The first run records a cassette against the live API.

> Next: `uv run dagster dev` — the asset graph should load without warnings.

> When something breaks, the most common first-time issues are the IOManager key not matching `io_manager_key="warehouse"` (check `definitions.py`'s `resources` dict), or the partition list in `definitions.py` not matching what your data actually has (the static list is a starting point you edit).
>
> One more, expected: the `unmatched_rate` check ships at a 2% threshold and will likely fail your first real run. That's the check working, not a bug — real address data rarely matches that cleanly (civic data commonly runs 5–15% unmatched; NYC 311 measured ~4%). Look at the actual rate, then set `max_unmatched_pct` in `definitions.py` to your observed baseline plus a few points of headroom. The check is a regression tripwire against *your* data, not an absolute bar.
```

The interview ends here. Control returns to the user.

## What this file is not

- **Not the source of code.** The concept docs are. The templates-prose docs name files and shapes; the concepts docs name the canonical code patterns to author from.
- **Not a state machine.** The decisions in "Dispatch order" run once per scaffold. No retry loop, no partial scaffolding (06-confirm is the gate for "all or nothing").
- **Not version-aware.** Dagster's API surface drifts; the templates-prose docs lean on stable shapes and call out the drift points (the `_materialization_path_for` helper in `shared.md`'s checks section; the `load_from_defs_folder` loader and `[tool.dg]` block in `components-layout.md`). The skill scaffolds today's stable patterns; the user's first `dg dev` / `dagster dev` run will tell them if anything's drifted further.
