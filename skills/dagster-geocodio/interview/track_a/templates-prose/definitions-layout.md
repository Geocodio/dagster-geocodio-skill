# Templates — Definitions layout

Layout-specific addition to `shared.md`. Apply after `shared.md`.

The Definitions layout is the `Definitions(...)` constructor in a single `definitions.py`. It's the classic Dagster shape — no YAML, the asset graph is the Python module. Fully supported, and the right pick when matching an existing Definitions-style codebase; for a new project, interview 05 recommends the components layout instead (see `templates-prose/components-layout.md`).

One file ships beyond `shared.md`:

## `src/<pkg>/definitions.py`

Imports everything from the package's other modules, wires resources, declares the asset list, builds the `Definitions(...)` object as the module's top-level export.

Top of file:

```
from dagster import Definitions, EnvVar
from dagster_duckdb import DuckDBResource
from upath import UPath

from <pkg>.assets import (
    geocoded,
    normalized_addresses,
    # raw_addresses,                            # CSV upstream only
    # stops_per_tract, stops_per_zcta, ...      # one per geography from 04a
    # tract_polygons, tracts_geojson, ...       # stubs — keep commented until wired
)
from <pkg>.cache import (
    SQLiteGeocodingCache,              # or DuckDBGeocodingCache, or RemoteGeocodingCache
)
from <pkg>.checks import (
    accuracy_floor_check,
    unmatched_rate_check,
    append_fields_schema_check,
    expected_behavior_check,
)
from <pkg>.paths import WAREHOUSE_BASE
from <pkg>.resources import GeocodioResource
from <pkg>.storage import ParquetIOManager
```

Uncomment the imports that match interview state: `raw_addresses` for tabular-file or URL upstreams; one `stops_per_<geography>` per geography from 04a. **Polygon stubs stay commented even when 04 = "Spatial — include polygons."** Their bodies are `...` — wiring a stub into `Definitions(assets=[...])` adds a broken node. The user uncomments after replacing `...` with a real fetch.

Resource wiring:

```
geocodio = GeocodioResource(
    api_key=EnvVar("GEOCODIO_API_KEY"),
    # endpoint, default appends, and accuracy floor live on the resource
    # per concepts/06; values from interview 03 get baked in here.
)

cache = SQLiteGeocodingCache("./cache/geocoding.sqlite")
# DuckDB backend: DuckDBGeocodingCache("./cache/geocoding.duckdb")
# Remote backend: RemoteGeocodingCache(...)  # wire your impl in cache/remote.py

duckdb = DuckDBResource(database="./warehouse/duckdb.db")

warehouse = ParquetIOManager(base_path=WAREHOUSE_BASE)
# WAREHOUSE_BASE is the single source of truth: assets.py composes their
# output paths from it, definitions.py wires the IOManager with it.
# The default lives in <pkg>/paths.py — change it there, not here.
```

**`WAREHOUSE_BASE` (from `<pkg>.paths`) is a `UPath`, not a plain string.** `UPathIOManager._get_path_without_extension` calls `self._base_path.joinpath(...)`; a plain `str` has no `.joinpath`, and materialization fails at output-handling time with a confusing `AttributeError: 'str' object has no attribute 'joinpath'`. The scaffolded `paths.py` already wraps the env-var default in `UPath(...)`; the IOManager's `base_path` and every asset body's `WAREHOUSE_BASE / "..."` composition inherit the wrap.

`EnvVar` is the default API-key wiring. If interview 01 picked Dagster `secrets.yaml`, substitute `dg.secrets.get("geocodio.api_key")` (or whatever the version-current call is) and reference `secrets.yaml.example` in the README. The "I'll wire it myself" answer leaves a `# TODO: wire api_key` stub.

Check composition:

```
checks = [
    accuracy_floor_check(geocoded, floor=0.8, max_below_pct=5.0),
    # 2% is aspirational — civic address data commonly runs 5–15% unmatched
    # (NYC 311 measured ~4%). Retune to your observed baseline after the first
    # clean run; this is a regression tripwire, not an absolute quality bar.
    unmatched_rate_check(geocoded, max_unmatched_pct=2.0),
    # Omit entirely when interview 03 picked no appends (APPEND_COLS empty) — a
    # schema check with nothing to assert is noise, not a vacuous pass. Don't
    # pass empty required_columns; drop the check.
    *([append_fields_schema_check(geocoded, required_columns=APPEND_COLS)]
      if APPEND_COLS else []),   # required_columns derived from interview 03
    expected_behavior_check(
        geocoded,
        known_answers_csv="checks/known_answers.csv",
    ),
]
```

`APPEND_COLS` is a module-level list assembled from the appends picked in interview 03 (`census` → `["geocoded_tract_geoid", "geocoded_block_geoid", ...]`, etc.). The list lives near the top of `definitions.py` so a reader can see the schema expectation at a glance. When interview 03's answer was *no appends*, `APPEND_COLS` is empty and `append_fields_schema_check` is omitted from the list above — there's nothing to schema-check, and a check that asserts nothing is noise, not a passing check (interview 03's no-appends branch).

The `Definitions` construction:

```
defs = Definitions(
    assets=[
        normalized_addresses,
        geocoded,
        # raw_addresses,                            # CSV upstream only
        # stops_per_tract, stops_per_zcta, ...      # one per geography from 04a
        # tract_polygons, tracts_geojson, ...       # uncomment after wiring polygon fetch
    ],
    asset_checks=checks,
    resources={
        "geocodio": geocodio,
        "cache": cache,
        "duckdb": duckdb,
        "warehouse": warehouse,
    },
)
```

The `"warehouse"` resource key matches the `io_manager_key="warehouse"` argument on the `geocoded` asset's decorator (from `shared.md`). Both must match; misspelling the key is the most common first-time error.

### Partitions

If interview 02 picked a partition axis, instantiate the matching partitions class near the top of `definitions.py` (or in `assets.py` near the decorators), then wire it into the asset decorators that should be partitioned. The scaffolded comment names the asset list — partition `normalized_addresses` and `geocoded` always (their parquet outputs share the partition shape), partition `raw_addresses` if it exists, leave the analytical assets unpartitioned (they read the partition glob).

**Pick the matching partitions class for the cadence — do not default to `StaticPartitionsDefinition` for time axes.** Dagster ships purpose-built time-partition classes; using `StaticPartitionsDefinition` with a hand-rolled list of date strings works for short-horizon backfills but loses every native Dagster affordance (backfill UI, freshness, late-data handling). Per interview 02:

- **Year** → `StaticPartitionsDefinition(["2020", "2021", "2022", "2023", "2024"])` is acceptable for fixed-horizon analyses; for live-rolling-year datasets, use `TimeWindowPartitionsDefinition(start='2020', cron_schedule='0 0 1 1 *', fmt='%Y')` so the partition set extends forward without code changes. **`start` must lexically match `fmt`** — `start='2020'` for `fmt='%Y'`, never `start='2020-01-01'`; the full-date form raises `time data '2020-01-01' does not match format '%Y'` the moment the asset loads (a live sf-permits run hit exactly this).
- **Month** → `MonthlyPartitionsDefinition(start_date="2020-01-01")`. NOT `StaticPartitionsDefinition(["2020-01", "2020-02", ...])`.
- **Day** → `DailyPartitionsDefinition(start_date="2024-01-01")`.
- **Hour** → `HourlyPartitionsDefinition(start_date="2024-01-01T00:00:00")`.
- **File / directory layout** → `StaticPartitionsDefinition(sorted(p.name for p in Path("data/").glob("*.csv")))`. Static is correct here — partitions ARE the static file list.

Wire the `partitions_def` onto the asset decorator — declaring `years = MonthlyPartitionsDefinition(...)` at module top without attaching it changes nothing. Two patterns:

```
# In assets.py — local to the asset declaration
from dagster import MonthlyPartitionsDefinition, asset

months = MonthlyPartitionsDefinition(start_date="2020-01-01")

@asset(partitions_def=months, io_manager_key="warehouse")
def geocoded(context, raw_addresses: UPath, ...) -> UPath:
    ...
```

Or, when the partition definition is shared across modules, declare in `definitions.py` and pass via `Definitions(...).map_resolved_asset_specs` (Dagster's later API for re-attributing assets). The assets.py-local pattern above is the scaffold's default — simpler, easier to read.

**Materialization paths must include the partition key.** The `geocoded` asset's `if context.has_partition_key:` branch (per the asset body in shared.md) writes to `<base>/geocoded/<partition_key>.parquet` instead of `<base>/geocoded.parquet`; the partitioned analytical assets read via glob (`<base>/geocoded/*.parquet`). The branch is already in shared.md's template — the partitions_def declaration is what makes `context.has_partition_key` ever return True.

If interview 02 picked None — single dataset, omit the partitions block entirely; the asset is unpartitioned and the branch shipping the unpartitioned path runs.

### Schedule

If interview 00 captured a refresh cadence (daily, weekly, monthly), add a `ScheduleDefinition` near the bottom:

```
from dagster import ScheduleDefinition

geocoded_schedule = ScheduleDefinition(
    job_name="__ALL__",
    cron_schedule="0 6 * * *",         # daily at 6am; adjust per interview 00's cadence
)

defs = Definitions(
    # ... assets, checks, resources ...
    schedules=[geocoded_schedule],
)
```

For one-time or ad-hoc, skip the schedule block.

## The components sibling

`templates-prose/components-layout.md` is this doc's components-layout counterpart — the *same* shared library (`shared.md`), with a custom `GeocodioComponent` + `defs/geocode/defs.yaml` + a `load_from_defs_folder` loader in place of the `Definitions(...)` export, and `[tool.dg]` in pyproject. Interview 05 recommends it for new projects; this doc is the pick for matching existing Definitions-style code.
