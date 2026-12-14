# Templates — components layout

Layout-specific addition to `shared.md`. Apply after `shared.md`.

The components layout is Dagster's `dg` shape: assets are discovered from a
`defs/` folder via a `defs.yaml`, and the pipeline is packaged as a **custom
component** rather than wired in a `Definitions(...)` constructor. It's the
forward-looking layout and the recommended default for a *new* project — see
`05-layout-and-warehouse.md` for why (and `concepts/` for the patterns, which
are identical across layouts).

**The asset library is byte-for-byte the same as the Definitions layout.**
`normalize.py`, `assets.py`, `checks.py`, `cache/`, `resources.py`,
`storage.py`, `paths.py` all come from `shared.md` unchanged. The component
*imports* them and assembles them in `build_defs`. The only files that differ
from the Definitions layout are the four below — the wiring shell. (This is
the teaching point: same pipeline, different discovery layer. A reader can
diff the two shells and see that the wiring is the part that doesn't matter.)

A worked instance of exactly this shape lives at `reference-components/` in
the skill's own repo — read it as the cross-check, author from here.

Four files ship beyond `shared.md`:

## `src/<pkg>/components/geocodio_component.py`

The custom component. Inherits `dg.Component, dg.Model, dg.Resolvable` (that
order). Its fields become both Python params and the `defs.yaml` schema; its
`build_defs(self, context)` is a factory that imports the shared modules and
returns the same `Definitions` the Definitions layout builds inline.

```
import dagster as dg
from dagster import EnvVar
from dagster_duckdb import DuckDBResource

from <pkg>.assets import (
    geocoded,
    normalized_addresses,
    # raw_addresses,                          # CSV / URL upstream only
    # stops_per_tract, stops_per_zcta, ...    # one per geography from 04a
    # tract_polygons, tracts_geojson, ...      # stubs — keep out until wired
)
from <pkg>.cache import SQLiteGeocodingCache   # or DuckDB / Remote
from <pkg>.checks import (
    accuracy_floor_check,
    unmatched_rate_check,
    append_fields_schema_check,
    expected_behavior_check,
)
from <pkg>.paths import WAREHOUSE_BASE
from <pkg>.resources import GeocodioResource
from <pkg>.storage import ParquetIOManager

APPEND_COLS = [ ... ]   # derived from interview 03's appends, same as definitions-layout

class GeocodioComponent(dg.Component, dg.Model, dg.Resolvable):
    """The geocoding pipeline, instantiated from defs.yaml.

    Check thresholds are the YAML knobs (the regression tripwires you retune
    to your data). Everything else is fixed library code.
    """

    accuracy_floor: float = 0.8
    max_unmatched_pct: float = 2.0
    known_answers_csv: str = "checks/known_answers.csv"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        geocodio = GeocodioResource(api_key=EnvVar("GEOCODIO_API_KEY"))
        cache = SQLiteGeocodingCache("./cache/geocoding.sqlite")
        duckdb = DuckDBResource(database="./warehouse/duckdb.db")
        warehouse = ParquetIOManager(base_path=WAREHOUSE_BASE)

        checks = [
            accuracy_floor_check(geocoded, floor=self.accuracy_floor, max_below_pct=5.0),
            unmatched_rate_check(geocoded, max_unmatched_pct=self.max_unmatched_pct),
            # Omit when no appends (APPEND_COLS empty) — see definitions-layout.md.
            *([append_fields_schema_check(geocoded, required_columns=APPEND_COLS)]
              if APPEND_COLS else []),
            expected_behavior_check(geocoded, known_answers_csv=self.known_answers_csv),
        ]

        return dg.Definitions(
            assets=[
                normalized_addresses,
                geocoded,
                # raw_addresses,                         # CSV / URL upstream only
                # stops_per_tract, ...                   # one per geography from 04a
                # tract_polygons, ...                    # uncomment after wiring polygons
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

Same conditional assembly as the Definitions layout's `Definitions(assets=[...])`:
uncomment `raw_addresses` for tabular-file / URL upstreams; one
`stops_per_<geography>` per geography from 04a; **polygon stubs stay commented
even when 04 = spatial** (their bodies are `...`; a stub in the asset list adds
a broken node — the user uncomments after replacing `...` with a real fetch).

The check thresholds are exposed as fields so they land in `defs.yaml` as the
tunable surface. The `EnvVar` / `secrets.yaml` / `# TODO` API-key fork from
interview 01 is the same as in `definitions-layout.md`. `WAREHOUSE_BASE` is a
`UPath` (from `paths.py`), never a plain string — `UPathIOManager` calls
`.joinpath()` on it.

`partitions_def` is **not** set here. Partitioned assets carry their
`partitions_def` from `assets.py` (the scaffold's default, per `shared.md`);
`build_defs` only assembles them. Same for a `ScheduleDefinition` if interview
00 captured a cadence — construct it and pass `schedules=[...]` in the returned
`Definitions`.

## `src/<pkg>/defs/geocode/defs.yaml`

The instance. `type:` is the fully-qualified component class;
`registry_modules` in pyproject (`<pkg>.components.*`) is what makes it
resolvable. `attributes:` supplies the Resolvable fields.

```
type: <pkg>.components.geocodio_component.GeocodioComponent
attributes:
  accuracy_floor: 0.8
  max_unmatched_pct: 2.0
  known_answers_csv: checks/known_answers.csv
```

This is the file a user edits to retune the pipeline without touching Python —
the components payoff.

## `src/<pkg>/definitions.py`

The entrypoint. Replaces the Definitions layout's `Definitions(...)` export
with the folder loader (verbatim — this is the canonical `dg` shape):

```
from pathlib import Path

from dagster import definitions, load_from_defs_folder


@definitions
def defs():
    return load_from_defs_folder(path_within_project=Path(__file__).parent)
```

## `pyproject.toml` — `[tool.dg]` instead of `[tool.dagster]`

The only pyproject delta from `shared.md`'s definitions-layout file:

```
[build-system]
requires = ["hatchling"]
build-backend = "hatchling.build"

[tool.hatch.build.targets.wheel]
packages = ["src/<pkg>"]
# dg reads [tool.dg] from pyproject at runtime, so the wheel must carry it.
force-include = { "pyproject.toml" = "pyproject.toml" }

[tool.dg]
directory_type = "project"

[tool.dg.project]
root_module = "<pkg>"
registry_modules = ["<pkg>.components.*"]
```

Drop the `[tool.dagster] module_name = "<pkg>.definitions"` line — `[tool.dg]`
replaces it. Add `dagster-dg-cli` to the dev dependency group (it provides
`dg dev` and `dg list`). Everything else in the dep list is identical to the
Definitions layout.

## `warehouse/.gitkeep` — same first-run gap

Ship `warehouse/.gitkeep` exactly as the Definitions layout does. The
`DuckDBResource(database="./warehouse/duckdb.db")` can't open the file if the
parent directory is missing, and a fresh clone won't have an empty `warehouse/`
unless `.gitkeep` is tracked. **This was verified the hard way against the
components reference:** the first materialize failed with
`IOException: Cannot open ... warehouse/duckdb.db: No such file or directory`
until the directory existed. The components layout has the same requirement —
the `.gitkeep` is not Definitions-specific. (Use `warehouse/*` + `!warehouse/.gitkeep`
in `.gitignore`, not `warehouse/` — git can't re-include a file under a fully
excluded directory.)

## Running it

The dev server is `dg dev`, not `dagster dev`:

```
cd <target> && uv sync --extra dev
dg dev
```

The asset graph loads the same as the Definitions layout — same assets, same
checks, same resources. The smoke test (VCR cassette, from `shared.md`) runs
unchanged; only the discovery mechanism differs.
