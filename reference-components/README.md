# RIPA geocode — components reference

The geocoding pipeline from [`../reference`](../reference), wired the
**components** way (`dg` / `defs.yaml`) instead of the `Definitions(...)`
constructor. Same dataset, same assets, same checks — different wiring layer.

This project demonstrates the skill's components track. It is **pure wiring**:
every asset, check, cache, and resource is imported from the `sd_ripa_geocode`
package that the Definitions reference ships. Nothing is copied.

## The whole difference, side by side

| | Definitions reference | Components reference (this) |
|---|---|---|
| Discovery | `Definitions(assets=[...], resources={...})` | `defs/geocode/defs.yaml` → `GeocodioComponent.build_defs` |
| Entrypoint | `definitions.py` exporting `defs` | `definitions.py` → `load_from_defs_folder` |
| Config | `[tool.dagster] module_name = ...` | `[tool.dg]` + `registry_modules` |
| Dev server | `dagster dev` | `dg dev` |
| Asset / check / resource code | `sd_ripa_geocode.*` | `sd_ripa_geocode.*` (identical) |

The only files that carry pipeline-specific content are
`src/ripa_geocode_dg/components/geocodio_component.py` and
`src/ripa_geocode_dg/defs/geocode/defs.yaml`. That diff is the lesson.

## Run it

```sh
uv sync
uv run dg dev          # asset graph loads the same as the Definitions reference
```

Resources, the warehouse (`WAREHOUSE_BASE` from the shared lib), and the
Geocodio key (`.env` → `GEOCODIO_API_KEY`) all come from `sd_ripa_geocode`.
