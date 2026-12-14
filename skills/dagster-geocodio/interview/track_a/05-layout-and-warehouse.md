# 05 — Layout and warehouse

Three sub-questions in one `AskUserQuestion` call: Dagster layout, warehouse location, cache backend. Together they shape `definitions.py`, the IOManager wiring, and where the geocoding cache lives.

## What this asks and why

**Layout** is how Dagster discovers the assets. The `Definitions(...)` constructor is the classic shape; the `dg` components layout — a custom component + `defs.yaml` discovered from a `defs/` folder, run with `dg dev` — is Dagster's current direction, stable since 1.11. For a *new* project, components is the recommended default: it's the forward-looking shape, and packaging the pipeline as a fixed, tested component means the scaffold output is mostly YAML over generated Python (fewer places for a generated-code bug to hide). Definitions stays fully supported and is the right pick when matching an existing Definitions-style codebase. Runtime behavior is identical either way — same assets, same checks, same surface; only the wiring shell differs. See `templates-prose/components-layout.md` and `definitions-layout.md`.

**Warehouse location** is where the parquet files live. Local (`./warehouse/`) is the right default for solo work and exploration; remote (S3 / GCS / Azure) is the right answer for multi-user pipelines and production deployments. See [`concepts/07-analytical-surface.md`](../../concepts/07-analytical-surface.md) — the asset shape doesn't change between local and remote; only the IOManager's `base_path` does.

**Cache backend** is where the geocoding response cache lives. Three shapes: SQLite as the local default (process model handles cross-process locks cleanly under `dagster dev`), DuckDB as the local alternative for users who'd rather one fewer backend in the stack, or a remote/shared backend (PostgreSQL, Redis, S3 with key-lookups, etc.) when the team wants cache hits to ride across machines. The `GeocodingCache` Protocol (see [`concepts/03-cache-policy.md`](../../concepts/03-cache-policy.md)) makes any of these swap-in compatible — the scaffold ships the SQLite and DuckDB local versions working; remote backends drop a Protocol stub the user fills in.

## Bias from context

- **00 mentioned S3 / GCS / Azure as the team's object storage** → suggest the matching `s3://` / `gs://` / `az://` warehouse option.
- **00 mentioned an existing analytical warehouse (BigQuery, Snowflake, Iceberg, Redshift, etc.)** → suggest "Already using a warehouse" — scaffold writes to `./warehouse_staging/` and prints the wire-it-yourself note.
- **00 mentioned PostgreSQL / Redis / shared cache infrastructure** → suggest Remote / shared backend for cache.
- **00 mentioned an output sink (Google Sheets, internal dashboard, BI tool)** → no direct 05 mapping (output sinks live downstream of the warehouse); note the destination in the scaffold README so the user remembers to wire it.
- **00 said one-time / ad-hoc cadence** → local warehouse, local SQLite cache. Don't suggest production patterns for a one-off (layout default is unchanged — components for a new project).
- **00 said production cadence + multi-user / team** → suggest remote warehouse *and* remote/shared cache (PostgreSQL or similar). The geocoding cache can absolutely be shared across teammates; cache hits riding across machines is most of the cache's value at team scale.
- **00 said "just me on my laptop" / explicitly local** → local warehouse, SQLite cache.
- **02 axis = File or directory layout** → no specific bias on warehouse; the user already has a directory mental model.
- **No useful hints** → no conversation-level bias; send the form.

The layout question doesn't take a conversational bias from 00 — components-vs-Definitions is a Dagster-shape choice. Components is the recommended default for a new project (it's the form-level default below); steer to Definitions when the user is matching an existing Definitions-style codebase.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "Which Dagster layout do you want?",
      "header": "Dagster layout",
      "multiSelect": false,
      "options": [
        {
          "label": "Components (recommended for new projects)",
          "description": "Dagster's dg components layout: a custom component + defs.yaml discovered from a defs/ folder, run with `dg dev`. Stable since Dagster 1.11. The forward-looking shape; scaffold output is mostly YAML over fixed, tested Python."
        },
        {
          "label": "Definitions",
          "description": "The classic Definitions(...) constructor in definitions.py, run with `dagster dev`. Still the most common layout in the wild; pick this to match an existing Definitions-style codebase."
        }
      ]
    },
    {
      "question": "Where should the parquet warehouse live?",
      "header": "Warehouse",
      "multiSelect": false,
      "options": [
        {
          "label": "./warehouse/ — local directory",
          "description": "Single-user, dev-friendly, zero configuration. Right for solo work, exploration, prototyping. Switching to remote later is a one-line IOManager resource swap."
        },
        {
          "label": "s3:// (or gs://, az://)",
          "description": "Remote object storage. Right for multi-user pipelines and production. Scaffold adds s3fs/gcsfs/adlfs to pyproject.toml and a README note about DuckDB's httpfs extension."
        },
        {
          "label": "Already using a warehouse (BigQuery, Snowflake, etc.)",
          "description": "Scaffold writes parquet to a local staging directory and prints 'wire the staging dir into your existing warehouse however you normally do.' The skill doesn't assume a downstream destination."
        }
      ]
    },
    {
      "question": "Which cache backend should hold the geocoding responses?",
      "header": "Cache backend",
      "multiSelect": false,
      "options": [
        {
          "label": "SQLite (local file)",
          "description": "File-local, single-writer, stdlib only. Default-safe under dagster dev because of how SQLite's file locks behave. Right for solo work and small teams syncing through git."
        },
        {
          "label": "DuckDB (local file)",
          "description": "If you'd rather one fewer backend in the stack (DuckDB is already in the warehouse layer). Same Protocol; same add-only semantics."
        },
        {
          "label": "Remote / shared backend",
          "description": "PostgreSQL, Redis, S3 with key-lookups, or any other store you'd share across machines or teammates. Scaffold drops a Protocol stub + TODOs; you implement the methods against your backend. The asset code doesn't change — the GeocodingCache Protocol guarantees swap-in compatibility."
        }
      ]
    }
  ]
}
```

## Recommended

Layout: **Components** for a new project (the forward-looking default); Definitions when matching existing Definitions-style code. Warehouse + cache take no form-level default — the conversation-level bias from 00 covers the common cases (local + SQLite for solo work, remote + shared cache for multi-user production).

## Branch rules

- **Layout = Components** → apply `templates-prose/components-layout.md`: a custom `GeocodioComponent` (its `build_defs` assembles the same assets/checks/resources), a `defs/geocode/defs.yaml` instance, the `load_from_defs_folder` loader in `definitions.py`, and `[tool.dg]` in pyproject. Runs with `dg dev`.
- **Layout = Definitions** → apply `templates-prose/definitions-layout.md`: `definitions.py` uses `Definitions(assets=[...], resources={...})`. Runs with `dagster dev`.
- **Warehouse = local** → IOManager `base_path = "./warehouse"`. Nothing else changes.
- **Warehouse = s3 / gs / az** → IOManager `base_path = "<user-supplied URI>"`; `pyproject.toml` adds the matching `s3fs` / `gcsfs` / `adlfs` extra; `README.md` gets a one-line note about DuckDB's `INSTALL httpfs; LOAD httpfs;` bootstrap for remote parquet reads.
- **Warehouse = existing (BigQuery, Snowflake, etc.)** → IOManager `base_path = "./warehouse_staging"`. `README.md` gets a paragraph: "Pipeline writes to ./warehouse_staging/; wire that directory into your existing warehouse however you normally do. The skill scaffolds the geocoding side, not the downstream destination."
- **Cache = SQLite (local file)** → `cache/sqlite.py` from the scaffolded library; `definitions.py` instantiates `SQLiteGeocodingCache("./cache/geocoding.sqlite")`.
- **Cache = DuckDB (local file)** → `cache/duckdb.py` from the scaffolded library; `definitions.py` instantiates `DuckDBGeocodingCache("./cache/geocoding.duckdb")`.
- **Cache = Remote / shared backend** → scaffold writes `cache/remote.py` with the `GeocodingCache` Protocol stub (six method signatures + docstrings + TODOs at the implementation spots). `definitions.py` instantiates `RemoteGeocodingCache(...)` with a TODO comment pointing at the stub. README gets a paragraph: "Cache implementation is yours — wire `cache/remote.py` against PostgreSQL, Redis, S3 with key-lookups, or whatever your team uses. The Protocol guarantees the asset code doesn't need to change once you've implemented the methods. Common patterns linked in [`concepts/03-cache-policy.md`](../../concepts/03-cache-policy.md)."

All answers land in interview state for the confirm screen.
