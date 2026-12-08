# The analytical surface

Don't load every row and every column into memory just to ask one question of the data. That's the principle. The skill's default tool stack — parquet for persistence, DuckDB for analysis, pandas only at the small final result — is one set of choices that honors it at the scale this scaffold targets (hundreds-to-low-millions of rows, single-node). Swap in Polars, DataFusion, Spark, BigQuery, or whatever else fits your scale; the principle survives the swap.

The scaffolded pipeline writes parquet, queries it with DuckDB, and only reaches for pandas at the return statement of an asset whose output fits a notebook screen. That shape is unusual enough in generic Dagster examples — most of which load parquet into a DataFrame and run pandas operations — that following it is a real fingerprint of code that thought about the analytical layer.

## Why we default to parquet, not in-memory frames

Parquet is inspectable with anything that reads parquet. Open it in DuckDB, in pandas, in a polars notebook, in `parquet-tools cat`, in a Rust CLI. The asset's output is portable; the next analyst doesn't need the Dagster process running to look at the data.

It also sidesteps a real footgun. `dagster-duckdb-pandas` infers column types from the first partition's *values* at table-create time. An `ID` column that's all-numeric in 2022 and alphanumeric in 2023 will crash the 2023 materialization because the inferred `INT32` schema rejects the 2023 string. The reference build's `PandasParquetIOManager` exists specifically to dodge this — it round-trips dtypes via pyarrow without inference. The skill scaffolds a path-in/path-out variant that goes further: the asset never sees the loaded DataFrame at all, so type inference never gets a turn.

## Why DuckDB, not pandas

DuckDB scans parquet with column pruning, predicate pushdown, and parallel scan. Pandas reads the whole file and allocates every column — the asset then discards most of what it never needed in memory at all.

For a five-year geocoded dataset, the difference is the gap between "the analytical asset returns in a second" and "the analytical asset allocates a few hundred MB to compute a four-column summary." At the warehouse layer, that gap is the difference between a pipeline that scales and one that doesn't.

## Asset signatures

The geocoded asset takes a parquet path (a `UPath` from `upath`), reads addresses via DuckDB, and writes its output via `COPY ... TO ... (FORMAT PARQUET)`. The signature is path-in, path-out:

```python
@asset(io_manager_key="warehouse")
def geocoded(
    context,
    upstream: UPath,                         # ← parquet path, not DataFrame
    geocodio: GeocodioResource,
    cache: ResourceParam[GeocodingCache],
    duckdb: DuckDBResource,
) -> UPath:
    ...
```

Downstream analytical assets use `deps=["geocoded"]` (preserves Dagster ordering without forcing the IOManager to load), open DuckDB, run SQL against the parquet glob, and write their aggregates out as parquet:

```python
from dagster_duckdb import DuckDBResource   # NOT from dagster
from <pkg>.paths import WAREHOUSE_BASE

@asset(deps=["geocoded"], io_manager_key="warehouse")
def stops_per_tract(context, duckdb: DuckDBResource) -> UPath:
    out = WAREHOUSE_BASE / "stops_per_tract.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    # Upstream layout follows the partition convention:
    #   partitioned   → `<base>/geocoded/*.parquet`
    #   unpartitioned → `<base>/geocoded.parquet`
    upstream = f"{WAREHOUSE_BASE}/geocoded/*.parquet"
    with duckdb.get_connection() as con:
        con.execute(f"""
            COPY (
                SELECT geocoded_tract_geoid,
                       COUNT(DISTINCT stop_id) AS stop_count,
                       COUNT(*)                AS person_count
                FROM read_parquet('{upstream}')
                WHERE geocoded_tract_geoid IS NOT NULL
                  -- city-centroid fallbacks carry a meaningless tract
                  AND COALESCE(geocoded_accuracy_type, '') <> 'place'
                GROUP BY 1
            ) TO '{out}' (FORMAT PARQUET)
        """)
    return out
```

Path-in, path-out — same shape as `geocoded`, all the way down the analytical graph. No `dict[str, pd.DataFrame]`, no `list[pd.DataFrame]`, no `pd.concat`, and no `pd.DataFrame` return from an asset that other assets read.

Path-in, path-out also makes remote filesystems behave almost exactly like local ones: moving a run from local to S3 is often just `/path/to/data.parquet` → `s3://bucket/path/to/data.parquet` — given DuckDB's `httpfs` extension and credentials in place.

**LEFT JOIN, not INNER JOIN, when stitching response data back to upstream rows.** The `geocoded` asset filters unfillable upstream rows (NULL coords for reverse, blank addresses for forward) at the SQL boundary *before* the API call. INNER JOIN-ing responses back would silently drop those rows from the output — a 2,000-row input would emit a 1,983-row parquet, breaking downstream row counts. LEFT JOIN preserves the upstream's count with NULL `geocoded_*` columns on the filtered-out rows; downstream consumers see the full input and can count, filter, or report missingness explicitly. See [`04-asset-checks.md`](./04-asset-checks.md) §"What we measure, and why" for the unifying doctrine.

## Where pandas is fine

The rule isn't "never pandas" — it's "never pandas as an analytical asset's output." Pandas, polars, or whatever data analysis library you prefer is often the right tool close to the *return-to-human* seam:

- A notebook cell loading the parquet into a DataFrame for exploration.
- A small handler returning the final ~hundred-row summary as JSON to a dashboard.
- A GeoJSON feature collection built from per-row Python (geometry serialization, custom feature properties) for export to a tiler.

Inside the asset graph: parquet all the way down. An analytical asset returning `pd.DataFrame` goes through Dagster's pickle IOManager — opaque to DuckDB and to every other parquet reader. Any downstream asset that wants the aggregate has to either re-load the pickle through Dagster's runtime (slow, language-locked) or re-aggregate from the upstream parquet (wasted work the aggregate was supposed to make unnecessary). The reference build's `stateleg_choropleth` hit this: when `agencies_per_stateleg` returned `pd.DataFrame`, the choropleth re-scanned `geocoded/*.parquet` rather than reading the aggregate it depended on.

What pandas isn't right for: anything that touches every row of a partitioned asset. That's DuckDB's job. If you're reaching for `df.groupby` or `pd.concat` against a warehouse parquet, you're in the wrong layer.

## Warehouse layout

```
warehouse/
  raw_addresses/
    2024.parquet
    2025.parquet
  geocoded/
    2024.parquet
    2025.parquet
  stops_per_tract.parquet      # non-partitioned analytical asset
```

Partitioned assets get a directory; the partition key is the filename. Non-partitioned assets get one file at the top level. DuckDB globs handle both shapes; the asset body doesn't care which it's reading.

Local path is the default. Remote — `s3://bucket/prefix/`, `gs://bucket/prefix/`, `az://container/prefix/` — works via `upath` (it normalizes the URI) plus DuckDB's `httpfs` extension (it reads remote parquet directly). The scaffold ships local; switching to remote is a one-line `IOManager` resource swap, not a re-architecting.

**About `f"{WAREHOUSE_BASE}/..."` in SQL.** Interpolating a `UPath` into a SQL string literal works because `UPath.__str__` returns the URI form — `./warehouse` locally, `s3://bucket/prefix/`, `gs://bucket/prefix/`, `az://container/prefix/` for the remote backends. DuckDB's `read_parquet` and `COPY ... TO ... (FORMAT PARQUET)` accept both shapes. For the URI cases, DuckDB needs the `httpfs` extension loaded — `INSTALL httpfs; LOAD httpfs;` once per connection — plus the matching Python filesystem dep (`s3fs`, `gcsfs`, `adlfs`) that `universal-pathlib` uses to back the `UPath`. The scaffold's `pyproject.toml` adds the right dep when interview 05 picks a remote warehouse; the bootstrap call lives in the asset body's `with duckdb.get_connection() as con:` setup.

**`WAREHOUSE_BASE` is the single source of truth for the warehouse root.** A module-level constant in `paths.py` (`WAREHOUSE_BASE = UPath(os.environ.get("WAREHOUSE_BASE", "./warehouse"))`) is imported by both the asset bodies (which compose `out = WAREHOUSE_BASE / "asset_name.parquet"`) and `definitions.py` (which wires `ParquetIOManager(base_path=WAREHOUSE_BASE)`). The two layers agree by construction, not coincidence. The env-var override is the natural test seam: `pytest` sets `WAREHOUSE_BASE` to a tmp dir before importing the assets, and both layers honor it. Asset bodies that hardcode `UPath("./warehouse/asset.parquet")` look the same on a local default but break under remote-warehouse, staging, and tmp-dir test setups — the IOManager's `base_path` swap is decorative if the asset doesn't follow.

## What the skill scaffolds vs what you wire later

The scaffold ships a local-parquet warehouse, a single-machine SQLite cache, and the five asset checks SQL-shaped. That's a complete pipeline you can run on your laptop and inspect with any parquet tool.

What you wire later: remote warehouse if you're collaborating, DuckDB cache backend if you'd rather one fewer file, multi-environment IOManager wiring, BigQuery / Snowflake / Iceberg integration. None of these change the asset shape — the geocoded asset still takes `upstream: UPath` and writes parquet — they change *where* the parquet lives. The scaffold gets you running; the architecture decisions get made as you grow.

## Code shape

```python
# storage.py — the warehouse IOManager
class ParquetIOManager(UPathIOManager):
    extension = ".parquet"

    def dump_to_path(
        self, context: OutputContext, obj: UPath, path: UPath
    ) -> None:
        # Asset already wrote the parquet; we just confirm the path
        # is where Dagster expects it. The asset body owns the write.
        ...

    def load_from_path(
        self, context: InputContext, path: UPath
    ) -> UPath:
        # Return the path, not a loaded object. Downstream opens DuckDB.
        return path


# assets.py — analytical asset signature
@asset(deps=["geocoded"], io_manager_key="warehouse")
def stops_per_tract(duckdb: DuckDBResource) -> UPath: ...
```

The IOManager handles partition layout (`warehouse/<asset>/<partition>.parquet`) and nothing else. The asset reads its own data; the IOManager just owns the path convention.
