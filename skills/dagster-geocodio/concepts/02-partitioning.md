# Partitioning

Partition on the axis the data's logic varies along. For the San Diego RIPA data in the reference, the axis is year — the schema drifts annually, new fields appear, definitions tighten, and partitioning on year means each year's materialization runs against the schema that year actually has. For other datasets the axis might be source, vendor, region, or month. The right answer comes from the data, not the orchestrator.

## The partition is also a parquet boundary

Each materialization writes one file: `warehouse/<asset_name>/<partition_key>.parquet`. That convention isn't aesthetic — it's what makes the downstream analytical layer fast. A glob like `warehouse/geocoded_stops/*.parquet` lets DuckDB scan every partition in parallel, with column pruning and predicate pushdown, and only the files the query actually touches get opened. Other databases will have different partitioning approaches but the principle remains the same: smart "physical" partitions that allow parallel operations are important for scale.

In the reference implementation, the boundary also keeps the cache and the warehouse honest. The cache is a single-writer store keyed by query hash; the warehouse is a directory of parquet files keyed by partition. They don't compete for locks because they don't share a backend and their partitioning layout is driven by their function.

## The anti-pattern: pd.concat at the warehouse layer

If a downstream asset declares `dict[str, pd.DataFrame]` or `list[pd.DataFrame]` as an input, the Dagster IOManager loads every partition through pandas before the asset's body runs. No column pruning, no predicate pushdown, no parallel scan — pandas reads each parquet, allocates a DataFrame, and the asset throws most of it away. Initially, this may be tempting; Dagster's magic pickling mechanism is very easy to use and reason about. But for something like the RIPA five-year geocoded dataset, that could easily be a few hundred MB allocated per run for an asset that only needs to process a small subset of columns.

The right shape: declare `deps=["upstream"]` (not the typed input), let the body open DuckDB, and run the SQL against `read_parquet('warehouse/upstream/*.parquet')`. The asset reads what it needs, when it needs it, in the engine built for it. The same applies to more traditional databases as well. Pandas appears only around the return statement for final processing, if at all, and only for results that don't spike memory usage unnecessarily.

## When to partition more finely

If a year is too big — geocoding takes longer than the materialization budget, or a single partition's parquet stops fitting comfortably in memory for the cache writer — split the axis. Month, county, source file, whatever subdivides the load. The per-partition shape stays the same; only the partition key changes.

The fan-out costs nothing at the warehouse layer (DuckDB globs are happy with thousands of files) but it adds Dagster bookkeeping per partition. Don't subdivide preemptively; do it when one partition is the bottleneck.

## Code shape

```python
from dagster import StaticPartitionsDefinition, asset
from upath import UPath

YEAR_PARTITIONS = StaticPartitionsDefinition(
    ["2022", "2023", "2024", "2025", "2026"]
)


@asset(
    partitions_def=YEAR_PARTITIONS,
    io_manager_key="warehouse",
    metadata={"partition_expr": "year"},
)
def raw_addresses(context) -> UPath: ...
    # Reads the year's CSV/parquet, writes one parquet to
    # warehouse/raw_addresses/<year>.parquet


@asset(deps=["geocoded_stops"])
def stops_per_tract(duckdb) -> pd.DataFrame:
    """Analytical asset reads the glob, not a typed DataFrame input."""
    with duckdb.get_connection() as con:
        return con.execute("""
            SELECT geocoded_tract_geoid, COUNT(*) AS n
            FROM read_parquet('warehouse/geocoded_stops/*.parquet')
            WHERE geocoded_tract_geoid IS NOT NULL
            GROUP BY 1
        """).df()
```

The partition key lands in the parquet filename; the unpartitioned downstream asset globs the directory. No `dict[str, DataFrame]`, no `pd.concat`. The partition is the file boundary.

## Dirty partition keys: surface, don't silently drop

When the partition axis is derived from a dirty column, the default handling is **free** and needs no extra asset. `StaticPartitionsDefinition` declares only the *valid* keys, so a row whose derived key isn't in that set has no partition to land in — the per-year ingest filter excludes it by construction, and the source file still holds it (nothing was mutated). The one thing exclusion-by-construction *doesn't* do is make the excluded count visible, so add a light surface: a single `add_output_metadata` / `log.warning` of the out-of-set count on the ingest asset, or one always-pass asset check that counts rows outside the valid set. That's the whole default — declare valid keys, surface the count. Don't scaffold a dedicated quarantine asset by default; it's a new graph node and a new path to get wrong for what is usually one dataset's idiosyncrasy.

**Derive the key as a STRING regardless of which handling you pick** — this trap is general. `read_csv_auto` sniffs a date column as `DATE`, and a value like `"0023-12-21"` is a legal year-23 date, so `LIKE '0023%'` binder-errors and a year-cast silently renders `23`. `SUBSTR(CAST(<col> AS VARCHAR), 1, 4)` preserves the zero-padding; key both the ingest filter and any surfacing off the same expression.

(Interview 02 surfaces the anomalous values and lets the operator choose keep-visible / remap / quarantine / drop; see `02-domain-and-partition.md`.)

### Optional: a quarantine asset, when you want to inspect or route the bad rows

Reach for this only when the operator actually wants the set-aside rows as a queryable artifact (to inspect them, route them somewhere, or feed a repair pass) — not as a default. It writes the complement of the valid set to its own parquet:

```python
from <pkg>.paths import VALID_YEARS

@asset(io_manager_key="warehouse")   # unpartitioned — spans all years
def quarantined_stops(context, duckdb) -> UPath:
    # Filename MUST match the asset key (quarantined_stops.parquet) — the
    # surfacing check derives its read path from asset.key, so a custom name
    # ("quarantine.parquet") 404s the check on a remote warehouse.
    out = WAREHOUSE_BASE / "quarantined_stops.parquet"
    year = "SUBSTR(CAST(STOPDATE AS VARCHAR), 1, 4)"   # string-derive (see trap above)
    valid = ", ".join(f"'{y}'" for y in VALID_YEARS)
    with duckdb.get_connection() as con:
        con.execute(f"""
            COPY (SELECT *, {year} AS quarantined_year
                  FROM read_csv_auto('{SOURCE_CSV}')
                  WHERE {year} NOT IN ({valid})) TO '{out}' (FORMAT PARQUET)
        """)
        n = con.execute(f"SELECT COUNT(*) FROM read_parquet('{out}')").fetchone()[0]
    context.add_output_metadata({"quarantined_row_count": n})
    return out
```

The SD RIPA reference ships this (1,000 `0023` rows set aside, kept out of every per-year aggregate) because that dataset genuinely has the wart and it's a useful worked example — but it's a demonstration of the pattern, not what every scaffold should emit.
