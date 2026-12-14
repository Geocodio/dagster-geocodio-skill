# Cache policy

The cache is the difference between paying Geocodio once per distinct query and paying once per row. For a 100k-row input with 40k distinct queries (the Chicago anecdote ratio from doc 01), that's a 60% bill reduction the first run and ~100% on every re-run -- millions of rows that dedup heavily won't significantly grow the cache. Caching is critical for cost control and optimal speed.

Our default implementation uses SQLite for the cache because it is fast at row-centric operations.

## Cache is a Resource, not an IOManager

The asset orchestrates `cache.get_many` → API → `cache.put_many` explicitly. The cache is a Dagster Resource (injected as a typed parameter), not an IOManager (which would tie cache I/O to the asset's input/output serialization).

This matters because the cache's lifecycle doesn't match the asset's. An asset materializes once and writes one parquet; the cache gets hit thousands of times during that materialization and re-used across every later materialization. Putting cache I/O on the IOManager would conflate "where my parquet lives" with "where my cached responses live" — two stores with different write patterns, different durability needs, and different backends.

Keeping the cache as a Resource also makes the swappability explicit. The asset code calls `cache.get_many(...)`; the SQLite backend and the DuckDB backend implement the same `GeocodingCache` protocol, and definitions.py picks one. The asset doesn't change.

## Add-only as the default

The default policy: the first response wins. A second `put` with the same key is a no-op. To overwrite, `delete` first.

This sounds restrictive until you think about what re-fetching means. Every call costs money; every re-fetch overwrites a known-good response with a maybe-different one. The conservative default — keep what you have — is right for the long tail of stable addresses. The cases where you *do* want to refresh (vendor data update, accuracy threshold changed, known-bad row caught downstream) are explicit operations, not defaults.

## The four invalidation models

When you do need to invalidate, four models cover the territory:

1. **None** — add-only forever. The default. Right when the input domain is stable (street addresses don't move).
2. **Time-based** — flush entries older than a cutoff. Right when the source is known to refresh on a cadence (Geocodio re-runs its base data periodically; once a year is plenty for most users).
3. **Accuracy-driven** — flush entries whose accuracy is below a new floor you've adopted. Right when you've raised the bar and want to give Geocodio a chance to do better.
4. **Explicit flush** — delete by key. Right when downstream review caught a known-bad response and you want to re-fetch that specific row.

Ship #1; document the rest as named operations the user can run when the situation calls for it. The reference ships the primitives, not a CLI — see `reference/src/sd_ripa_geocode/cache/sqlite.py`: `delete(key)` is model 4, `iter_responses()` is the scan models 2 and 3 sweep over, and the table's `created_at` column is what a time-based flush filters on. Wire them to whatever entry point suits the project (a Dagster op, `python -m`, a one-off script); the shape of the invalidation *policy* is the part worth being opinionated about, not the shape of its front door.

## Cache and warehouse are separate concerns

The cache is a point-lookup store. Keyed by query hash, backed by SQLite or DuckDB as a single file, optimized for "give me the response for this key" and "store this batch of responses." Single-writer.

The warehouse is a partitioned parquet directory. Keyed by partition, scanned analytically, optimized for "give me a column from every file." Multi-reader, multi-writer at the directory level.

The geocoded asset bridges them: `cache.get_many` for the lookups, parquet `COPY TO` for the asset's output. Two stores, two backends, two purposes. Don't conflate them; don't try to use one for the other's job.

## Scale: per-row vs bulk

Per-row `get` / `put` is fine for hundreds of rows but serializes badly at ten-thousand-plus. SQLite's WAL mode lets readers and writers coexist, but every `put` is still a transaction, every transaction is a fsync, and fsyncs at 10k/sec aren't a thing.

`get_many` / `put_many` collapse the round-trips. One connection per chunk, `WHERE key IN (...)` for reads, `executemany` for writes, the whole batch in one transaction. The reference uses a chunk size of **5,000** — comfortably under SQLite's historic 999-parameter cap (the relevant pragma raised it to 32,766 in 3.32+, but 5k stays portable) and large enough that per-round-trip overhead is noise.

The asset pattern: dedupe to distinct keys at the asset boundary, `cache.get_many(distinct_keys)`, send the misses to the API in concurrent batches, `cache.put_many(batch_responses)` as each batch returns. Per-row I/O is the wrong unit. The API batch is the unit.

Write per batch, not once when the fan-out drains. A batch that has returned is already billed; if the write waits for every batch and one of them fails, the finished ones are lost and the rerun pays for them again.

## Code shape

```python
from typing import Iterator, Protocol, Sequence, runtime_checkable


@runtime_checkable
class GeocodingCache(Protocol):
    def get(self, key: str) -> dict | None: ...
    def get_many(self, keys: Sequence[str]) -> dict[str, dict]: ...
    def put(self, key: str, query: NormalizedQuery, response: dict) -> None: ...
    def put_many(
        self, items: Sequence[tuple[str, NormalizedQuery, dict]]
    ) -> None: ...
    def delete(self, key: str) -> None: ...
    def iter_responses(self) -> Iterator[dict]: ...
```

Six methods. `get_many` and `put_many` are the load-bearing pair. `iter_responses` exists for the post-fetch place-identity scan (the `stable_address_key` dedup in doc 01) — it walks the response space without re-deriving query hashes from upstream.

The Protocol is `runtime_checkable` so a misconfigured backend fails at definitions.py construction time, not on the first cache hit during materialization.
