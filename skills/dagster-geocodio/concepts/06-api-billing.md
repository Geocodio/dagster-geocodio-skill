# API and billing

The billing model is straightforward: one lookup per base geocode, plus one lookup per append field.

A forward-geocode of an address with no appends is one lookup. The same address with `census` appended is two. With `census` + `acs-economics` + `acs-demographics` it's four. The math is linear in append fields, and the appends compound across the row count.

Pick the append fields you actually need. If you're aggregating to tract level, `census` is essential and the ACS appends ride along for free vs running a separate Census API call. If you're only interested in lat/lon, skip every append.

## Dedup is the first cost lever

Per-row × per-lookup math gives the **upper bound** on cost. The cache pattern (concepts/03) collapses that down by the input's repeat structure. Real lookup count is `min(N_rows, N_distinct_normalized_keys) × (1 + appends)`. The dedup ratio is usually the biggest factor in the actual bill.

Dedup ratios from real datasets:

| Dataset                                   | Rows     | Distinct keys                | Ratio    |
|-------------------------------------------|----------|------------------------------|----------|
| ICE 287(g) participating agencies         | 1,832    | ~1,559                       | ~1.2×    |
| Chicago crime incidents (one year)        | ~280,000 | ~10–20k                      | ~14–28×  |
| RIPA traffic stops (one agency-year)      | ~50,000  | ~2–5k (intersection-heavy)   | ~10–25×  |

The dedup factor is per-dataset, not predictable from row count alone — block-anonymized municipal data dedupes ~20× because every block sees many incidents; one-row-per-business filings dedupe ~1× because each row is a unique address; political donations often see more deduplication than you might expect because of donors who give to multiple campaigns or regularly donate. **The ratio also depends on the endpoint:** that ~20× is the *forward* number (you hash the block string). Reverse-geocoding the same data hashes the *coordinate*, every incident sits at a distinct point, and it dedupes ~1× within a run — the 2026-05-31 crime burn measured 735 distinct of 748. For reverse, the cache pays off across re-runs (100% hit), not within a single run; don't quote a forward-style dedup discount on a reverse job. **Run a sample first.** Track A's 01a scan reports the ratio cheaply (distinct addresses / total in a 100-row read) before you commit to a full run.

Quote the upper bound honestly, in lookups: "Up to N lookups if every row is unique; about N/ratio after dedup, pending a sample scan." Hiding the dedup factor or quoting the wrong number burns trust the first time someone runs the math themselves.

**Don't quote a dollar rate.** This skill carries no price on purpose: rates and free tiers change, and a rate recalled from memory is how a plan ends up quoting a stale number with confidence. Give the lookup count and point the user at [geocod.io/pricing](https://www.geocod.io/pricing/) to turn it into dollars for their plan.

## Batch is significantly more efficient than per-row

Geocodio's batch endpoint accepts up to **10,000 lookups per request** — that's addresses × (1 + append fields). A 10k-address batch with no appends is 10,000 lookups; the same batch with `census` appended is 20,000 lookups and won't fit. The scaffold defaults `batch_size` to **1,000 addresses**, which leaves headroom for up to eight appends (1,000 × 9 = 9,000 lookups) before hitting the per-batch ceiling.

Inside the cap, batching wins on overhead. Per-row calls make one HTTP round-trip per address; batches collapse a thousand rows into a single round-trip. The per-lookup billing rate is identical, but the wall-clock difference is the gap between "this job takes the afternoon" and "this job takes a coffee break."

The scaffolded `GeocodioResource` batches by default. Per-row calls are a code path you'd reach for only when responses need streaming (rare for geocoding) or when integrating into a request-response handler where latency on a single row matters more than throughput.

## The rate-limit question

Geocodio's published pay-as-you-go cap is **1,000 lookups per minute** (per the [pricing page](https://www.geocod.io/pricing/)). A lookup is one input × one field — a batch of 1,000 addresses with `census` + two ACS appends is **4,000 lookups**, which would saturate the per-minute budget in a single call under a strict reading. The Self-Serve Unlimited tier removes the cap.

Because Geocodio's limits depend on your plan and have increased over time, **instrument the rate-limit response headers** (`X-RateLimit-Limit`, `X-RateLimit-Remaining`, `X-RateLimit-Reset`) rather than hard-code a constant. The API returns these on every response; logging them once per batch tells you exactly what your account's cap is and how much headroom is left.

**The official client surfaces them as a typed object.** Every `GeocodingResponse` carries `.rate_limit` — `RateLimit(limit=1000, remaining=991, reset=None, period=60)` — so the scaffolded `geocode_batch` logs your account's real numbers once per batch instead of guessing. (This used to be impossible: the previous `pygeocodio` client discarded the headers, and this doc told you to spot-check them by hand.)

**They count requests, not lookups.** The wording has drifted over the years — the pricing page has said "lookups per minute," a Geocodio founder has said "requests per minute" — so we measured rather than picked a side. A 4-address batch with 2 appends decremented `remaining` by exactly **1** (2026-09-02). That is one observation on one account, and it is the number your own logs will confirm or contradict in the first minute of a real run; treat `.rate_limit` as the authority for your plan, not this paragraph. It does mean the 4-concurrent default is conservative: four in-flight batches of 1,000 addresses each spend 4 of a 1,000/min budget, and the binding constraint at scale is the 10,000-lookup ceiling *per request*, not the per-minute window.

Geocodio imposes no documented concurrency cap. Concurrent batches just spend the per-minute budget faster. The scaffolded `GeocodioResource` defaults `max_concurrent_batches` to **4** as a starting point — fine for hundreds of rows, but at six-figure row counts with append-heavy fields, you may want to watch the headers and back off if you're hitting the cap. Per-batch fan-out is cheap; over-running the cap returns 429s. The scaffolded `geocode_batch` retries a 429, a 5xx or a dropped connection three times with a growing wait (5s, 15s, 45s) before it fails the run.

Cost still matters even with headroom. The cache is always a good idea precisely because the API is fast and cheap enough that the lazy pattern (re-fetch every row every run) silently piles up bills and slows down geocoding considerably. Cache, then batch, then concurrent.

## Concurrent fan-out

The pattern:

1. At the asset, dedupe rows to distinct query hashes.
2. `cache.get_many(distinct_keys)` returns the hits.
3. Misses go into a queue of batches (5,000 keys each, say).
4. A thread pool with `max_concurrent_batches` workers drains the queue.
5. As each batch returns, `cache.put_many(batch_responses)` stores it right away, and the responses join into a single accumulator.
6. If a batch fails after its retries, batches already in flight finish and are stored, queued ones are cancelled, and the error is raised. The rerun finds the stored batches in the cache and pays only for the rest.

The reference build added the concurrent-batch piece in #41 and the bulk `put_many` in #42; both were measurable improvements at six-figure row counts. At hundreds of rows, defaults are fine and the threading is harmless overhead.

## Code shape

```python
from dagster import ConfigurableResource


class GeocodioResource(ConfigurableResource):
    api_key: str
    max_concurrent_batches: int = 4   # starting point — watch X-RateLimit-* headers in production
    batch_size: int = 1_000           # addresses per batch (×(1+appends) = lookups, ceiling 10k)
    max_retries: int = 3              # per batch, on 429 / 5xx / dropped connection
    retry_backoff_seconds: float = 5.0  # wait = this × 3**attempt
    # No api_version: the official client pins the API version internally, no version kwarg

    def geocode_batch(
        self,
        queries: list[NormalizedQuery],
    ) -> list[dict]:
        """One batch POST; returns raw responses aligned with queries."""
        ...

    def geocode_concurrent(
        self,
        queries: list[NormalizedQuery],
        on_batch=None,
    ) -> list[dict]:
        """Fan `queries` out across `max_concurrent_batches` workers,
        returning responses in the original order. `on_batch(queries,
        responses)` runs as each batch finishes — the cache write goes here."""
        ...
```

The resource wraps Geocodio's official [`geocodio-library-python`](https://pypi.org/project/geocodio-library-python/) (imports as `from geocodio import Geocodio`), not a hand-rolled `requests` client. PyPI name and import name diverge because the literal `geocodio` PyPI package is unrelated and has broken py3 imports — a `pillow`-ships-`PIL` situation. Don't install the third-party `pygeocodio` beside it: that package also imports as `geocodio`, and whichever lands second wins.

`client.geocode(addresses, fields=...)` returns a `GeocodingResponse` with `.results` (one `GeocodingResult` per input, position-aligned), `.raw`, and `.rate_limit`. The response is not itself a list — go through `.results`. Pass each result's `.raw` to the cache: it's a plain dict, it's already the top result unwrapped, and it's `{}` for an unmatched input. The cache stores JSON, so a cache hit hands the projection a dict no matter what. Keeping `.raw` everywhere means one shape through cache, projection, and asset. For typed access, `GeocodingResult.from_api(d)` (client 1.8.0+) rebuilds a model from a stored dict.
