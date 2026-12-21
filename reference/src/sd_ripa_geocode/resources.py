"""GeocodioResource — wraps geocodio-library-python (Geocodio's official client).

Source: shared.md "resources.py" + concepts/06-api-billing.md. Endpoint and
append defaults come from interview 03 and are baked in as Pydantic field
defaults so the asset doesn't repeat them.

The client imports as `from geocodio import Geocodio` from the PyPI package
`geocodio-library-python`. Note the third-party `pygeocodio` package (this
pipeline's previous client) ALSO imports as `geocodio`, exporting
`GeocodioClient` instead — installing both shadows one at random. Pin exactly
one in pyproject.toml.
"""

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed

import httpx
from dagster import ConfigurableResource, get_dagster_logger
from geocodio import Geocodio
from geocodio.exceptions import GeocodioServerError

from sd_ripa_geocode.hashing import NormalizedQuery
from sd_ripa_geocode.paths import CENSUS_VINTAGE


class GeocodioResource(ConfigurableResource):
    api_key: str
    endpoint: str = "forward"
    # appends MUST be list[str], not tuple[str, ...] — Dagster's config system
    # rejects typing-module tuple types with a non-obvious error. (Module-level
    # constants can still be tuples; only annotated config fields are checked.)
    default_fields: list[str] = [
        f"census{CENSUS_VINTAGE}",
        "acs-demographics",
        "acs-economics",
        "cd",
        "stateleg",
    ]
    max_concurrent_batches: int = 4  # published cap ~1,000 requests/min; the response's rate_limit reports yours
    batch_size: int = 1_000          # addresses per batch; up to 9 appends fits the 10k lookups/request ceiling
    # A batch that hits a 429, a 5xx or a dropped connection is retried this
    # many times, waiting retry_backoff_seconds * 3**attempt between tries
    # (5s, 15s, 45s — long enough to outlast a one-minute rate-limit window).
    max_retries: int = 3
    retry_backoff_seconds: float = 5.0

    # No api_version field: the official client pins the API version internally
    # (/v2.2 as of 1.8.0) and takes no version kwarg. There is nothing to
    # configure and nothing to tag the cache hash with — see hashing.query_hash.

    def _client(self) -> Geocodio:
        # Fail early with an actionable message rather than letting an empty key
        # reach the API as an opaque 401 — or, under VCR replay, surface as a
        # confusing cassette-matching error (the empty `api_key=` query param is
        # dropped, so it no longer matches the recorded request). EnvVar resolves
        # a set-but-empty var (e.g. a blank `GEOCODIO_API_KEY=` line in .env) to
        # "", which passes through silently otherwise.
        if not self.api_key or not self.api_key.strip():
            raise ValueError(
                "GEOCODIO_API_KEY is missing or empty. Set it in your environment "
                "or .env file (GEOCODIO_API_KEY=your_key). Get a key at "
                "https://dash.geocod.io/apikey."
            )
        return Geocodio(api_key=self.api_key)

    def _payload(self, query: NormalizedQuery):
        """Return the per-query payload shape for the configured endpoint."""
        if self.endpoint == "reverse":
            return query.coordinates  # (lat, lon) tuple
        if self.endpoint == "components":
            return dict(query.components or ())
        return query.address  # forward / intersection — the normalized address str

    def geocode_batch(
        self, queries: list[NormalizedQuery], fields: list[str] | None = None
    ) -> list[dict]:
        """One POST; one response dict per input, aligned with `queries` order.

        `fields` overrides `default_fields` for this call — the stable-key
        refresh asks for one append, not the full set.

        Returns `.raw` dicts, not the typed models. The cache stores JSON, so a
        cache hit hands the projection a dict. Returning `.raw` keeps ONE shape
        flowing through cache, projection, and asset. `.raw` is the top result
        already unwrapped, and `{}` when the input didn't match. For typed
        access, `GeocodingResult.from_api(d)` (client 1.8.0+) rebuilds a model
        from a stored dict — call it in the projection, so fresh and cached
        results still take the same path.
        """
        client = self._client()
        payloads = [self._payload(q) for q in queries]
        fields = list(self.default_fields if fields is None else fields)
        # ALWAYS pass a list. Never `payloads[0]` for a one-element batch: a
        # single (non-list) argument makes the client issue a GET, and an empty
        # query raises InvalidRequestError there, where batch mode returns it as
        # an unmatched row. (Since client 1.8.0 a single no-match returns
        # matched=False like a batch does; other 422s still raise.) One bad row
        # must come back as data, not as an exception that kills the asset.
        call = client.reverse if self.endpoint == "reverse" else client.geocode
        # Hand-rolled retry, not a new dependency: the official client has no
        # retry option. It raises GeocodioServerError for a 429 and every 5xx;
        # httpx.TransportError covers timeouts and dropped connections (httpx
        # ships with the client). A 4xx such as a bad key or a malformed
        # request is not retried — it would fail the same way again.
        for attempt in range(self.max_retries + 1):
            try:
                response = call(payloads, fields=fields)
                break
            except (GeocodioServerError, httpx.TransportError) as exc:
                if attempt == self.max_retries:
                    raise
                wait = self.retry_backoff_seconds * 3**attempt
                get_dagster_logger().warning(
                    f"Geocodio batch failed ({exc}); retry {attempt + 1}/"
                    f"{self.max_retries} in {wait:g}s"
                )
                time.sleep(wait)

        rl = response.rate_limit
        if rl is not None:
            # The official client surfaces X-RateLimit-* as a typed object, so
            # the published cap is observable instead of guessed. Measured
            # 2026-09-02: a 4-address batch with 2 appends decremented
            # `remaining` by 1 — this window counts requests, not lookups.
            get_dagster_logger().info(
                f"Geocodio rate limit: {rl.remaining}/{rl.limit} remaining "
                f"in the current {rl.period}s window"
            )
        return [r.raw for r in response.results]

    def geocode_concurrent(
        self,
        queries: list[NormalizedQuery],
        fields: list[str] | None = None,
        on_batch: Callable[[list[NormalizedQuery], list[dict]], None] | None = None,
    ) -> list[dict]:
        """Fan `queries` out across `max_concurrent_batches` workers; responses
        come back in the original order.

        Chunks of `batch_size` go to a thread pool. Geocodio documents no
        concurrency cap, so in-flight batches only spend the per-minute request
        budget faster (concepts/06). Each `geocode_batch` call builds its own
        client, so no HTTP session is shared between threads.

        `on_batch(chunk_queries, chunk_responses)` runs on the calling thread as
        each batch finishes. Pass the cache write here: a finished batch is paid
        for, so it must be stored before a later batch gets the chance to fail.
        If a batch still fails after its retries, the batches already in flight
        finish and reach `on_batch` first, then the first error is raised — the
        rerun finds them in the cache and pays only for what is left. If
        `on_batch` itself raises, or the run is interrupted, the queued batches
        are cancelled and the error propagates.
        """
        if not queries:
            return []
        chunks = [
            queries[start : start + self.batch_size]
            for start in range(0, len(queries), self.batch_size)
        ]
        results: list[list[dict] | None] = [None] * len(chunks)
        first_error: Exception | None = None
        with ThreadPoolExecutor(max_workers=max(1, self.max_concurrent_batches)) as pool:
            futures = {
                pool.submit(self.geocode_batch, chunk, fields): index
                for index, chunk in enumerate(chunks)
            }
            try:
                for future in as_completed(futures):
                    index = futures[future]
                    if future.cancelled():
                        continue
                    try:
                        results[index] = future.result()
                    except Exception as exc:  # noqa: BLE001 -- re-raised below
                        if first_error is None:
                            first_error = exc
                            # Don't start (and pay for) batches still in the queue.
                            # cancel() per future, NOT pool.shutdown(cancel_futures=
                            # True): shutdown drops queued items without waking
                            # as_completed, and this loop would wait forever.
                            for pending in futures:
                                pending.cancel()
                        continue
                    if on_batch is not None:
                        on_batch(chunks[index], results[index])
            finally:
                # Reached with batches still queued only when this loop is cut
                # short: `on_batch` raised (the cache write failed) or Dagster
                # interrupted the run. Leaving the `with` block would otherwise
                # send every queued batch, billed and never stored.
                for pending in futures:
                    pending.cancel()
        if first_error is not None:
            raise first_error
        # Indexed by submission order, not completion order, so the flattened
        # responses stay aligned with `queries`.
        return [response for batch in results for response in batch]
