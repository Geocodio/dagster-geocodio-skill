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

from concurrent.futures import ThreadPoolExecutor

from dagster import ConfigurableResource, get_dagster_logger
from geocodio import Geocodio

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

    # No api_version field: the official client pins /v2 internally and takes no
    # version kwarg. There is nothing to configure and nothing to tag the cache
    # hash with — see hashing.NormalizedQuery.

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
        cache hit can only ever hand the projection a dict — and the library
        exposes no public `GeocodingResult.from_api()` to rehydrate one (26
        sibling models have it; GeocodingResult, GeocodingResponse,
        GeocodioFields and Location do not). Returning `.raw` keeps ONE shape
        flowing through cache, projection, and asset instead of two that have to
        agree. `.raw` is the top result already unwrapped, and `{}` when the
        input didn't match.
        """
        client = self._client()
        payloads = [self._payload(q) for q in queries]
        fields = list(self.default_fields if fields is None else fields)
        # ALWAYS pass a list. Never `payloads[0]` for a one-element batch: a
        # single (non-list) argument makes the client issue a GET, and a single
        # no-match raises InvalidRequestError instead of returning matched=False.
        # Batch mode reports no-match as data; single mode reports it as an
        # exception that would kill the whole asset.
        if self.endpoint == "reverse":
            response = client.reverse(payloads, fields=fields)
        else:
            response = client.geocode(payloads, fields=fields)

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
        self, queries: list[NormalizedQuery], fields: list[str] | None = None
    ) -> list[dict]:
        """Fan `queries` out across `max_concurrent_batches` workers; responses
        come back in the original order.

        Chunks of `batch_size` go to a thread pool. Geocodio documents no
        concurrency cap, so in-flight batches only spend the per-minute request
        budget faster (concepts/06). Each `geocode_batch` call builds its own
        client, so no HTTP session is shared between threads.
        """
        if not queries:
            return []
        chunks = [
            queries[start : start + self.batch_size]
            for start in range(0, len(queries), self.batch_size)
        ]
        if len(chunks) == 1:
            return self.geocode_batch(chunks[0], fields)
        with ThreadPoolExecutor(max_workers=max(1, self.max_concurrent_batches)) as pool:
            # map() yields in submission order, not completion order, so the
            # flattened responses stay aligned with `queries`. A batch that
            # raises re-raises here and fails the asset.
            batches = list(pool.map(lambda chunk: self.geocode_batch(chunk, fields), chunks))
        return [response for batch in batches for response in batch]
