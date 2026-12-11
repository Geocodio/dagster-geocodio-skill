"""NormalizedQuery + the canonical query hash.

Source: concepts/01-normalization-and-hashing.md. The hash is the cache key and
the dedup key at every fan-out point in the pipeline (normalize asset, geocoded
asset, cache, resource). Same hash function, multiple call sites.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass


@dataclass(frozen=True, slots=True)
class NormalizedQuery:
    endpoint: str                                       # forward/components/intersection/reverse
    address: str | None                                 # forward / intersection
    components: tuple[tuple[str, str], ...] | None       # sorted (k, v) pairs (components)
    coordinates: tuple[float, float] | None              # reverse — (lat, lon), rounded to 6
    append_fields: tuple[str, ...]                        # sorted, deduped, lowercased


def query_hash(query: NormalizedQuery) -> str:
    """SHA-256 hex digest of the canonical JSON repr of the five fields.

    No api_version tag: the official client pins the API version internally
    (/v2.2 as of 1.8.0) and exposes no version knob, so there is nothing to
    configure. Dropping it changed every key once, at the 1.4.0 migration — a
    deliberate one-time re-geocode. The pinned version moves with the client,
    so a client upgrade keeps serving entries cached under the older version;
    clear the cache if a release changes a response path you project.

    Boring on purpose. NOT Python's built-in hash() — that's randomized at
    process startup, so the cache would miss after every restart.
    """
    canonical = json.dumps(asdict(query), sort_keys=True, default=list)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
