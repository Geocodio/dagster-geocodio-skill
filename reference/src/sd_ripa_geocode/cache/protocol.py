"""GeocodingCache Protocol.

Source: concepts/03-cache-policy.md. The cache is a Resource, not an IOManager:
the asset orchestrates cache.get_many -> API -> cache.put_many explicitly. Six
methods; get_many/put_many are the load-bearing pair (bulk, not per-row).
runtime_checkable so a misconfigured backend fails at definitions.py
construction time, not on the first cache hit.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Protocol, runtime_checkable

from sd_ripa_geocode.hashing import NormalizedQuery


@runtime_checkable
class GeocodingCache(Protocol):
    def get(self, key: str) -> dict | None: ...
    def get_many(self, keys: Sequence[str]) -> dict[str, dict]: ...
    def put(self, key: str, query: NormalizedQuery, response: dict) -> None: ...
    def put_many(self, items: Sequence[tuple[str, NormalizedQuery, dict]]) -> None: ...
    def delete(self, key: str) -> None: ...
    def iter_responses(self) -> Iterator[dict]: ...
