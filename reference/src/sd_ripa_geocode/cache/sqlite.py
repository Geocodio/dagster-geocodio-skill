"""SQLiteGeocodingCache — single-file, add-only point-lookup cache.

Source: concepts/03-cache-policy.md + shared.md. Single table keyed by query
hash. WAL on first connect. Add-only: a second put on the same key is a no-op;
delete first to overwrite. Bulk get_many/put_many collapse round-trips —
per-row I/O serializes badly past ten-thousand rows. Chunk size 5,000 stays
under SQLite's portable parameter cap.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Iterator, Sequence
from dataclasses import asdict
from pathlib import Path

from sd_ripa_geocode.hashing import NormalizedQuery

_CHUNK = 5_000


class SQLiteGeocodingCache:
    def __init__(self, path: str) -> None:
        self.path = path
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as con:
            con.execute("PRAGMA journal_mode=WAL")
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS responses (
                    key TEXT PRIMARY KEY,
                    query JSON,
                    response JSON,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
                """
            )

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self.path)

    def get(self, key: str) -> dict | None:
        with self._connect() as con:
            row = con.execute(
                "SELECT response FROM responses WHERE key = ?", (key,)
            ).fetchone()
        return json.loads(row[0]) if row else None

    def get_many(self, keys: Sequence[str]) -> dict[str, dict]:
        out: dict[str, dict] = {}
        with self._connect() as con:
            for start in range(0, len(keys), _CHUNK):
                chunk = list(keys[start : start + _CHUNK])
                if not chunk:
                    continue
                placeholders = ",".join("?" * len(chunk))
                rows = con.execute(
                    f"SELECT key, response FROM responses WHERE key IN ({placeholders})",
                    chunk,
                ).fetchall()
                for k, resp in rows:
                    out[k] = json.loads(resp)
        return out

    def put(self, key: str, query: NormalizedQuery, response: dict) -> None:
        with self._connect() as con:
            con.execute(
                "INSERT OR IGNORE INTO responses (key, query, response) VALUES (?, ?, ?)",
                (key, json.dumps(asdict(query), default=list), json.dumps(response)),
            )

    def put_many(self, items: Sequence[tuple[str, NormalizedQuery, dict]]) -> None:
        with self._connect() as con:
            for start in range(0, len(items), _CHUNK):
                chunk = items[start : start + _CHUNK]
                con.executemany(
                    "INSERT OR IGNORE INTO responses (key, query, response) VALUES (?, ?, ?)",
                    [
                        (k, json.dumps(asdict(q), default=list), json.dumps(r))
                        for k, q, r in chunk
                    ],
                )

    def delete(self, key: str) -> None:
        with self._connect() as con:
            con.execute("DELETE FROM responses WHERE key = ?", (key,))

    def iter_responses(self) -> Iterator[dict]:
        with self._connect() as con:
            for (resp,) in con.execute("SELECT response FROM responses"):
                yield json.loads(resp)
