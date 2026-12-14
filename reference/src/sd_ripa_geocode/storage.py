"""ParquetIOManager — path-passing, not DataFrame-loading.

Source: concepts/07-analytical-surface.md. The asset body owns the parquet write
(via DuckDB COPY TO); this IOManager just owns the path convention
(<base>/<asset>/<partition>.parquet) and returns the path on load so downstream
assets open DuckDB against it. It never loads a DataFrame — that's the point.
"""

from __future__ import annotations

from dagster import InputContext, OutputContext, UPathIOManager
from upath import UPath


class ParquetIOManager(UPathIOManager):
    extension = ".parquet"

    def dump_to_path(self, context: OutputContext, obj: UPath, path: UPath) -> None:
        # The asset already wrote the parquet via DuckDB COPY TO; nothing to do
        # here but confirm the path is where Dagster expects it.
        _ = obj

    def load_from_path(self, context: InputContext, path: UPath) -> UPath:
        # Return the path itself, not a loaded object. Downstream opens DuckDB.
        return path
