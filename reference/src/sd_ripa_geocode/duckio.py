"""Shared DuckDB helpers for a remote (S3/GCS/Azure) warehouse.

Both surfaced from the SD RIPA S3 live test (2026-06-01): the template's
inline `INSTALL httpfs; LOAD httpfs;` guard and its f-string path composition
both worked locally but broke against real S3. Centralized here so the asset
bodies and the check factories share one bootstrap and one path rule.
"""


def ensure_remote_io(con) -> None:
    """Bootstrap a DuckDB connection for remote read/write.

    httpfs is the transport; the `aws` extension + an s3 secret using the AWS
    SDK credential chain (ambient profile / env vars / instance role) are the
    auth. httpfs ALONE issues anonymous requests and S3 returns HTTP 403 — the
    guard must configure credentials, not just load the extension. Region is
    the warehouse bucket's region.
    """
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute("INSTALL aws; LOAD aws;")
    con.execute(
        "CREATE OR REPLACE SECRET ripa_s3 "
        "(TYPE s3, PROVIDER credential_chain, REGION 'us-east-1');"
    )


def warehouse_path(base, *parts) -> str:
    """Compose `base / parts...` as a string for read_parquet / COPY TO.

    Uses UPath division, NOT f-string interpolation: an `S3Path` keeps a
    trailing slash, so `f"{base}/{name}.parquet"` yields
    `s3://bucket//name.parquet` — a DIFFERENT key on S3 than the one the asset
    wrote with `base / name`. POSIX silently collapses the `//`, which is why
    the f-string form passes locally and only diverges on a remote warehouse.
    """
    p = base
    for part in parts:
        p = p / part
    return str(p)
