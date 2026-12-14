"""Serve the viewer (reference/web/) with HTTP byte-range support.

PMTiles streams tiles lazily via HTTP Range requests. Python's stdlib
``http.server`` advertises range support but has a long-standing content-length
quirk that the pmtiles JS client refuses ("Server returned no content-length
header or content-length exceeding request"). ``RangeHTTPServer`` does the
range dance correctly and is the smallest dependency that fixes it.

This module exists so ``uv run preview`` (from reference/) is the whole
command — no ``cd``, no remembering the package name, no flags. Materialize the
viewer assets first (stops_geocoded_points, tract_overlay, the *_json sidecars)
so the files it serves exist.
"""

from __future__ import annotations

import argparse
import os
from http.server import HTTPServer
from pathlib import Path

from RangeHTTPServer import RangeRequestHandler

WEB_DIR = Path(__file__).resolve().parent.parent.parent / "web"


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Serve reference/web/ with HTTP byte-range support for PMTiles."
    )
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()

    os.chdir(WEB_DIR)
    print(f"serving {WEB_DIR}")
    print(f"open http://localhost:{args.port}/")
    HTTPServer(("", args.port), RangeRequestHandler).serve_forever()


if __name__ == "__main__":
    main()
