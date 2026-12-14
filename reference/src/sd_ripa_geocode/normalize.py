"""Address normalization + the NormalizedQuery entry point.

Source: concepts/01-normalization-and-hashing.md. The regex pipeline collapses
variant spellings of one place to a single canonical form before the cache, the
API, or asset dedup look at them. Get this wrong and the cache is decorative.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from sd_ripa_geocode.hashing import NormalizedQuery

# USPS full-name -> abbreviation. Maps full names to abbreviations only; it does
# NOT canonicalize already-abbreviated forms (BL, AV). Add an abbrev->abbrev pass
# if you want canonical output. Override or extend without forking the file.
USPS_STREET_TYPES: dict[str, str] = {
    "STREET": "ST",
    "AVENUE": "AVE",
    "BOULEVARD": "BLVD",
    "DRIVE": "DR",
    "ROAD": "RD",
    "LANE": "LN",
    "COURT": "CT",
    "PLACE": "PL",
    "TERRACE": "TER",
    "CIRCLE": "CIR",
    "HIGHWAY": "HWY",
    "PARKWAY": "PKWY",
    "TRAIL": "TRL",
    "SQUARE": "SQ",
    "EXPRESSWAY": "EXPY",
}

# Directionals. Without this, "W DIVERSEY" and "WEST DIVERSEY" never share a
# cache key. Known over-reach: it also abbreviates directions that are part of a
# street NAME ("WEST END AVE" -> "W END AVE"). Both spellings still land on the
# same key, and Geocodio resolves the abbreviated form; that's the point where
# hand-rolled rules should stop and the geocoder's own parser takes over.
DIRECTIONS: dict[str, str] = {"NORTH": "N", "SOUTH": "S", "EAST": "E", "WEST": "W"}

# Per-dataset city/state suffix. EMPTY here: the upstream RIPA data has a
# CITYNAME column (SAN DIEGO), which the raw_addresses asset folds into the
# composed `address` via CONCAT_WS — so locality context already rides in the
# composed string before normalize runs. See concepts/01 "City-scoped datasets"
# / "Per-row composition" for why this is load-bearing. Fill it in only if your
# composed addresses lack city/state context.
CITY_STATE = ""

_FLOAT_SUFFIX = re.compile(r"\b(\d+)\.0\b")
# Punctuation becomes a space, anywhere in the string. Stripping it only at the
# end missed "AVE." once CITY_STATE pushed it mid-string, and "W." never matched
# the directional table.
_PUNCT = re.compile(r"[.,;:#]")
_DIRECTION_RE = re.compile(r"\b(" + "|".join(DIRECTIONS) + r")\b")
_STREET_TYPE_RE = re.compile(r"\b(" + "|".join(USPS_STREET_TYPES) + r")\b")
_WS = re.compile(r"\s+")


def normalize_address(raw: str) -> str:
    """Deterministic regex pipeline (concepts/01). Order matters: the float
    suffix goes before punctuation, or "4400.0" turns into "4400 0"."""
    s = (str(raw) + CITY_STATE).upper()
    s = _FLOAT_SUFFIX.sub(r"\1", s)  # CSV wart: "4400.0" -> "4400"
    s = s.replace("&", " AND ")  # intersections
    s = _PUNCT.sub(" ", s)
    s = _DIRECTION_RE.sub(lambda m: DIRECTIONS[m.group(1)], s)
    s = _STREET_TYPE_RE.sub(lambda m: USPS_STREET_TYPES[m.group(1)], s)
    return _WS.sub(" ", s).strip()


def normalize_query(
    raw: str | Mapping[str, str] | tuple[float, float],
    *,
    endpoint: str,
    append_fields: Iterable[str] = (),
) -> NormalizedQuery:
    """Entry point assets call. The `raw` shape varies by endpoint; for this
    forward-endpoint scaffold, `raw` is a free-text address string."""
    fields = tuple(sorted({f.lower() for f in append_fields}))
    if endpoint == "reverse":
        lat, lon = raw  # type: ignore[misc]
        return NormalizedQuery(
            endpoint=endpoint,
            address=None,
            components=None,
            coordinates=(round(float(lat), 6), round(float(lon), 6)),
            append_fields=fields,
        )
    if endpoint == "components":
        comps = tuple(sorted((k, normalize_address(v)) for k, v in dict(raw).items()))  # type: ignore[union-attr]
        return NormalizedQuery(
            endpoint=endpoint,
            address=None,
            components=comps,
            coordinates=None,
            append_fields=fields,
        )
    # forward / intersection both land on .address
    address = normalize_address(raw)  # type: ignore[arg-type]
    return NormalizedQuery(
        endpoint=endpoint,
        address=address,
        components=None,
        coordinates=None,
        append_fields=fields,
    )


# usaddress is NOT wired by default — the escape hatch for free-text inputs the
# regex pipeline can't reach. Switch it on without an extra install step.
if False:  # noqa: SIM223 -- intentional opt-in guard, see concepts/01
    import usaddress  # noqa: F401
