"""Asset graph: raw_addresses -> normalized_addresses -> geocoded -> analytical.

Source: shared.md (asset sections) + concepts/01, 04, 05, 07.

NOTE on `context`: it stays UNTYPED in every @asset/@asset_check signature, and
this module deliberately does NOT use `from __future__ import annotations` —
Dagster validates the context parameter by class identity, and PEP 563 string
annotations break that check with a self-contradictory error.

NOTE on the join key: the RIPA sample has NO single unique column (UID and ID
are both 4,872-distinct over 5,000 rows; PID is a within-stop person index, only
12 distinct). The unique grain is (ID, PID). raw_addresses synthesizes a stable
composite `stop_person_key = ID || '-' || PID` and that is the <id_column> the
whole pipeline joins on. See the README "Data warts" section.
"""

from collections.abc import Sequence

import pyarrow as pa
from dagster import (
    Config,
    MetadataValue,
    ResourceParam,
    StaticPartitionsDefinition,
    asset,
    get_dagster_logger,
)
from dagster_duckdb import DuckDBResource
from upath import UPath

from sd_ripa_geocode.cache import GeocodingCache
from sd_ripa_geocode.duckio import ensure_remote_io, warehouse_path
from sd_ripa_geocode.hashing import NormalizedQuery, query_hash
from sd_ripa_geocode.normalize import normalize_address, normalize_query
from sd_ripa_geocode.paths import CENSUS_VINTAGE, SOURCE_CSV, VALID_YEARS, WAREHOUSE_BASE
from sd_ripa_geocode.resources import GeocodioResource

# Year partitions (interview 02 = Year, 1–10 → literal StaticPartitionsDefinition).
# The keys ARE the allow-list: only valid years get a partition, so a "0023" row
# has no partition to land in and can never enter the geocoding/aggregation path.
# Out-of-set rows are captured by the unpartitioned quarantined_stops asset.
YEAR_PARTITIONS = StaticPartitionsDefinition(VALID_YEARS)

# STOPDATE is a string like "2024-05-01" or the corrupt "0023-12-21"; the stop
# year is the first four chars. SUBSTR(...,1,4) in SQL is the single source of
# truth for the derivation — both the per-year ingest filter and the quarantine
# capture key off it so they partition the source CSV cleanly between them.
_YEAR_EXPR = "SUBSTR(CAST(STOPDATE AS VARCHAR), 1, 4)"

# ---------------------------------------------------------------------------
# Census "jam values": the ACS API substitutes large negative sentinels
# (-666666666 = estimate unavailable, plus -999999999/-888888888/...) for
# suppressed or unavailable estimates, and Geocodio passes them through.
# Population and dollars are never negative — coerce any negative to None, or
# the sentinel silently poisons every downstream SUM/AVG/MIN on the column.
# ---------------------------------------------------------------------------


def _acs_value(metric: dict | None):
    v = (metric or {}).get("Total", {}).get("value")
    return v if isinstance(v, (int, float)) and v >= 0 else None


def _first(seq):
    return seq[0] if isinstance(seq, list) and seq else None


def _project_response(response: dict) -> dict:
    """Flatten ONE Geocodio response into the geocoded_* columns.

    Pinned nested paths — do NOT re-derive them from the package docs. A wrong
    ACS path yields a present-but-100%-null column; a missing jam-value coerce
    yields a present-but-poisoned column. Both fail silently past the smoke
    test. append_fields_schema_check is the tripwire for the null case.
    """
    out = {
        "geocoded_lat": None,
        "geocoded_lon": None,
        "geocoded_accuracy": None,
        "geocoded_accuracy_type": "unmatched",
        "geocoded_formatted": None,
        # stable_address_key: Geocodio's universal id for a real-world address —
        # all known spelling/format variants map to one key. Base-result
        # attribute (automatic since v1.11, NOT a `fields` append), so it's not
        # in APPEND_COLS. The canonical dedup column (addresses_by_stable_key).
        "geocoded_stable_address_key": None,
        # --- census appends ---
        "geocoded_tract_geoid": None,
        "geocoded_county_geoid": None,
        # --- acs appends ---
        "geocoded_total_pop": None,
        "geocoded_median_income": None,
        # --- political appends ---
        "geocoded_cd_ocd_id": None,
        "geocoded_cd_number": None,
        "geocoded_cd_name": None,
        "geocoded_stateleg_lower_ocd_id": None,
        "geocoded_stateleg_lower_number": None,
        "geocoded_stateleg_upper_ocd_id": None,
        "geocoded_stateleg_upper_number": None,
    }
    # The official client's `.raw` is ALREADY the top result — it unwraps the
    # per-input {"input", "results"} envelope and picks results[0] (Geocodio
    # sorts by descending accuracy). Do NOT reach for response["results"] here;
    # that key does not exist on `.raw` and every column would come back None.
    # An unmatched or empty input gives `{}`, which stays the all-None row.
    r = response or {}
    if not r:
        return out

    loc = r.get("location") or {}
    out["geocoded_lat"] = loc.get("lat")
    out["geocoded_lon"] = loc.get("lng")  # Geocodio names it "lng", not "lon"
    out["geocoded_accuracy"] = r.get("accuracy")
    out["geocoded_accuracy_type"] = r.get("accuracy_type")
    out["geocoded_formatted"] = r.get("formatted_address")
    out["geocoded_stable_address_key"] = r.get("stable_address_key")  # top-level, not under fields

    fields = r.get("fields") or {}

    # --- census: slice GEOIDs out of the 15-digit full_fips string ---
    # Slice, don't concat components: county_fips is 5-digit (it already embeds
    # the state, e.g. "06073"), so state_fips + county_fips would double it.
    vintage = (fields.get("census") or {}).get(CENSUS_VINTAGE) or {}
    full_fips = vintage.get("full_fips")
    if isinstance(full_fips, str) and len(full_fips) >= 11:
        out["geocoded_tract_geoid"] = full_fips[:11]  # state(2)+county(3)+tract(6)
        out["geocoded_county_geoid"] = full_fips[:5]  # state(2)+county(3)

    # --- acs (pinned paths; _acs_value strips the jam sentinel) ---
    acs = fields.get("acs") or {}
    out["geocoded_total_pop"] = _acs_value(
        (acs.get("demographics") or {}).get("Population by age range")
    )
    out["geocoded_median_income"] = _acs_value(
        (acs.get("economics") or {}).get("Median household income")
    )

    # --- political: district objects, no GEOID; group on ocd_id, never name ---
    cd = _first(fields.get("congressional_districts") or [])
    if cd:
        out["geocoded_cd_ocd_id"] = cd.get("ocd_id")
        dn = cd.get("district_number")  # int for cd, str for stateleg
        out["geocoded_cd_number"] = str(dn) if dn is not None else None
        out["geocoded_cd_name"] = cd.get("name")
    sl = fields.get("state_legislative_districts") or {}  # {"house": [...], "senate": [...]}
    house, senate = _first(sl.get("house") or []), _first(sl.get("senate") or [])
    if house:
        out["geocoded_stateleg_lower_ocd_id"] = house.get("ocd_id")
        dn = house.get("district_number")
        out["geocoded_stateleg_lower_number"] = str(dn) if dn is not None else None
    if senate:
        out["geocoded_stateleg_upper_ocd_id"] = senate.get("ocd_id")
        dn = senate.get("district_number")
        out["geocoded_stateleg_upper_number"] = str(dn) if dn is not None else None
    return out


def _responses_to_arrow(responses, ids, normalized_addrs) -> pa.Table:
    """Row-aligned by position: responses[i] <-> ids[i] <-> normalized_addrs[i].
    The join column is named stop_person_key — the same name normalized_addresses
    and raw_addresses carry — so the LEFT JOIN in `geocoded` lines up."""
    records = []
    for id_value, addr, resp in zip(ids, normalized_addrs, responses):
        rec = {"stop_person_key": id_value, "normalized_address": addr}
        rec.update(_project_response(resp))
        records.append(rec)
    return pa.Table.from_pylist(records)


def _miss_query(geocodio: GeocodioResource, payload) -> NormalizedQuery:
    fields = tuple(sorted({f.lower() for f in geocodio.default_fields}))
    kw = dict(
        endpoint=geocodio.endpoint,
        append_fields=fields,
        address=None,
        components=None,
        coordinates=None,
    )
    if geocodio.endpoint == "reverse":
        kw["coordinates"] = payload
    elif geocodio.endpoint == "components":
        kw["components"] = tuple(sorted(payload.items()))
    else:  # forward / intersection
        kw["address"] = payload
    return NormalizedQuery(**kw)


# ---------------------------------------------------------------------------
# raw_addresses — local-file CSV upstream, composed-address branch, year-partitioned
# ---------------------------------------------------------------------------
@asset(
    partitions_def=YEAR_PARTITIONS,
    io_manager_key="warehouse",
    metadata={"partition_expr": "stop_year"},
)
def raw_addresses(context, duckdb: DuckDBResource) -> UPath:
    # Partitioned by stop year. The partition key is one of VALID_YEARS — the
    # CSV is filtered to rows whose derived year equals it, so "0023" rows never
    # enter any partition (they're captured by quarantined_stops instead).
    year = context.partition_key
    out = WAREHOUSE_BASE / "raw_addresses" / f"{year}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        # Load httpfs only when SOURCE_CSV is actually a URL — keeps the test
        # path (data/sample.csv via SOURCE_CSV monkeypatch) offline.
        if str(SOURCE_CSV).startswith("http"):
            con.execute("INSTALL httpfs; LOAD httpfs;")
            con.execute("SET force_download=true")
        # Writing to S3 needs httpfs even when the source is local.
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        # No single column is unique: synthesize stop_person_key = ID || '-' || PID
        # (the (ID, PID) grain is unique). Compose the geocoder address from
        # BLOCK + STREET + CITYNAME via CONCAT_WS, NULLIF-guarding each part so
        # blanks drop out instead of leaving doubled spaces. ID/PID forced to
        # VARCHAR so the key is a stable string and leading zeros never drop.
        # WHERE clause filters to this partition's year — the derivation is the
        # _YEAR_EXPR shared with quarantined_stops so the two carve the CSV cleanly.
        con.execute(
            f"""
            COPY (
                SELECT
                    CAST(ID AS VARCHAR) || '-' || CAST(PID AS VARCHAR) AS stop_person_key,
                    CONCAT_WS(' ',
                        NULLIF(TRIM(CAST(BLOCK AS VARCHAR)), ''),
                        NULLIF(TRIM(STREET), ''),
                        NULLIF(TRIM(CITYNAME), '')
                    ) AS address,
                    * EXCLUDE (ID, PID),
                    CAST(ID AS VARCHAR) AS ID,
                    CAST(PID AS VARCHAR) AS PID
                FROM read_csv_auto('{SOURCE_CSV}', types={{'ID': 'VARCHAR', 'PID': 'VARCHAR'}})
                WHERE {_YEAR_EXPR} = '{year}'
            ) TO '{out}' (FORMAT PARQUET)
        """
        )
    context.add_output_metadata({"year": year, "out_path": MetadataValue.path(str(out))})
    return out


# ---------------------------------------------------------------------------
# quarantined_stops — the corrupt-year stratum, set aside loudly (unpartitioned)
# ---------------------------------------------------------------------------
# This is an improvisation: the skill's partitioning docs (concepts/02,
# interview/track_a/02) do NOT cover deriving a partition key from a dirty
# column, rows whose key falls outside the valid set, or a quarantine pattern.
# Authored here. The asset reads the WHOLE source CSV, derives the year, and
# captures every row whose year is NOT in VALID_YEARS — the complement of what
# the partitioned raw_addresses ingests. It writes them to quarantine.parquet
# for inspection and emits the count + the offending year set as output
# metadata, so the operator sees the set-aside rows in the Dagster UI. These
# rows never touch the geocoding or aggregation path.
@asset(io_manager_key="warehouse")
def quarantined_stops(context, duckdb: DuckDBResource) -> UPath:
    # Filename MUST match the asset key — the quarantine_surfaced check derives
    # its read path from asset.key (<base>/quarantined_stops.parquet). A custom
    # name (quarantine.parquet) 404s the check on any warehouse.
    out = WAREHOUSE_BASE / "quarantined_stops.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    valid = ", ".join(f"'{y}'" for y in VALID_YEARS)
    with duckdb.get_connection() as con:
        if str(SOURCE_CSV).startswith("http"):
            con.execute("INSTALL httpfs; LOAD httpfs;")
            con.execute("SET force_download=true")
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        con.execute(
            f"""
            COPY (
                SELECT
                    {_YEAR_EXPR} AS quarantined_year,
                    CAST(ID AS VARCHAR) || '-' || CAST(PID AS VARCHAR) AS stop_person_key,
                    * EXCLUDE (ID, PID),
                    CAST(ID AS VARCHAR) AS ID,
                    CAST(PID AS VARCHAR) AS PID
                FROM read_csv_auto('{SOURCE_CSV}', types={{'ID': 'VARCHAR', 'PID': 'VARCHAR'}})
                WHERE {_YEAR_EXPR} NOT IN ({valid})
            ) TO '{out}' (FORMAT PARQUET)
        """
        )
        rows = con.execute(
            f"""
            SELECT quarantined_year, COUNT(*) AS n
            FROM read_parquet('{out}')
            GROUP BY 1 ORDER BY n DESC
        """
        ).fetchall()
    total = sum(n for _, n in rows)
    by_year = {y: n for y, n in rows}
    # Loud log line + UI metadata: the operator cannot miss the set-aside rows.
    context.log.warning(
        f"{total} rows quarantined (year not in {VALID_YEARS}): {by_year}"
    )
    context.add_output_metadata(
        {
            "quarantined_row_count": total,
            "quarantined_years": MetadataValue.json(by_year),
        }
    )
    return out


# ---------------------------------------------------------------------------
# normalized_addresses — the pillar made visible
# ---------------------------------------------------------------------------
def _compose(row):
    # Composed-address branch: raw_addresses already CONCAT_WS'd the parts into
    # the `address` column, so this is a passthrough. row[1] is `address`.
    return str(row[1])


@asset(partitions_def=YEAR_PARTITIONS, io_manager_key="warehouse")
def normalized_addresses(
    context, raw_addresses: UPath, geocodio: GeocodioResource, duckdb: DuckDBResource
) -> UPath:
    out = WAREHOUSE_BASE / "normalized_addresses" / f"{context.partition_key}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        rows = con.execute(
            f"""
            SELECT stop_person_key, address
            FROM read_parquet('{raw_addresses}')
            WHERE address IS NOT NULL
        """
        ).fetchall()

        records = []
        for row in rows:
            composed = _compose(row)
            normalized = normalize_address(composed)
            # endpoint + append_fields come off the resource, with the SAME
            # canonical transform _miss_query uses. This hash is the cache key,
            # so it has to describe the request `geocoded` actually sends: a
            # hardcoded field list here would leave the key unchanged when
            # default_fields (or the census vintage inside it) changes, and the
            # cache would keep serving payloads without the new appends.
            q = normalize_query(
                composed,
                endpoint=geocodio.endpoint,
                append_fields=tuple(sorted({f.lower() for f in geocodio.default_fields})),
            )
            records.append(
                {
                    "stop_person_key": row[0],
                    "raw_address": row[1],
                    "composed_address": composed,
                    "normalized_address": normalized,
                    "query_hash": query_hash(q),
                }
            )

        con.register("normalized", pa.Table.from_pylist(records))
        con.execute(f"COPY (SELECT * FROM normalized) TO '{out}' (FORMAT PARQUET)")
    return out


# ---------------------------------------------------------------------------
# geocoded — the heart of the scaffold
# ---------------------------------------------------------------------------
@asset(partitions_def=YEAR_PARTITIONS, io_manager_key="warehouse")
def geocoded(
    context,
    raw_addresses: UPath,
    normalized_addresses: UPath,
    geocodio: GeocodioResource,
    cache: ResourceParam[GeocodingCache],
    duckdb: DuckDBResource,
) -> UPath:
    out = WAREHOUSE_BASE / "geocoded" / f"{context.partition_key}.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        # Filter unfillable inputs at the SQL boundary; the LEFT JOIN at the
        # final SELECT preserves them with NULL geocoded_* columns.
        rows = con.execute(
            f"""
            SELECT stop_person_key, normalized_address, query_hash
            FROM read_parquet('{normalized_addresses}')
            WHERE normalized_address IS NOT NULL
              AND TRIM(normalized_address) <> ''
        """
        ).fetchall()
        ids = [r[0] for r in rows]
        normalized_addrs = [r[1] for r in rows]
        keys = [r[2] for r in rows]
        context.log.info(f"geocoding {len(rows)} rows with non-empty input")

        hits = cache.get_many(keys)
        # Dedupe misses so duplicate hashes don't pay the API twice.
        miss_map: dict[str, str] = {}
        for k, addr in zip(keys, normalized_addrs):
            if k not in hits and k not in miss_map:
                miss_map[k] = addr

        if miss_map:
            miss_keys = list(miss_map.keys())
            miss_queries = [_miss_query(geocodio, miss_map[k]) for k in miss_keys]
            key_for = dict(zip(miss_queries, miss_keys))

            # Store each batch as it lands, not once at the end: a finished
            # batch is already billed, and a later batch that fails would
            # otherwise take it down with it.
            def store(batch_queries, batch_responses):
                cache.put_many(
                    [(key_for[q], q, r) for q, r in zip(batch_queries, batch_responses)]
                )

            responses = geocodio.geocode_concurrent(miss_queries, on_batch=store)
            hits.update(dict(zip(miss_keys, responses)))

        responses_in_order = [hits[k] for k in keys]
        con.register(
            "responses", _responses_to_arrow(responses_in_order, ids, normalized_addrs)
        )
        con.execute(
            f"""
            COPY (
                SELECT u.*,
                       r.geocoded_lat, r.geocoded_lon,
                       r.geocoded_accuracy, r.geocoded_accuracy_type,
                       r.geocoded_formatted, r.geocoded_stable_address_key,
                       r.geocoded_tract_geoid, r.geocoded_county_geoid,
                       r.geocoded_total_pop, r.geocoded_median_income,
                       r.geocoded_cd_ocd_id, r.geocoded_cd_number, r.geocoded_cd_name,
                       r.geocoded_stateleg_lower_ocd_id, r.geocoded_stateleg_lower_number,
                       r.geocoded_stateleg_upper_ocd_id, r.geocoded_stateleg_upper_number
                FROM read_parquet('{raw_addresses}') u
                LEFT JOIN responses r ON u.stop_person_key = r.stop_person_key
            ) TO '{out}' (FORMAT PARQUET)
        """
        )
    return out


# ---------------------------------------------------------------------------
# Analytical assets — grain = Both (distinct stops AND person-rows).
# Distinct stop is the ID column; person-row is COUNT(*) (one row per person).
# ---------------------------------------------------------------------------
def _agg(con, out: UPath, geoid_col: str, alias: str) -> None:
    # geocoded is year-partitioned (one file per valid year); the analytical
    # assets stay unpartitioned and glob the directory. DuckDB scans every
    # partition in parallel with column pruning — no pd.concat (concepts/02).
    # Quarantined "0023" rows are NOT in this glob, so they never reach the
    # aggregates by construction.
    upstream = warehouse_path(WAREHOUSE_BASE, "geocoded", "*.parquet")
    con.execute(
        f"""
        COPY (
            SELECT {geoid_col} AS {alias},
                   COUNT(DISTINCT ID) AS stop_count,
                   COUNT(*)           AS person_count
            FROM read_parquet('{upstream}')
            WHERE {geoid_col} IS NOT NULL
            GROUP BY 1
            ORDER BY stop_count DESC
        ) TO '{out}' (FORMAT PARQUET)
    """
    )


@asset(deps=[geocoded], io_manager_key="warehouse")
def stops_per_tract(context, duckdb: DuckDBResource) -> UPath:
    out = WAREHOUSE_BASE / "stops_per_tract.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        _agg(con, out, "geocoded_tract_geoid", "tract_geoid")
    return out


@asset(deps=[geocoded], io_manager_key="warehouse")
def stops_per_stateleg_lower(context, duckdb: DuckDBResource) -> UPath:
    # State-leg districts have NO Census GEOID — key on the globally-unique
    # OCD division id, never the name (CA Assembly = lower chamber).
    out = WAREHOUSE_BASE / "stops_per_stateleg_lower.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        _agg(con, out, "geocoded_stateleg_lower_ocd_id", "stateleg_lower_ocd_id")
    return out


@asset(deps=[geocoded], io_manager_key="warehouse")
def stops_per_stateleg_upper(context, duckdb: DuckDBResource) -> UPath:
    # CA Senate = upper chamber.
    out = WAREHOUSE_BASE / "stops_per_stateleg_upper.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        _agg(con, out, "geocoded_stateleg_upper_ocd_id", "stateleg_upper_ocd_id")
    return out


# ---------------------------------------------------------------------------
# addresses_by_stable_key — the canonical dedup. Geocodio's stable_address_key
# is one id per real-world address; every spelling/format variant of that
# address shares it. Collapsing on it answers "how many distinct real places
# are in this data, and how many input variants folded into each." variant_count
# is the headline: the count of distinct raw input addresses that Geocodio
# resolved to the same key. Place-fallback rows (blank BLOCK/STREET → city
# centroid) are excluded — they'd collapse every address-less stop onto one
# key. Both grains kept (distinct stops AND person-rows), per the analytical
# convention above.
# ---------------------------------------------------------------------------
@asset(deps=[geocoded], io_manager_key="warehouse")
def addresses_by_stable_key(context, duckdb: DuckDBResource) -> UPath:
    out = WAREHOUSE_BASE / "addresses_by_stable_key.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    upstream = warehouse_path(WAREHOUSE_BASE, "geocoded", "*.parquet")
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        con.execute(
            f"""
            COPY (
                SELECT geocoded_stable_address_key   AS stable_address_key,
                       any_value(geocoded_formatted) AS formatted,
                       any_value(geocoded_lat)       AS lat,
                       any_value(geocoded_lon)       AS lon,
                       COUNT(DISTINCT address)       AS variant_count,
                       COUNT(DISTINCT ID)            AS stop_count,
                       COUNT(*)                      AS person_count
                FROM read_parquet('{upstream}')
                WHERE geocoded_stable_address_key IS NOT NULL
                  AND COALESCE(geocoded_accuracy_type, '') <> 'place'
                GROUP BY geocoded_stable_address_key
                ORDER BY stop_count DESC
            ) TO '{out}' (FORMAT PARQUET)
        """
        )
    context.add_output_metadata({"out_path": MetadataValue.path(str(out))})
    return out


# ---------------------------------------------------------------------------
# Refreshing appends by stable_address_key. A stable key is a valid forward
# query: Geocodio resolves it straight back to the same address, so a refresh
# asks only for the appends that drifted (a new Congress, a school boundary
# change) instead of re-resolving every address string. Checked live
# 2026-11-22: a key sent as the query returned the same formatted address,
# coordinates and key, plus the requested append.
# ---------------------------------------------------------------------------
def refresh_appends_for_stable_keys(
    stable_keys: Sequence[str],
    fields: Sequence[str],
    geocodio: GeocodioResource,
    cache: GeocodingCache,
    *,
    force: bool = False,
) -> dict[str, dict]:
    """Fetch `fields` for already-known stable keys. Returns {stable_key: response}.

    Same cache, same hash as every other query — the field set is part of the
    key, so a ("cd",) refresh and a later ("school",) refresh get separate
    slots. `force=True` skips the cache read and overwrites: for when you KNOW
    the stored payload is stale and a date-based flush is too broad.
    """
    append_fields = tuple(sorted({f.lower() for f in fields}))
    # Built directly, NOT through normalize_query: the address pipeline
    # upper-cases its input, and an upper-cased key does not match.
    queries = {
        stable_key: NormalizedQuery(
            endpoint="forward",
            address=stable_key,
            components=None,
            coordinates=None,
            append_fields=append_fields,
        )
        for stable_key in dict.fromkeys(stable_keys)  # dedupe, keep order
    }
    hashes = {stable_key: query_hash(q) for stable_key, q in queries.items()}

    cached = {} if force else cache.get_many(list(hashes.values()))
    misses = [stable_key for stable_key in queries if hashes[stable_key] not in cached]
    if misses:

        # Runs per batch, so a batch that fails later can't discard this one.
        def store(batch_queries, batch_responses):
            # An empty response means the key did not resolve. Don't store it: it
            # would replace a good payload under `force`, and pin the miss otherwise.
            resolved = [(q, r) for q, r in zip(batch_queries, batch_responses) if r]
            if force:
                # The cache is add-only (put on an existing key is a no-op), so
                # overwrite is delete-then-put.
                for q, _ in resolved:
                    cache.delete(hashes[q.address])
            cache.put_many([(hashes[q.address], q, r) for q, r in resolved])
            cached.update({hashes[q.address]: r for q, r in resolved})

        geocodio.geocode_concurrent(
            [queries[stable_key] for stable_key in misses],
            fields=list(append_fields),
            on_batch=store,
        )
    get_dagster_logger().info(
        f"stable-key refresh {list(append_fields)}: {len(queries)} keys, "
        f"{len(misses)} fetched, {len(queries) - len(misses)} from cache"
    )
    return {stable_key: cached.get(hashes[stable_key], {}) for stable_key in queries}


class CongressionalDistrictsRefreshConfig(Config):
    # True re-fetches every key even when its payload is cached — the
    # new-Congress / post-redistricting button. Set per run in the launchpad.
    force_refresh: bool = False


# The first run sends every distinct stable key to Geocodio once, in batches,
# on top of what `geocoded` spent. After that it is served from the cache until
# force_refresh is set.
@asset(io_manager_key="warehouse")
def congressional_districts_by_stable_key(
    context,
    config: CongressionalDistrictsRefreshConfig,
    addresses_by_stable_key: UPath,
    geocodio: GeocodioResource,
    cache: ResourceParam[GeocodingCache],
    duckdb: DuckDBResource,
) -> UPath:
    out = WAREHOUSE_BASE / "congressional_districts_by_stable_key.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    refresh_fields = ("cd",)
    with duckdb.get_connection() as con:
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        # ORDER BY: upstream sorts by stop_count, which ties freely. A fixed
        # order keeps batches reproducible — and VCR matches requests on URL,
        # not body, so a replayed batch must line up with the recorded one.
        stable_keys = [
            row[0]
            for row in con.execute(
                f"SELECT stable_address_key FROM read_parquet('{addresses_by_stable_key}') "
                "ORDER BY stable_address_key"
            ).fetchall()
        ]
        responses = refresh_appends_for_stable_keys(
            stable_keys, refresh_fields, geocodio, cache, force=config.force_refresh
        )
        records = []
        for stable_key in stable_keys:
            # Reuse the pinned projection rather than re-deriving the cd path.
            projected = _project_response(responses[stable_key])
            records.append(
                {
                    "stable_address_key": stable_key,
                    "cd_ocd_id": projected["geocoded_cd_ocd_id"],
                    "cd_number": projected["geocoded_cd_number"],
                    "cd_name": projected["geocoded_cd_name"],
                }
            )
        # Explicit schema: from_pylist([]) has no columns, and COPY needs them.
        schema = pa.schema(
            [(name, pa.string()) for name in ("stable_address_key", "cd_ocd_id", "cd_number", "cd_name")]
        )
        con.register("refreshed", pa.Table.from_pylist(records, schema=schema))
        con.execute(f"COPY (SELECT * FROM refreshed) TO '{out}' (FORMAT PARQUET)")
    context.add_output_metadata(
        {
            "rows": len(records),
            "refresh_fields": list(refresh_fields),
            "force_refresh": config.force_refresh,
            "out_path": MetadataValue.path(str(out)),
        }
    )
    return out
