"""Cartography: polygon fetch + choropleth export.

Source: concepts/05-cartography.md + shared.md cartography section.

Vintage MUST match Geocodio's census append vintage (CENSUS_VINTAGE). The
tract choropleth is fully wired (Census Cartographic Boundary tract shapefile,
filtered to San Diego County, joined to stops_per_tract on tract_geoid).

The state-legislative-district choropleths are STUBS. State-leg appends carry
no Census GEOID — the analytical assets key on the OCD division id
(`*_ocd_id`), which has no join column in the Census SLDL/SLDU cartographic
shapefiles (those key on GEOID = STATEFP+SLDLST/SLDUST). Bridging OCD id to the
shapefile GEOID is a crosswalk the templates do not provide. Wire your polygon
source + crosswalk where marked. See README "Cartography" and the final report's
template-gap note.
"""

import shutil
import subprocess
import urllib.request

from dagster import asset
from dagster_duckdb import DuckDBResource
from upath import UPath

from sd_ripa_geocode.duckio import ensure_remote_io, warehouse_path
from sd_ripa_geocode.paths import CENSUS_VINTAGE, WAREHOUSE_BASE

# Vintage-pinned Census Cartographic Boundary tract file. Must equal the
# Geocodio census append vintage (CENSUS_VINTAGE) or GEOIDs collide on different
# shapes.
CARTOGRAPHY_VINTAGE = CENSUS_VINTAGE
TRACT_CB_URL = (
    f"https://www2.census.gov/geo/tiger/GENZ{CARTOGRAPHY_VINTAGE}/shp/"
    f"cb_{CARTOGRAPHY_VINTAGE}_us_tract_500k.zip"
)

# San Diego County (single-county scope — RIPA data is SDPD).
SD_STATE_FIPS = "06"
SD_COUNTY_FIPS = "073"

_LOCAL_TRACT_ZIP = "data/cb_tract.zip"
_TRACT_SHP_INSIDE = f"cb_{CARTOGRAPHY_VINTAGE}_us_tract_500k.shp"


def _maybe_write_pmtiles(context, geojson_out, layer: str):
    if not shutil.which("tippecanoe"):
        context.log.warning(
            "tippecanoe not on PATH; wrote GeoJSON only. Install tippecanoe "
            "(https://github.com/felt/tippecanoe) to emit PMTiles for tiled web maps."
        )
        return
    pmtiles_out = geojson_out.with_suffix(".pmtiles")
    try:
        subprocess.run(
            ["tippecanoe", "-o", str(pmtiles_out), "--force", "-zg",
             "--projection=EPSG:4326", "-l", layer, str(geojson_out)],
            check=True,
        )
    except subprocess.CalledProcessError as e:
        context.log.warning(f"tippecanoe failed ({e}); wrote GeoJSON only.")


@asset(io_manager_key="warehouse")
def tract_polygons(context, duckdb: DuckDBResource) -> UPath:
    """Download the Census CB tract shapefile once, filter to San Diego County,
    write tract_geoid + WKB geometry to parquet."""
    out = WAREHOUSE_BASE / "tract_polygons.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    local_zip = UPath(_LOCAL_TRACT_ZIP)
    local_zip.parent.mkdir(parents=True, exist_ok=True)
    # DuckDB spatial's GDAL bundle does NOT support /vsicurl/ for zipped
    # shapefiles — download to a local file first (idempotent).
    if not local_zip.exists():
        urllib.request.urlretrieve(TRACT_CB_URL, str(local_zip))
    shp = f"/vsizip/{local_zip}/{_TRACT_SHP_INSIDE}"
    with duckdb.get_connection() as con:
        con.execute("INSTALL spatial; LOAD spatial;")
        if str(out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        con.execute(
            f"""
            COPY (
                SELECT GEOID AS tract_geoid, ST_AsWKB(geom) AS geom_wkb
                FROM ST_Read('{shp}')
                WHERE STATEFP = '{SD_STATE_FIPS}'
                  AND COUNTYFP = '{SD_COUNTY_FIPS}'
            ) TO '{out}' (FORMAT PARQUET)
        """
        )
    return out


@asset(deps=["stops_per_tract", "tract_polygons"], io_manager_key="warehouse")
def tract_choropleth(context, duckdb: DuckDBResource) -> UPath:
    geojson_out = WAREHOUSE_BASE / "tract_choropleth.geojson"
    geojson_out.parent.mkdir(parents=True, exist_ok=True)
    agg = warehouse_path(WAREHOUSE_BASE, "stops_per_tract.parquet")
    polys = warehouse_path(WAREHOUSE_BASE, "tract_polygons.parquet")
    with duckdb.get_connection() as con:
        con.execute("INSTALL spatial; LOAD spatial;")
        if str(geojson_out).startswith(("s3://", "gs://", "az://")):
            ensure_remote_io(con)
        # Pass GDAL a real GEOMETRY column — never ST_AsGeoJSON(...) AS geometry
        # (that yields null top-level geometry on every Feature).
        con.execute(
            f"""
            COPY (
                SELECT ST_GeomFromWKB(p.geom_wkb) AS geom,
                       p.tract_geoid, a.stop_count, a.person_count
                FROM read_parquet('{polys}') p
                LEFT JOIN read_parquet('{agg}') a USING (tract_geoid)
            ) TO '{geojson_out}' (FORMAT GDAL, DRIVER 'GeoJSON')
        """
        )
    _maybe_write_pmtiles(context, geojson_out, "tracts")
    return geojson_out


# --- State-legislative-district polygons: STUBS (no GEOID join key) ----------
@asset(io_manager_key="warehouse")
def stateleg_lower_polygons(context, duckdb: DuckDBResource) -> UPath:
    # wire your polygon source here — CA State Assembly (lower) districts.
    # The Census SLDL cartographic shapefile keys on GEOID (STATEFP+SLDLST);
    # the analytical asset keys on the OCD division id. You need a crosswalk
    # from ocd_id -> SLDLST to make the choropleth join. The templates do not
    # ship that crosswalk. See README "Cartography".
    raise NotImplementedError("wire CA Assembly (lower) polygon source + ocd_id crosswalk here")


@asset(io_manager_key="warehouse")
def stateleg_upper_polygons(context, duckdb: DuckDBResource) -> UPath:
    # wire your polygon source here — CA State Senate (upper) districts.
    # Same OCD-id-vs-GEOID crosswalk gap as the lower chamber.
    raise NotImplementedError("wire CA Senate (upper) polygon source + ocd_id crosswalk here")
