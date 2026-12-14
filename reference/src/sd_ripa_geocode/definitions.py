from dagster import Definitions, EnvVar
from dagster_duckdb import DuckDBResource

from sd_ripa_geocode.assets import (
    addresses_by_stable_key,
    congressional_districts_by_stable_key,
    geocoded,
    normalized_addresses,
    quarantined_stops,
    raw_addresses,
    stops_per_stateleg_lower,
    stops_per_stateleg_upper,
    stops_per_tract,
)
from sd_ripa_geocode.cache import SQLiteGeocodingCache
from sd_ripa_geocode.cartography import (
    tract_choropleth,
    tract_polygons,
    # stateleg_lower_polygons,   # stub — raise NotImplementedError; wire then uncomment
    # stateleg_upper_polygons,   # stub — raise NotImplementedError; wire then uncomment
)
from sd_ripa_geocode.checks import (
    accuracy_floor_check,
    append_fields_schema_check,
    expected_behavior_check,
    place_fallback_rate_check,
    quarantine_surfaced_check,
    unmatched_rate_check,
)
from sd_ripa_geocode.paths import WAREHOUSE_BASE
from sd_ripa_geocode.resources import GeocodioResource
from sd_ripa_geocode.storage import ParquetIOManager
from sd_ripa_geocode.viewer import (
    pipeline_summary_json,
    stops_by_tract_json,
    stops_geocoded_points,
    top_addresses_json,
    tract_overlay,
)

# Schema expectation from interview 03's appends (census2023 + ACS + cd + stateleg).
APPEND_COLS = [
    "geocoded_tract_geoid",
    "geocoded_county_geoid",
    "geocoded_total_pop",
    "geocoded_median_income",
    "geocoded_cd_ocd_id",
    "geocoded_stateleg_lower_ocd_id",
    "geocoded_stateleg_upper_ocd_id",
]

geocodio = GeocodioResource(
    api_key=EnvVar("GEOCODIO_API_KEY"),
    endpoint="forward",
    # default_fields / accuracy expectations live on the resource (concepts/06);
    # values from interview 03 are baked into GeocodioResource's field defaults.
)

cache = SQLiteGeocodingCache("./cache/geocoding.sqlite")

duckdb = DuckDBResource(database="./warehouse/duckdb.db")

# WAREHOUSE_BASE is the single source of truth (default ./warehouse, see paths.py).
# assets compose output paths from it; the IOManager is wired with it.
warehouse = ParquetIOManager(base_path=WAREHOUSE_BASE)

# geocoded is year-partitioned, but the checks run UNPARTITIONED — passing
# partitions_def to an AssetCheckSpec is a not-for-production Dagster preview
# API. Each check validates the whole surface in one pass by globbing
# geocoded/*.parquet (see checks._materialization_path_for). Trade-off: one
# aggregate number across all years instead of per-partition results.
checks = [
    accuracy_floor_check(geocoded, floor=0.8, max_below_pct=5.0),
    # 2% is aspirational — civic address data commonly runs 5–15% unmatched
    # (NYC 311 measured ~4%). San Diego RIPA also has ~14–17% blank BLOCK/STREET
    # components. Retune to your observed baseline after the first clean run;
    # this is a regression tripwire, not an absolute quality bar.
    unmatched_rate_check(geocoded, max_unmatched_pct=2.0),
    # City-centroid fallbacks: blank-BLOCK/STREET rows match (so they pass
    # unmatched_rate) but snap to the city center with a meaningless tract.
    # Block-level sources run high — observed ~18% here; 5% is a retune
    # tripwire, not an absolute bar.
    place_fallback_rate_check(geocoded, max_place_pct=5.0),
    append_fields_schema_check(
        geocoded,
        required_columns=APPEND_COLS,
        # Numeric ACS columns also need a jam-value (-666666666) guard.
        sentinel_check_columns=["geocoded_total_pop", "geocoded_median_income"],
        max_null_pct=20.0,  # ACS suppression + ~14–17% blank address components
    ),
    expected_behavior_check(
        geocoded,
        known_answers_csv="checks/known_answers.csv",
        join_key="stop_person_key",
    ),
    # Surfaces the corrupt-year stratum loudly. Unpartitioned (so is the asset);
    # always passes — the signal is the metadata, not a build break.
    quarantine_surfaced_check(quarantined_stops),
]

defs = Definitions(
    assets=[
        raw_addresses,
        normalized_addresses,
        geocoded,
        quarantined_stops,
        stops_per_tract,
        stops_per_stateleg_lower,
        stops_per_stateleg_upper,
        addresses_by_stable_key,
        congressional_districts_by_stable_key,
        tract_polygons,
        tract_choropleth,
        # stateleg_lower_polygons,  # stub — uncomment after wiring the ocd_id crosswalk
        # stateleg_upper_polygons,  # stub — uncomment after wiring the ocd_id crosswalk
        # Viewer layer (reference/web/) — demo artifacts the post links to, not
        # part of the scaffold the skill produces. Tract + points only.
        stops_geocoded_points,
        tract_overlay,
        stops_by_tract_json,
        top_addresses_json,
        pipeline_summary_json,
    ],
    asset_checks=checks,
    resources={
        "geocodio": geocodio,
        "cache": cache,
        "duckdb": duckdb,
        "warehouse": warehouse,
    },
)
