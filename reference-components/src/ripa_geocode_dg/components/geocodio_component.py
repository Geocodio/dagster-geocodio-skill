"""The geocoding pipeline, wired as a Dagster Component.

This is the *only* file that differs in substance from the Definitions
reference. The assets, checks, cache, and resources are imported wholesale
from ``sd_ripa_geocode`` — the same package the Definitions reference wires
via ``Definitions(...)`` in its ``definitions.py``. The pipeline doesn't
change between the two paradigms; only the wiring layer does.

Compare:
  - Definitions:  reference/src/sd_ripa_geocode/definitions.py  (Definitions(...))
  - Components:   this file + ../defs/geocode/defs.yaml          (build_defs)

The check thresholds are exposed as Resolvable fields, so they become the
``attributes:`` schema in ``defs.yaml`` — the regression tripwires you retune
to your data live in YAML; everything else is fixed, tested library code.
"""

import dagster as dg
from dagster import EnvVar
from dagster_duckdb import DuckDBResource

# The shared asset library — identical to what the Definitions reference wires.
from sd_ripa_geocode.assets import (
    addresses_by_stable_key,
    geocoded,
    normalized_addresses,
    quarantined_stops,
    raw_addresses,
    stops_per_stateleg_lower,
    stops_per_stateleg_upper,
    stops_per_tract,
)
from sd_ripa_geocode.cache import SQLiteGeocodingCache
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

# Same schema expectation as the Definitions reference (interview 03's appends:
# census2023 + ACS + cd + stateleg).
APPEND_COLS = [
    "geocoded_tract_geoid",
    "geocoded_county_geoid",
    "geocoded_total_pop",
    "geocoded_median_income",
    "geocoded_cd_ocd_id",
    "geocoded_stateleg_lower_ocd_id",
    "geocoded_stateleg_upper_ocd_id",
]


class GeocodioComponent(dg.Component, dg.Model, dg.Resolvable):
    """Geocodio + Dagster pipeline spine, instantiated from ``defs.yaml``.

    Mirrors the scaffold spine the skill produces (raw → normalize → geocode →
    analytical assets), not the reference's viewer/cartography demo extras.
    """

    # These fields become the defs.yaml `attributes:` schema (via Resolvable).
    accuracy_floor: float = 0.8
    max_below_pct: float = 5.0
    max_unmatched_pct: float = 2.0
    max_place_pct: float = 5.0
    known_answers_csv: str = "checks/known_answers.csv"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        geocodio = GeocodioResource(api_key=EnvVar("GEOCODIO_API_KEY"), endpoint="forward")
        cache = SQLiteGeocodingCache("./cache/geocoding.sqlite")
        duckdb = DuckDBResource(database="./warehouse/duckdb.db")
        warehouse = ParquetIOManager(base_path=WAREHOUSE_BASE)

        # The five checks run unpartitioned over the geocoded glob — identical to
        # the Definitions reference. Only the thresholds are YAML-tunable here.
        checks = [
            accuracy_floor_check(geocoded, floor=self.accuracy_floor, max_below_pct=self.max_below_pct),
            unmatched_rate_check(geocoded, max_unmatched_pct=self.max_unmatched_pct),
            place_fallback_rate_check(geocoded, max_place_pct=self.max_place_pct),
            append_fields_schema_check(
                geocoded,
                required_columns=APPEND_COLS,
                sentinel_check_columns=["geocoded_total_pop", "geocoded_median_income"],
                max_null_pct=20.0,
            ),
            expected_behavior_check(
                geocoded,
                known_answers_csv=self.known_answers_csv,
                join_key="stop_person_key",
            ),
            quarantine_surfaced_check(quarantined_stops),
        ]

        return dg.Definitions(
            assets=[
                raw_addresses,
                normalized_addresses,
                geocoded,
                quarantined_stops,
                stops_per_tract,
                stops_per_stateleg_lower,
                stops_per_stateleg_upper,
                addresses_by_stable_key,
            ],
            asset_checks=checks,
            resources={
                "geocodio": geocodio,
                "cache": cache,
                "duckdb": duckdb,
                "warehouse": warehouse,
            },
        )
