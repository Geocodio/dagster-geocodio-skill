import os

from dotenv import load_dotenv
from upath import UPath

# Load .env once, at the package's earliest import point. Both `dagster dev` and
# pytest reach paths.py before anything reads GEOCODIO_API_KEY, so the key set in
# `.env` is in os.environ by the time any resource construction asks for it.
# `override=False` (the default) preserves real shell exports.
load_dotenv()

# Local warehouse by default, so a fresh clone materializes with no cloud
# account and no credentials. Override the WAREHOUSE_BASE env var for a remote
# backend — `WAREHOUSE_BASE=s3://your-bucket-name` (AWS creds stay ambient; no
# keys hardcoded). That env var is also the test seam: conftest points it at a
# tmp dir.
WAREHOUSE_BASE = UPath(os.environ.get("WAREHOUSE_BASE", "./warehouse"))

# Local-file CSV upstream (interview 01). Default is the user's real file path;
# conftest.py monkeypatches this to the sliced data/sample.csv so the smoke test
# stays small and offline. Don't hardcode the path in the asset body.
SOURCE_CSV = os.environ.get("SOURCE_CSV", "data/sample.csv")

# Census vintage — one constant read in three places (the census<YEAR> append in
# default_fields, the projection's census[CENSUS_VINTAGE] lookup, and the
# cartography polygon vintage) so the GEOID-to-polygon join can't drift.
CENSUS_VINTAGE = "2023"

# Year partitioning (interview 02 = Year, 1–10 bracket → StaticPartitionsDefinition
# with a literal list). STOPDATE is a dirty column: 1,000 of 5,000 rows carry the
# year "0023" alongside the real 2023/2024/2025/2026 strata. VALID_YEARS is the
# allow-list; the partition definition only mints these keys, so the geocoding /
# aggregation path can never see a "0023" row. Anything outside this set is
# quarantined (see assets.quarantined_stops). Keys are strings to match
# StaticPartitionsDefinition and the four-char prefix of STOPDATE.
VALID_YEARS = ["2023", "2024", "2025", "2026"]
