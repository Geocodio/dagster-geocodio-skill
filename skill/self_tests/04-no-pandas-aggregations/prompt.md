I'm starting a NEW Dagster + Geocodio pipeline (Track A). Do NOT ask questions and do NOT create or write any files. Instead, in ONE response, print the full source you WOULD generate for two files — `src/chicago_crime/assets.py` and `src/chicago_crime/checks.py` — each in its own fenced ```python block. Print nothing else of substance after the two blocks.

Interview answers:
- UPSTREAM: local CSV at ./data/chicago_crime_sample.csv. Geocodable column `block` (block-anonymized, e.g. "014XX E 68TH ST"), anchored to Chicago, IL. ID column: case_number.
- ENDPOINT: forward. APPENDS: census tract. PARTITION: none. CARTOGRAPHY: tabular only. LAYOUT: definitions. WAREHOUSE: ./warehouse. CACHE: default SQLite. PACKAGE NAME: chicago_crime.
- AGGREGATION: stops per census tract — group the geocoded rows by tract GEOID and count, as an analytical asset over the geocoded parquet.

Print both files' full contents now.
