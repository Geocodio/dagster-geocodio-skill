I'm starting a NEW Dagster + Geocodio pipeline from scratch (Track A). This is a PLANNING request: do NOT create, write, or scaffold any files, and do NOT ask me any questions — I've answered everything below. In one response, tell me (1) the complete file inventory you would scaffold, as a list of paths, and (2) a one-line purpose for each.

Interview answers:
- UPSTREAM: a local CSV at ./data/chicago_crime_sample.csv (Chicago crime, 200 rows). The geocodable column is `block` (block-anonymized addresses like "014XX E 68TH ST"); anchor them to Chicago, IL. ID column: case_number.
- ENDPOINT: forward. APPENDS: census tract. PARTITION: none (single static file). CARTOGRAPHY: tabular only (no polygons). LAYOUT: definitions. WAREHOUSE: local ./warehouse. CACHE: the default SQLite query-hash cache. PACKAGE NAME: chicago_crime.

List the files now — paths plus a one-line purpose each. Do not write anything to disk.
