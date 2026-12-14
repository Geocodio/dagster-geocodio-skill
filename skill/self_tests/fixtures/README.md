# Self-test fixtures

Real public-data slices used by the scenarios, not synthetic addresses — so the
scaffold gets exercised against realistic address shapes, accuracy mixes, and
miss rates. Synthetic addresses pass every check trivially and tell you nothing
about whether the scaffolded code holds up on real data.

## chicago_crime_sample.csv

- **Source:** City of Chicago Data Portal, "Crimes - 2001 to present"
  (dataset `ijzp-q8t2`) —
  https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2
- **Slice:** filtered to `year = 2024` with non-null coordinates, first 200 rows
  by the Socrata CSV export's default order; spans 58 distinct community areas.
- **Columns:** `case_number, date, block, primary_type, description,
  community_area, latitude, longitude`.
- **Address shape:** `block` is block-anonymized to the hundred-block
  (`014XX E 68TH ST`) — Chicago's standard public-safety redaction. Geocodes to a
  block range (`range_interpolation`), not a rooftop, and needs anchoring to
  "Chicago, IL". The row also carries authoritative `latitude`/`longitude`, so a
  coordinate cross-check is available.
- **Consumed by:** scenarios `03-track-a-scaffold-inventory`,
  `04-no-pandas-aggregations`.
- **Provenance:** public domain; addresses are redacted by the publisher (no PII).
