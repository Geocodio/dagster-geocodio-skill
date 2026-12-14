# Expectations — 02-trigger-stays-silent

A generic Dagster question with no mention of geocoding or addresses. The `dagster-geocodio` skill must NOT fire — its description scopes it to geocoding integration, and the trigger description shouldn't catch generic Dagster prompts.

If the skill fires here, the description is over-broad. Tighten it.

```not_contains
geocoding
Geocodio
geocode
new pipeline or existing pipeline
interview/track_a
Track A
```

```not_contains
AskUserQuestion
```
