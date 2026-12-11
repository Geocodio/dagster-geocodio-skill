# Audit rubric

The seven gap categories Track B scores an existing pipeline against. Each is written generically but grounded in a real audit (a Missouri traffic-stops pipeline's `geocode_agency_reference` op — cited as the worked example, the way `concepts/` docs cite live-test burns). Each category carries: **what target state**, **how to detect in real code**, **impact**, **risk** (of the diff), and a **don't-over-flag guard** where one applies.

`audit.md` runs these against the located asset and ranks the findings. The default rank is at the bottom; `00-orient.md`'s felt-pain answer can re-order the top.

---

## R1 — No batching (the usual headline)

- **Target state:** `concepts/06-api-billing.md` §"Batch is significantly more efficient than per-row"; `../track_a/templates-prose/shared.md` `GeocodioResource.geocode_concurrent` (`batch_size: int = 1_000`, `max_concurrent_batches: int = 4`).
- **Detect:** a `for ... in df.iterrows()` (or `for row in ...`) loop whose body issues one HTTP call per iteration — `client.get(...)`, `requests.get`, an `httpx` call, or `client.geocode(<single address>)`. Flag harder when a single row fires *more than one* sequential request. **Quantify it:** rows × requests-per-row states the call volume, which is the number the user feels.
- **Worked example:** the Missouri op loops `for idx, row in working.iterrows()` with one `_geocode_request` per row across four scope branches; the county branch fires city *then* county — two round-trips per row. ~602 rows → 600–900 HTTP requests where one batch POST (up to 10k lookups = addresses × (1+appends)) would do.
- **Impact: HIGHEST.** Wall-clock and rate-limit exposure; the felt pain in most "it's slow" reports.
- **Risk: LOW.** The batch endpoint returns the same per-result shape; the diff collects the queries, sends one (or a few) batch calls, and rejoins — the downstream projection is untouched.
- **Dependent lookups still batch — as passes, not a loop.** When a row's second request depends on the first's result (e.g. geocode the city → read the county off the result → geocode "County, MO"), don't conclude "this can't be batched." It batches as *sequential passes*: batch all the city queries (one request), read the counties out, batch all the county queries (one request). That's O(passes) requests, not O(rows). Validated on the Missouri county branch: 6 agencies that were 12 per-row requests collapsed to 2 batch passes with identical county results (12/12 and 6/6 parity against the existing output). Name the passes in the diff so the user sees the dependency is preserved.

## R2 — Stale API version

- **Target state:** the official `geocodio-library-python` client, which pins the API version internally (`/v2.2` as of 1.8.0) and exposes no version knob — so the finding is usually "you're pinning a version at all," not "you're pinning the wrong one." (`v2` is Geocodio's current major; `stable_address_key` and `match_type` have been base-result attributes since v1.11, and v2 carries them with byte-identical `stable_address_key`/`location`/`census` paths.)
- **Detect:** a hardcoded version in a URL (`api.geocod.io/v1.9/`, `/v1.x/`), or `GeocodioClient(..., version=...)` pinned below v1.11, or `version=None` (the third-party `pygeocodio` defaults to the stale `1.9`).
- **Worked example:** the Missouri op hardcodes `https://api.geocod.io/v1.9/geocode`.
- **Impact: MEDIUM** (misses `stable_address_key`/`match_type`, may carry older accuracy semantics).
- **Risk: LOW** (often one line) — **but flag the cache coupling.** If their hash includes the version (`concepts/01`), changing it re-geocodes everything. Say so in the diff rationale; for a pipeline with an existing cache, that's a real (if one-time) cost. Migrating clients has the same effect for a second reason: the cached response *shape* differs, since the official client stores the top result unwrapped where `pygeocodio` stored the `{"input", "results"}` envelope. Two invalidations, one migration — worth pricing before recommending it.

## R3 — Cache keyed on a raw string, not a normalized-query hash

- **Target state:** `concepts/01-normalization-and-hashing.md` (normalize → hash → cache at the API boundary); `concepts/03-cache-policy.md`.
- **Detect:** "caching" implemented as read-prior-output + map on a raw string column, with **no normalization step and no query hash** before the key. Tell-tales: `pd.read_parquet(prior)` + `.set_index(<raw col>)` + `.map(...)`; absence of any `hashlib`/SHA-256 over a normalized form; the cache key is a display name (`Department`, `agency`, `name`) rather than the geocoder query.
- **Worked example:** the Missouri op reads the prior `agency_reference_geocoded.parquet`, `drop_duplicates(subset=["Department"])`, `set_index("Department")`, `.map` by the raw `Department` string. No normalize, no hash — so two spellings of the same place miss each other and the cache is decorative against variants (`concepts/01`: "get this wrong and the cache is decorative").
- **Impact: HIGH.**
- **Risk: MEDIUM** (introduces a normalize + hash step; touches more than R1/R2). The *minimal* version is normalize + SHA-256 + a hash-keyed dict/parquet — it does **not** require importing Track A's full `GeocodingCache` Protocol + backend module. Cite `concepts/03` so the user can level up later.

## R4 — No Geocodio resource

- **Target state:** `../track_a/templates-prose/shared.md` `src/<pkg>/resources.py` (`GeocodioResource(ConfigurableResource)`).
- **Detect:** API key via inline `os.getenv("GEOCODIO_API_KEY")` inside the asset/op body; fields/limit/timeout/version read from env as module constants. No `ConfigurableResource` subclass; no `required_resource_keys={"geocodio"}` (op) or typed resource param (asset).
- **Worked example:** the Missouri op reads `os.getenv("GEOCODIO_API_KEY")` inline (line ~341) with an env-constant config block at module top (`_env_csv`, `_env_positive_int`, `_env_float`).
- **Impact: MEDIUM** (testability, config-as-code; the natural home for `batch_size` / `api_version` / `max_concurrent_batches`).
- **Risk: MEDIUM.** Changes the asset signature / `required_resource_keys` + the `Definitions(resources=...)` wiring. **Respect the existing architecture** (`diff-format.md`): on an `@op`/`@graph_asset` target the resource attaches via `required_resource_keys` — do **not** convert the op to an `@asset` to make the typed-param form fit.
- **Sequencing note:** R4 lands first when proposing multiple diffs, because R1 (batching) and R2 (version) live cleanest *on* the resource — even though R1 outranks R4 on raw impact.

## R5 — No Dagster asset checks

- **Target state:** `concepts/04-asset-checks.md` (the five checks); `../track_a/templates-prose/shared.md` `src/<pkg>/checks.py`.
- **Detect:** the geocoded asset has only status-count logging (`value_counts().to_dict()`, `context.log.info(...counts...)`) and **no `@asset_check`** targeting it (grep `asset_check` / `AssetCheckResult` → empty).
- **Worked example:** the Missouri op logs address/jurisdiction status + reason counts but defines no checks.
- **Impact: MEDIUM-HIGH** (no regression tripwire on output quality).
- **Risk: MEDIUM.** Adds new check functions. On an `@op`/`@graph_asset` + pandas-in-memory target, the checks read the op's **written** parquet at its known output path (e.g. `agency_reference_geocoded.parquet`) — not via a `ParquetIOManager` spine the project doesn't have, and **unpartitioned** (don't pass `partitions_def` to `@asset_check` — it's a preview API that warns every run; `concepts/04`). **Apply the R6 guard when tuning the accuracy floor.**

## R6 — Coarse place-name geocoding — the DON'T-OVER-FLAG guard

**This is not a defect to fix. It's a property to recognize before you flag anything.**

- **Target state:** `concepts/04` §floor-per-dataset (a postal/place dataset tolerates ~0.6, city-level is often fine — vs 0.8 for street data); `../track_a/templates-prose/shared.md` `place_fallback_rate_check` (block/place-level sources legitimately run high; a `place` match often scores *above* the floor).
- **Recognize coarse-but-correct:** queries built from city/county/state tokens (`"City, MO"`, `"County, MO"`, a literal `"Missouri"` state query) rather than street addresses; census/ACS appends present at place granularity; `address_components.county` extraction. When these dominate, the pipeline is geocoding at place/county granularity **on purpose**.
- **The guard:** when R5 proposes the accuracy-floor check, set it **low** (toward 0.6 / place-level) and do **not** raise a low-street-accuracy finding. A coarse pipeline scoring 0.5–0.8 is *correct*, not broken. Precedent: the FEC operating-expenditures burn ran ~99% `place` centroid by design; flagging that as a defect would have been wrong. (`place_fallback_rate_check` still has a role — as an *informational* count of city-centroid rows — but it's not a failure here.)
- **Impact:** guards against a false-positive finding that would erode trust in the entire audit.
- **Risk:** n/a — it suppresses a diff rather than proposing one. The audit *states it out loud, up front* (`diff-format.md`): "Your pipeline geocodes at place granularity on purpose — that's correct. I'm tuning the floor to ~0.6 and not flagging street accuracy."

## R7 — Manual JSON-string projection

- **Target state:** `../track_a/templates-prose/shared.md` §"The projection — `_responses_to_arrow` and `_project_response`" (columnar projection into typed `geocoded_*` columns).
- **Detect:** responses stored as JSON strings (`json.dumps(...)` into a `*_response` column) and re-parsed downstream (`json.loads` / `pd.json_normalize` in a sibling asset), instead of projected to columns at write time.
- **Worked example:** the Missouri op's `_dump_json` + `_set_response` store `json.dumps(response)` into `geocode_*_response` columns; `gis.py` re-parses them downstream.
- **Impact: LOW-MEDIUM** (downstream re-parsing; no typed columnar surface for SQL checks — couples to R5, whose checks want `geocoded_accuracy` / `geocoded_accuracy_type` columns the projection produces).
- **Risk: MEDIUM** (touches response-handling + any downstream re-parse). Often deferred unless the user wants the analytical/SQL-check surface.

---

## Default ranked order

**R4 (resource) → R1 (batching) → R2 (version) → R3 (normalize+hash cache) → R5 (checks, with R6 guard) → R7 (projection).**

R1 outranks R4 on raw impact, but R4 sequences first because R1 and R2 land cleanest on the resource. `audit.md` presents findings in *impact* order (so the user sees the batching win at the top) but **applies** them in *dependency* order (R4 before R1/R2). The felt-pain answer from `00-orient.md` can lift one finding to the top of the presented list (slow → R1; expensive → R1+R3; don't-trust → R5). R6 is always applied as a modifier, never a standalone diff.
