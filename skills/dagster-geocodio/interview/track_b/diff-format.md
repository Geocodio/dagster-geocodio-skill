# Diff format — the output contract

How rubric findings become ranked diffs the user accepts à la carte. This replaces Track A's "Writes" + "Post-scaffold" output sections — Track B's output is diffs, not files.

## Three rules

1. **Minimal.** Each diff is the *smallest* change that closes the gap. A version bump is a one-line edit, not a resource rewrite. **One finding, one diff** — don't bundle unrelated improvements, so the user can accept or reject each independently. (Track A scaffolds all-or-nothing because a half-written project is broken; Track B is à la carte because a half-applied audit is fine and the user owns the call.)

2. **In-place.** Diffs apply to the user's *existing files at their real paths*, shown as unified diffs / before→after hunks against the actual line ranges. Not "here's a new file, replace yours."

3. **Respect the existing architecture.** This is the rule that separates Track B from a Track-A rewrite. The audit meets the pipeline where it is:
   - Target uses `@op` + `@graph_asset`, not `@asset`? Diffs stay in that shape — attach a resource via `required_resource_keys={"geocodio"}` on the existing op; don't convert to `@asset` to make a typed param fit.
   - Target passes pandas DataFrames between ops, not parquet via an IOManager? Diffs operate on the in-memory DataFrame; R5's checks read the op's *written* parquet at its known path, not via a `ParquetIOManager` spine the project doesn't have.
   - Target uses `load_assets_from_modules`, no partitions? Don't introduce `StaticPartitionsDefinition` or `context.has_partition_key` branches. Checks run unpartitioned over the single output file (which `concepts/04` prefers as the default anyway).
   - Don't drag in Track A's DuckDB/parquet warehouse, `WAREHOUSE_BASE`, or the full `GeocodingCache` Protocol unless the user asks for that depth. R3's cache fix can be the minimal normalize + SHA-256 + hash-keyed store, *citing* `concepts/03` so the user can level up later.

   State this rule to yourself before writing diffs. The gravitational pull — right after reading all of `templates-prose/shared.md` — is to "fix" the pipeline by rewriting it into the Track A scaffold. That's the wrong move every time.

## Open with the coarse-geocoding recognition (R6)

Before the ranked list, if the pipeline geocodes at place/county granularity on purpose, say so — it earns trust before any criticism lands:

> First: your pipeline geocodes at place/county granularity on purpose (place names → census GEOID/stats), and that's correct. I'm **not** flagging low street-level accuracy, and I've tuned the accuracy-floor check below to ~0.6 to match.

## Per-finding block

In ranked (impact) order:

```
### [R<n>] <Finding name>  ·  impact <H/M/L> · risk <H/M/L> · apply-order #<k>

**What I see:** <file>:<lines> — <one sentence on the current code>.
**Why it matters:** <one sentence, citing the concept doc — concepts/0X>.
**Minimal diff:**
​```diff
<unified diff against the real file>
​```
**Watch-out:** <e.g. "bumping the version invalidates the cache — re-geocodes everything">.
```

Quantify the headline (R1): state the concrete number — "~602 rows × up to 2 requests = 600–900 HTTP calls → 1 batch POST" — using the dedup/cost framing from `concepts/06`.

## Close with the apply menu

The only place the user is asked anything after the audit — Track B's gate:

> Diffs ranked above. Tell me which to apply — "1", "1 and 3", "all", "just the headline," or "none, I'll take it from here." I'll apply only what you name, in dependency order (R4's resource before R1/R2 land on it). Nothing changes until you say so.

Discipline mirrored from Track A: **don't auto-apply.** Track A prints commands rather than running them; Track B proposes diffs rather than editing. Applying the chosen diffs is the user's explicit call. If the user says "all," still apply in dependency order and show each edit as you make it.

## After applying

If the pipeline has a cheap way to validate the changed asset, name it — but **respect cost**. Point at materializing *only* the geocoded asset and its new check against existing upstream outputs; never trigger an expensive upstream rebuild to prove a geocode diff. If a dataset is expensive to rebuild, say so and propose the narrowest possible re-run (the single asset, reading cached upstreams). This is the same "print the command, let the user run it" courtesy as Track A — the user decides when to spend the lookups.
