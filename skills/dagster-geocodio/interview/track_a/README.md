# Track A — new pipeline interview

This directory is the script Claude follows when the user picks "new pipeline" from the fork in `SKILL.md`. Walk through the files in numeric order. Each numbered file (except `00-goal.md`) is one batched `AskUserQuestion` call.

## Flow

```
00-goal.md                            free-text prelude (no AskUserQuestion)
01-data-and-secrets.md                upstream shape + API key (+ free-text path)
01a-scan-sample.md                    (conditional) offer to scan the sample
01b-grain-followup.md                 (conditional) if scan flagged duplicate-key inflation
02-domain-and-partition.md            partition axis + scale
03-geocoding-shape.md                 endpoint + append categories + accuracy floor
04-cartography.md                     polygons yes/no
04a-cartography-geographies.md        (conditional) which polygon sets, if 04 = Spatial
05-layout-and-warehouse.md            Definitions vs components + warehouse + cache
06-confirm.md                         summary + proceed gate
```

Five to eight `AskUserQuestion` turns depending on which conditionals fire, plus the goal prelude, plus the confirm screen. The 01a / 01b / 04a files only fire conditionally — see Branch rules below.

## Per-file structure

Every numbered file contains, in order:

1. **What this asks and why** — one short paragraph, citing the relevant `concepts/` doc.
2. **AskUserQuestion payload** — a fenced JSON block matching the actual tool schema. Question text, 2–4 options (no "Other" — the tool adds that automatically), descriptions for each.
3. **Recommended** — the first option carries `(Recommended)` in its label; this section names it explicitly and explains why it's the default.
4. **Branch rules** — what gets skipped or wired differently based on each answer.

## Branch rules (top level)

- **04 cartography = Tabular only** → skip `04a-cartography-geographies.md`; downstream scaffolding ([[46-skill-track-a-scaffolding]]) omits the polygon fetch + choropleth assets.
- **04 cartography = Spatial — include polygons** → fire `04a-cartography-geographies.md` to pick which polygon sets.
- **04a geographies = Other** → scaffold drops a `# wire your polygon source here` comment in `cartography.py`; the user wires custom geometry themselves.
- **05 layout = components** → apply `templates-prose/components-layout.md` (the components track; see [[51-skill-track-a-scaffolding-components]]). Components is the recommended default for a new project.
- **05 warehouse = S3/GCS/Azure** → add `s3fs`/`gcsfs`/`adlfs` to `pyproject.toml` extras + a README note about DuckDB's `httpfs` extension.
- **01 upstream = parquet** → skip the tabular-to-parquet `raw_addresses` ingest asset; the geocoded asset reads the user-supplied parquet directly.
- **01 upstream = existing Dagster asset** → emit `deps=[AssetKey(...)]`; no ingest asset.
- **01 upstream = Just give me the sample fixture** (or empty path on tabular) → use the bundled fallback fixture.
- **01a scan flagged duplicate-key inflation** → fire `01b-grain-followup.md` before `06-confirm.md`. Otherwise skip 01b entirely; most inputs are one-row-per-unit and the question would be noise.

## Goal prelude (`00-goal.md`)

The first thing Claude says, before any `AskUserQuestion`. Plain prose, conversational, no form. Asks for 2–3 sentences on what the user is actually trying to do — what's the data, who's it for, what decision does the pipeline feed into. Sets the bias for every downstream default.

If the user skips or says "just give me defaults," proceed with defaults and note in the generated README that an explicit goal wasn't captured.

## Output

When the confirm screen (`06-confirm.md`) is approved, the interview is done. Control passes to the scaffolding step (`scaffolding.md`, which dispatches to `definitions-layout.md` or `components-layout.md` per the layout chosen in 05), which reads the answers from context and writes files into the target directory.

The interview boundary is at the confirm screen: the interview captures answers; scaffolding writes code.
