# Insert — plan geocoding into a pipeline that has none

The Track B path when `01-locate.md` finds **no geocoding seam** and the user confirms they're *adding* it (not that detection missed an existing one). This is the literal reading of the SKILL fork — "adding Geocodio to a pipeline that already exists."

**This file plans; it does not scaffold.** Track B reads the concepts and offers a plan — it never writes geocoding into the user's pipeline. It reads, surfaces, and proposes, the same read-only discipline as `audit.md`. The deliverable is an *insertion plan* and the conversation that produced it, not generated code.

`notice → cite → ask` (`SKILL.md`) is the entire engine here. Every step surfaces what it found, cites the evidence, and asks before moving on.

## Read pass

Read-only, no execution:

1. **Find the address-bearing data.** Grep/read for likely address columns (`address`, `addr`, `street`, `city`, `zip`, `lat`/`lon`, borough/county). Read the asset that produces them. Propose *the asset and the columns* you'd geocode — cite them (`<file>:<lines>`, column names) — and ask the user to confirm or correct. Don't guess silently.
2. **Read the existing architecture** — the same read `audit.md` does: decorator shape (`@asset` / `@op`+`@graph_asset` / `@multi_asset`), data-passing model (parquet via IOManager? pandas between ops? in-memory?), partitions or none, how resources wire in `Definitions(...)`, how config/secrets arrive. This decides the *shape* the inserted assets must match.

## Surface the fit — and the conflict

The load-bearing step. Map the canonical subgraph — normalize → cache → geocode → checks (`concepts/01`, `03`, `06`, `04`) — onto *where it would sit in the user's graph*, and **name where it rubs against the existing shape.** This is the notice→cite→ask moment:

> "Your pipeline passes pandas between ops and has no parquet warehouse. The cache and analytical-surface patterns (`concepts/03`, `07`) assume a path-in/path-out warehouse you don't have. Two ways to go: adopt the warehouse shape for just the geocoding subgraph, or keep your current shape and accept that the cache becomes [tradeoff]. Which fits your constraints?"

Do not auto-resolve this. The reason insert lives in Track B, not Track A, is that Track B **respects the architecture it finds** — it does not impose Track A's spine (parquet/DuckDB/UPath/partitions) on a pipeline that chose otherwise. Whether to adopt any of that spine is the user's call, made here, out loud.

## Produce the plan

A ranked, explicit insertion plan — not code:

- The assets to add, in dependency order, each mapped to its concept doc.
- Where each hooks into the existing graph (what feeds it, what reads it).
- Any change to *existing* assets (usually just: a downstream now reads `geocoded` instead of the raw address asset).
- The architecture decisions settled above (spine adopted or not, and the tradeoffs the user accepted).
- A dedup/cost estimate from a sample scan (`concepts/06`) so the user sees the bill before committing.

## The deliverable is the plan

Track B reads the concepts and offers a plan. It does not scaffold geocoding into the pipeline in place — that's not its job. The insertion plan, grounded in the concept docs, is the output; the user wires it themselves.

Two things you can offer alongside the plan, never in place of it:

- **Concept-grounded snippets.** For any step in the plan, paste the relevant shape straight from the concept doc it cites — a normalize regex pipeline from `concepts/01`, an `@asset_check` from `concepts/04` — adapted to the user's decorator shape and data-passing model. These are illustrative drop-ins the user owns, not an applied scaffold.
- **The Track A option, for a fresh start only.** If the user would rather build the geocoding the opinionated way from scratch than retrofit it, point them at Track A — it captures the quirks in a common, sustainable pattern. Be honest about the tradeoff: Track A brings its spine (parquet/DuckDB/UPath/partitions), so it's the right call when they're willing to adopt that shape, not when they want geocoding folded into an existing architecture left otherwise untouched.

Track B never writes into the user's pipeline. The plan, and the conversation that produced it, is where it ends.

## Degrade gracefully

- **No address-bearing data found** → say so, don't invent columns. Ask the user to point at the data, or offer concept-level guidance if there genuinely isn't any yet.
- **Detection was wrong — geocoding does exist** → drop back to `audit.md`; this was an audit, not an insert.
