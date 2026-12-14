# dagster-geocodio

[![CI](https://github.com/Geocodio/dagster-geocodio-skill/actions/workflows/ci.yml/badge.svg)](https://github.com/Geocodio/dagster-geocodio-skill/actions/workflows/ci.yml)

A coding-agent skill that helps you add [Geocodio](https://www.geocod.io/) geocoding to a [Dagster](https://dagster.io/) pipeline, plus a runnable reference pipeline that shows the finished result.

It is written for data teams working at mid scale, from a thousand rows to a few million, who want real partitioning, caching and data-quality checks without running a distributed system. If you use Dagster and Geocodio, or are about to, this saves you the first round of design mistakes.

## Install

### Claude Code

```
/plugin marketplace add Geocodio/dagster-geocodio-skill
/plugin install dagster-geocodio@geocodio
```

### Other skills-compatible agents

```
npx skills add Geocodio/dagster-geocodio-skill
```

### Manual install (Codex, Cursor and other agents)

Copy `skills/dagster-geocodio/` into your agent's skills directory. The folder is self-contained: `SKILL.md` is the entry point and the rest is Markdown it reads on demand.

## What the skill does

Ask your agent to add Geocodio to a Dagster pipeline and the skill takes over. Its first question is whether you are starting a new pipeline or changing an existing one. If your prompt already says so, it skips the question.

It then interviews you in short batches: the data domain, the axis your data varies along (usually year), forward, reverse or batch geocoding, which append fields you need (census tract, congressional district, school district, timezone), your accuracy floor, how to handle your API key, and where results should be stored.

- **Track A, new pipeline.** After the interview, the skill scaffolds a ready-to-run Dagster project. It includes a query-hash cache, normalized addresses, partitioned assets, a parquet warehouse on DuckDB, and four asset checks for accuracy, unmatched rate, append-field schema and expected behavior.
- **Track B, existing pipeline.** The skill reads your code first and changes nothing during the audit. It compares your geocoding asset against the same patterns, then proposes ranked, minimal diffs you accept one at a time. Your partitioning, IOManager and tests stay as they are.

Each recommendation links to a short concept doc in `skills/dagster-geocodio/concepts/` that explains the reasoning, so you can disagree with it on the merits.

## The reference pipeline

`reference/` is a complete Dagster project that geocodes San Diego traffic-stop records (the RIPA dataset), appends census tracts and demographics, and aggregates stops per tract. The skill's patterns come from this code, and it is a good place to read them in context. [`ARCHITECTURE.md`](ARCHITECTURE.md) explains the design choices behind it.

To run it:

```sh
cd reference
cp .env.example .env       # add your GEOCODIO_API_KEY
uv sync --extra dev
uv run pytest              # replays recorded API responses, no key needed
uv run dagster dev         # then materialize assets in the Dagster UI
```

Output goes to `./warehouse` by default. Set `WAREHOUSE_BASE=s3://your-bucket` to write to object storage instead. See [`reference/README.md`](reference/README.md) for details.

## Requirements

- Python 3.11 or newer
- [uv](https://docs.astral.sh/uv/)
- A [Geocodio API key](https://dash.geocod.io/register) (the free tier is enough to try the reference pipeline)

## Contributing

[`AGENTS.md`](AGENTS.md) covers conventions for humans and agents, including how to load the skill from a local checkout.

## Credit

Created by [David Eads](https://davideads.com), who designed the patterns, wrote the reference pipeline and built the skill. Maintained by Geocodio.

## License

MIT. See [`LICENSE`](LICENSE).
