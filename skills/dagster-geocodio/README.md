# dagster-geocodio (Claude Code skill)

This directory is a [Claude Code filesystem skill][skills-docs].
Once installed, the skill activates on prompts that match the
description in `SKILL.md` (things like "add Geocodio to my Dagster
pipeline" or "I'm geocoding addresses in an orchestration
framework").

Install it as a Claude Code plugin:

```
/plugin marketplace add Geocodio/dagster-geocodio-skill
/plugin install dagster-geocodio@geocodio
```

Or with `npx skills add Geocodio/dagster-geocodio-skill`, or by
copying this directory into your agent's skills folder.

## What it does

Walks a developer through integrating [Geocodio][geocodio] into a
[Dagster][dagster] pipeline. Forks on "new pipeline vs. existing
pipeline":

- **New pipeline (Track A)** — interviews you across 5–6 batched
  questions, then scaffolds a ready-to-run Dagster project with
  the canonical patterns wired in (query-hash cache as a
  Resource, parquet warehouse, asset checks, normalize +
  hashing).
- **Existing pipeline (Track B)** — a short orientation, then a
  read-only audit of your geocoding asset against the canonical
  patterns, then ranked, minimal, in-place diffs you accept à la
  carte. Respects your existing architecture; it doesn't rewrite
  your pipeline into the Track A shape.

The *why* behind every recommendation lives in `concepts/`. If
the skill suggests something that looks weird, that's where to
look first.

## Layout

```
skills/dagster-geocodio/
├── SKILL.md              # entry point — what Claude reads first
├── README.md             # this file
├── concepts/             # the why behind each pattern
├── interview/track_a/    # batched-question script + scaffolding prose
└── assets/               # fallback fixture + scaffold README template
```

[skills-docs]: https://docs.claude.com/en/docs/claude-code/skills
[geocodio]: https://www.geocod.io/
[dagster]: https://dagster.io/
