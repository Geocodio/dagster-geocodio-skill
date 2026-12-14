# AGENTS.md

Two audiences, one file:

1. **Working in this repo** — conventions for any agent or human
   collaborator contributing code, docs, or tickets here.
2. **About the shipped skill** — what the Claude Code skill in `skill/`
   actually does and how to extend it.

---

## Part 1: Working in this repo

### Issues are the unit of work

- All non-trivial changes start as a GitHub issue with acceptance
  criteria and a verification stanza.
- Agents do **not** run `gh issue create` without explicit approval from
  the repo owner. Show the draft first.

### Label taxonomy

- **Workstream:** `skill`, `reference`, `architecture`, `infra`
- **State:** `needs-design`, `ready`, `in-progress`, `blocked`,
  `needs-review`
- **Sizing:** `xs`, `s`, `m`, `l`
- **Other:** `good-first-ticket`, `claude-ok` (explicitly safe for an
  agent to take without checking in first)

### Branches and commits

- Branch naming: `<workstream>/<issue#>-<slug>`, e.g.
  `skill/14-track-a-interview`. When there's no issue number yet (early
  bootstrap or local-only work), use a short slug.
- **Atomic commits.** One commit does one logical thing and explains why.
  No `wip` / `fixup` commits land on `main`. If a single ticket needs
  multiple commits, that's fine — keep each one self-contained.
- Commit messages: subject in imperative mood, body wrapped at ~72
  columns, end with the standard `Co-Authored-By` trailer when an agent
  authored the change.
- Never force-push to `main`. Never merge your own PRs.

### Parallel work via worktrees

For independent tickets that don't touch the same files, an agent may fan
out into `git worktree`s — one worktree per ticket, one branch per
worktree. Surface the worktree paths in the resulting PRs so a reviewer
can pull either branch locally. Stop and ask if two tickets you'd run in
parallel actually share files.

### Autonomy

Default: an agent picks any ticket that is `ready` and not `blocked`. For
tickets sized `l` or labeled `needs-design`, post a short approach plan
as a comment before starting. Tickets labeled `claude-ok` can be picked
without a check-in regardless of size.

### Quality gates before opening a PR

- Inside `reference/`: `uv run pytest` — green.
- Repo-wide: `uvx ruff check .` — clean.
- Repo-wide: `uvx ruff format --check .` — clean.
- Asset checks (when relevant) pass on demo fixtures.
- New behavior has tests; new docs render.

### Lean on existing packages

Prefer well-known existing packages over bespoke code. Specifically:

- **Geocodio API access:** use Geocodio's official client,
  `geocodio-library-python` (imports as `from geocodio import
  Geocodio`), rather than hand-rolling an `httpx` wrapper. The
  `GeocodioResource` is a Dagster-friendly *adapter* around that
  client, not a reimplementation. Do not also install the
  third-party `pygeocodio` — it shares the `geocodio` import name.
- **DuckDB integration with Dagster:** use `dagster-duckdb`, not
  hand-written I/O ops.
- **HTTP recording for tests:** use `vcrpy`, not a custom recorder.
- **TIGER/Line cartography:** if a maintained Python wrapper exists
  (e.g. `pygris`), prefer it over a from-scratch download/cache layer.

This is about legibility first, code volume second. Readers of the
post and users of the skill recognize the official client and idiomatic
Dagster packages on sight; bespoke equivalents force them to read code
to understand intent. It's also about risk control — the package
maintainer absorbs API changes so we don't.

Bespoke code is fine when (a) no acceptable package exists, (b) the
package is unmaintained or behind on a feature we need, or (c) the
bespoke version is genuinely simpler than depending on someone else's
abstraction. When that's the case, leave a short comment explaining
*why* the bespoke choice — future-you will want it.

### Don't

- Don't introduce new dependencies without a ticket explaining why.
- Don't add comments that narrate the code; add comments that explain
  non-obvious *why*.
- Don't refactor adjacent code that isn't part of your ticket.

---

## Part 2: About the shipped skill

The skill lives at `skills/dagster-geocodio/SKILL.md` plus supporting files. It's a Claude
Code **filesystem skill** at `skills/dagster-geocodio/`, shipped as a Claude
Code plugin (`.claude-plugin/`) so it also installs elsewhere. It does not
auto-load from `.claude/skills/` in this repo; to try your local edits, run
`/plugin marketplace add ./` and `/plugin install dagster-geocodio@geocodio`.
It's auto-loaded by description when its trigger conditions match.

### What the skill does

It interviews a developer who wants to integrate Geocodio into a Dagster
pipeline, then writes code into the user's project that follows the
pillars in `ARCHITECTURE.md`. The skill is **markdown-driven**:
its concepts, interview tracks, and self-tests are markdown. It does
not ship file templates. When generating code it works from its own
patterns and points at `reference/` as the worked example, rather than
copying canned files.

### Two interview tracks

The skill's first question is **"new pipeline or existing pipeline?"**
because the two flows are different enough that one adaptive checklist
becomes mush.

**Track A — New pipeline.** Scaffolds from scratch. Asks:
- Data domain and the axis the data's logic varies along (default
  recommendation: year, when there's any annual schema drift).
- Forward, reverse, or batch geocoding.
- Which append fields (census tract / block group, congressional
  district, school district, timezone, etc).
- Spatial enrichment: GEOID-only aggregation, or also load cartography
  polygons (for maps or custom geometries)?
- Accuracy floor and accuracy-type policy.
- API key handling (default: Dagster `EnvVar`; ARCHITECTURE.md →
  "Configuration: API keys and secrets" covers the limitations and the
  stronger options — secret file, OS keyring — for users who ask).
- IOManager choice (default: DuckDB+parquet, tied to where the cache
  will live).

**Track B — Existing pipeline.** Audits first, then proposes minimal
diffs. Walks through:
- Where data currently lands (locate existing IOManager).
- Existing partitioning scheme — preserve it.
- Existing asset checks — add the four canonical Geocodio checks
  without disturbing what's there.
- Where the cache should live in the existing stack.
- Existing test strategy — add VCR fixtures alongside.
- Cartography? Same question as Track A; default off unless mapping
  is in scope.

Both tracks share `skills/dagster-geocodio/concepts/` docs the skill cites when explaining
*why* a recommendation: normalization → hashing → cache, partitioning
choices, asset checks, GEOIDs vs polygons.

### Where to extend the skill

- New interview questions go in `skills/dagster-geocodio/interview/<track>/`.
- New core-concept explainers go in `skills/dagster-geocodio/concepts/`.
- New self-test scenarios go in `skill/self_tests/`.
- The `SKILL.md` frontmatter `description` is the trigger heuristic;
  keep it specific (so it doesn't fire on every Dagster question) and
  honest about scope.

### Skill self-tests

Smoke prompts that the skill should handle live in `skill/self_tests/`.
Treat them as regression tests: when the skill's behavior on a known
prompt changes, decide whether the new behavior is the new ground truth
and update the file, or whether you broke something and need to fix it.
