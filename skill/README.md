# `skill/` — dev tooling for the dagster-geocodio Claude Code skill

This directory holds the self-test harness for the skill at `skills/dagster-geocodio/`. Deliberately **not** inside `skills/` — the harness is a dev tool, not part of the deployed skill.

## Two modes: replay (default) and record

The runner has two modes. CI uses replay; authors use record once per scenario change.

### Replay — `python skill/run_self_tests.py`

Reads each scenario's `cassette.txt` (a captured `claude --print` stdout from a prior recording), runs the scenario's assertions against it. **No Anthropic API call. No API key needed. No cost.** This is what CI runs.

Pass: exit 0, one `PASS` line per scenario.
Fail: exit 1, the failing scenario's prompt + the cassette + the failed assertion get dumped. The most common cause is a stale cassette — the skill changed but the cassette wasn't re-recorded.

If a scenario has no `cassette.txt`, replay fails with a message telling you to run `--record` for that scenario.

### Record — `python skill/run_self_tests.py --record [--force] [--budget USD]`

Shells out to `claude --print` against the installed skill (in a temp directory), writes stdout to `cassette.txt`, then runs the scenario's assertions against it. **Costs Anthropic API budget** (capped per scenario by `--max-budget-usd`, default `$1.00`).

Per-scenario actual cost varies a lot. A scenario that fires the skill's interview flow (file reads, AskUserQuestion turns) burns through cents quickly — needs at least ~$1 to reach the fork question. A scenario that asserts the skill *doesn't* fire usually costs cents. Override per-run with `--budget 2.00` if a recording aborts on budget.

The default refuses to overwrite existing cassettes. Pass `--force` to re-record.

Commit the resulting cassettes. CI replays from them.

### `--scenario NAME`

Either mode supports `--scenario NAME` (repeatable) to limit the run to specific scenarios.

## When to record

- You added a new scenario → run `--record --scenario <name>` once to capture its cassette.
- You changed a scenario's prompt → re-record (`--record --force --scenario <name>`).
- You changed the skill in a way that should change Claude's response → re-record affected scenarios.
- A cassette has drifted enough that replay fails on a legitimate skill change → re-record after confirming the change is intentional.

## How `claude --print` loads the skill

The runner relies on Claude Code reading skills from `cwd/.claude/skills/` when invoked with `--setting-sources project,local`. The full command:

```
claude --print \
  --setting-sources project,local \
  --permission-mode bypassPermissions \
  --max-budget-usd 0.20 \
  "<prompt>"
```

Run from a `cwd` that contains `skills/dagster-geocodio/SKILL.md`. This is the documented spelling for project-local skills.

If a future Claude Code release changes this contract, the fallback options in priority order:

1. `--add-dir <path-to-skill>` — preferred fallback; doesn't require touching the user's `~/.claude`.
2. Symlink the skill into `~/.claude/skills/` for the test run and clean up after. Touches user state — least preferred.
3. A Claude Code env var (`CLAUDE_SKILLS_PATH` or whatever the version-current spelling becomes).

Update both this README and `run_self_tests.py` if the contract changes; the runner's `CLAUDE_FLAGS` constant is the source of truth for the invocation.

## Adding or updating a scenario

See `self_tests/README.md`.

## CI

`.github/workflows/skill-self-tests.yml` runs replay mode on PRs into `main` (and on push to `main`), gated to paths under `skills/`, `skill/`, or the workflow file. The CI job needs **no Anthropic API key** — it replays committed cassettes only.

If you want CI to record cassettes (e.g., on a manual trigger), that's a separate `workflow_dispatch` job and would need `ANTHROPIC_API_KEY` as a secret — deliberately not part of the auto-on-PR flow.
