# Self-test scenarios

Each subdirectory is one scenario. The runner (`../run_self_tests.py`) iterates them in sorted order, runs `claude --print` against the installed skill, and asserts the output against `expectations.md`.

## Adding a scenario

1. Create a subdirectory under `skill/self_tests/`. Name it descriptively (`smoke_triggers_on_geocodio_prompt`, `track_a_csv_definitions_layout`, etc.) — the runner uses the directory name as the scenario ID.
2. Write `prompt.md`. Plain prose. This is the user's first message to Claude.
3. Write `expectations.md`. One or more fenced blocks of supported kinds:

   ````
   ```contains
   exact substring
   ```

   ```regex
   (?is)case-insensitive.{0,80}with-dotall
   ```

   ```not_contains
   each line is a separate forbidden substring
   bronze
   silver
   gold
   ```
   ````

   Three kinds. Anything else is YAGNI for now. Prefer `regex` for resilient assertions on prose that paraphrases; prefer `contains` for citations of specific filenames or code shapes.

4. Run the scenario locally before committing: `python skill/run_self_tests.py --scenario <dirname>`.
5. On failure, the runner dumps the prompt, Claude's stdout, Claude's stderr, and which assertion failed. Update the assertion or the skill, not both blindly.

## What scenarios should cover

Four scenarios ship today:

- **01-trigger-fires / 02-trigger-stays-silent** — the activation boundary.
- **03-track-a-scaffold-inventory** — a non-interactive Track A planning prompt pointed at the Chicago fixture; asserts the definitions-layout file inventory (core modules + the chosen package name).
- **04-no-pandas-aggregations** — asks the skill to print the `assets.py` / `checks.py` it would generate; asserts the DuckDB-over-parquet shapes (`upstream: UPath` / `-> UPath` / `read_parquet(`) and bans the DataFrame-pipeline patterns (`pd.concat`, `.groupby`, `pd.read_parquet`, `dict[str, pd.DataFrame]`).

Real public-data slices for the scaffold scenarios live in `skill/self_tests/fixtures/` (see its README) — not synthetic addresses, which pass every check trivially.

Deliberately **not** covered here, because the harness is one-shot `claude --print` + structural assertions: a full scaffold-then-`pytest` loop with VCR cassettes, multi-turn interview transcripts, and a nightly job (the original ticket-49/54 scope, written for a richer harness). End-to-end "the generated code runs" coverage comes from manual live burns instead.

## What this is not

- **Not LLM-as-judge.** Structural assertions only. LLM-as-judge buys flexibility at the cost of maintenance churn; the skill doesn't need it.
- **Not retried on failure.** Flaky output is a real signal worth seeing. If a scenario is genuinely non-deterministic, tighten the assertion.
- **Not a substitute for `pytest`.** This exercises the skill end-to-end through `claude --print`; the scaffolded project's own tests (the VCR smoke test in PR 5's template) cover the generated code.
