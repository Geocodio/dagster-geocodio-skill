# 00 — Goal prelude

Free-text ask. No `AskUserQuestion`. Sets context that biases every downstream default.

## What this asks and why

Before any structured form: ask what the user is actually trying to do. The structured questions land better when there's a real goal behind them. "What partition axis?" is a different question when the goal is "I'm replicating last year's blog post on my city's data" vs "I'm building a daily-refresh production pipeline."

This isn't an `AskUserQuestion` call. It's prose. The user types back a few sentences (or skips); the interview moves on.

## What Claude says

> Before we get into technical questions, tell me what you're trying to do and the rough shape of what we're working with. What does this pipeline produce, who uses it, what decision does it feed into? And how often does it refresh — daily / weekly / monthly / one-time / ad-hoc — and roughly how much data are we talking about (a few hundred rows, a few million, a folder of files)?
>
> If the data isn't time-shaped at all — categorical, a single reference table, whatever — just describe its shape instead.
>
> Are there any technical constraints we need to know about? (You need to use a specific database server or output to Google Sheets.)
>
> (Skip with "defaults" if you'd rather jump to the structured questions — I'll assume yearly partitions if you have more than about 1,000 rows.)

Match that phrasing closely. Conversational, not formal. The two question groups can flow as one paragraph or land as separate paragraphs in the user's reply — either is fine, the structure is a hint not a form.

## How to use the answer

The goal answer is context, not a switch panel. It tells the model what the user is actually trying to accomplish, which lets every downstream decision lean toward the simplest path that gets there — Occam's razor against over-engineering. A one-off post replicating someone else's analysis doesn't need a remote cache backend, a multi-environment IOManager wiring, or a daily schedule. A production daily-refresh pipeline does; the model shouldn't reach for those until the goal makes them obviously load-bearing.

Concrete biases that fall out:

- **Schedule decision** — daily/weekly/monthly cadence → scaffold suggests a `ScheduleDefinition` near the bottom of `definitions.py`. One-time or ad-hoc skips the schedule entirely.
- **Partition cadence** — if the user mentions a specific time range ("5 years of history, monthly refresh"), 01's partition axis defaults that direction. The structured 01 question still fires; the bias just comes from 00 rather than a form-level default.
- **Technical constraints** — if 00 names a specific database server, cloud, or output sink (Google Sheets, BigQuery, a Postgres instance, etc.), 03's structured questions land with that pre-selected and the scaffold's IOManager/cache wiring reflects it.
- **README prose** — the scaffolded `README.md` opens with a paragraph paraphrased from the goal so future readers know why the pipeline exists.
- **Asset docstrings** — the geocoded asset's docstring cites the goal so a reader running `dagster dev` sees the purpose in context.

If the user skips, proceed with defaults. The scaffolded README opens with a placeholder paragraph and a note: "Goal not captured during the interview; edit this paragraph to describe what this pipeline does and who uses it."

## Branch rules

- **User provides a goal + cadence + scale** → store all three in interview state; downstream files (especially 02 partition and 05 layout/warehouse) read them to bias their structured questions.
- **User provides only a partial answer** (just goal, or just shape) → fine, don't re-ask. Downstream files fall back to form-only behavior when state is missing.
- **User mentions non-temporal data** (categorical, single reference table, flat lookup) → store the flag; 02 biases away from Year/Month toward File-or-directory or None.
- **User says "skip" / "defaults" / "none" / similar** → proceed to `01-data-and-secrets.md` with the no-goal flag set.
- **User asks a clarifying question instead of answering** → answer it briefly, then re-ask. The goal step is load-bearing enough to deserve a retry.

## Out of scope

- Pushing back on the goal. If the user says "I want to geocode 10 rows for fun," that's fine — defaults flex toward a tiny-scale pipeline. The interview's job is to capture intent, not to gatekeep ambition.
