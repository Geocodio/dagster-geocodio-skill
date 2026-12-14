# 02 — Domain and partition

First structured question. One `AskUserQuestion` call with two sub-questions: partition axis + rough scale. Sets the shape of `partitions_def` in the scaffolded `assets.py`.

## What this asks and why

The partition axis is where the data's logic varies — year is most common (annual schema drift, like RIPA), but month, file-or-directory layout, and "none yet" are all valid. See [`concepts/02-partitioning.md`](../../concepts/02-partitioning.md) for why this is the first technical question rather than something downstream.

The scale follow-up shapes a few defaults: a 100-partition pipeline gets a different `partitions_def` strategy than a 5-partition one. Both ride on `StaticPartitionsDefinition`; the difference is how the scaffold suggests you populate it (literal list vs generator vs config-driven).

## Bias from context

Read 00's goal and 01's data shape together. 01 fires first in the new order, so the path or asset reference is in interview state by the time this question fires.

From 01:

- **01 upstream = single file path** (one file, e.g. `data/stops.csv`) → bias toward **None — single dataset** unless 00 explicitly named a time axis.
- **01 upstream = directory or glob** (e.g. `data/raw/*/`, `data/2024/`) → bias toward **File or directory layout**.
- **01 upstream = URL** → bias toward **None — single dataset** (one URL = one source) unless 00 named a time axis.
- **01 upstream = existing Dagster asset** → match the upstream's existing partition definition if the user knows it; otherwise no specific bias.
- **01 upstream = sample fixture** → bias toward **None — single dataset**.

From 00:

- **00 said monthly refresh, multi-year history** → "Based on what you said, I'd pick Month with roughly N keys."
- **00 said one-time / ad-hoc** → "Sounds like a one-off; None — single dataset is probably right."
- **00 said folder of files / directory of CSVs / similar** → "Sounds like File or directory layout."
- **00 set the non-temporal flag** (categorical, single reference table) → "I'll bias away from time-based axes; File or directory layout or None is most likely."
- **00 said annual cadence with multi-year history** → "Based on what you said, I'd pick Year."
- **00 captured no useful state** → fall back to 01's data-shape bias alone; if 01 also captured nothing useful, send the form as a genuine open question.

When 00 and 01 conflict (00 says monthly cadence, 01 is a single file), surface the conflict: "00 said monthly refresh but 01 looks like a single file — should we partition on year/month inside one file, or is this the snapshot?" The user resolves.

The user still picks. The bias is a recommendation in the conversation, not a form-level default — which is why no option carries `(Recommended)` in the payload below.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "What's the natural partition axis for your data? (If none of these fit, pick Other and describe — source/vendor, region, custom categorical, etc.)",
      "header": "Partition axis",
      "multiSelect": false,
      "options": [
        {
          "label": "Year",
          "description": "Annual schema drift, year-over-year analysis, usually one physical file per year. A common time axis for civic and operational data."
        },
        {
          "label": "Month or other time period",
          "description": "Monthly refresh, weekly cohort, daily ingestion. One physical file per time bucket."
        },
        {
          "label": "File or directory layout (heterogeneous)",
          "description": "Your input is already organized as files (one file per partition) or subdirectories (one subdir per partition). The scaffold globs the path and treats each file or subdir as a partition key. Often a good idea when data comes from disparate sources."
        },
        {
          "label": "None — single dataset",
          "description": "One CSV or similar; no axis worth partitioning on. The scaffold drops partitions entirely; the geocoded asset is unpartitioned. All runs are all or nothing."
        }
      ]
    },
    {
      "question": "Roughly how many partitions will this pipeline manage?",
      "header": "Partition count",
      "multiSelect": false,
      "options": [
        {
          "label": "1–10",
          "description": "Small. A static list with simple keys (StaticPartitionsDefinition). Easiest to reason about; fine for a few years of historical data, a handful of sources, or a single dataset. Must be maintained in code."
        },
        {
          "label": "11–25",
          "description": "Medium. A static list unless a dynamic function is easy and you expect to add more partitions; scaffold will discuss ideal balance between editability and dynamism."
        },
        {
          "label": "26–100",
          "description": "Larger. The scaffold should definitely generate the partition keys from a function (year range, month range, filenames, etc.) rather than typing them out."
        },
        {
          "label": "100+ (probably DynamicPartitions)",
          "description": "To discuss later in the process; currently out of scope for this skill."
        }
      ]
    }
  ]
}
```

## Recommended

No form-level default. The `(Recommended)` tags on Year and "1–10" were removed because the right answer depends on what 00 and 01 captured. The conversation-level recommendation comes from 01's data shape and 00's cadence + scale + temporality (see Bias from context above): Claude says "based on what you said, I'd pick X" before sending the form; the user confirms or overrides.

When 00 captured nothing useful — the user skipped, or gave a goal but no shape — no recommendation. The form fires as a genuine open question, and Claude waits for the answer without nudging.

## Branch rules

- **Year + 1–10** → scaffolded `partitions_def` is `StaticPartitionsDefinition(["2022", "2023", "2024", "2025", "2026"])` with the actual keys substituted in. Editable literal, easy to maintain at this scale.
- **Year + 11–25** → fire the inline stable-or-growing follow-up (see free-text capture below). **Stable** (will stay around this size for the foreseeable future) → emit a literal static list with a comment showing the generator alternative. **Growing** (likely to hit 25+ within a year) → emit `StaticPartitionsDefinition([str(y) for y in range(START, END + 1)])` with `START` and `END` as named constants so adding years is a one-line edit.
- **Year + 26–100** → always emit `StaticPartitionsDefinition([str(y) for y in range(START, END + 1)])` with named constants. At this size the literal list isn't editable by hand without errors.
- **Month or other time period (any count)** → same bracket-driven rules as Year. Swap the key generator and the `partition_expr` metadata accordingly.
- **File or directory layout (any count)** → scaffold reads the supplied glob at construction time, lists matching files/subdirs, and emits `StaticPartitionsDefinition` with one key per match. A comment in `definitions.py` shows the `DynamicPartitionsDefinition` + sensor alternative for when files arrive after pipeline construction.
- **None — single dataset** → drop `partitions_def` from `@asset` calls; the scaffolded geocoded asset is unpartitioned. Skip the `partition_expr` metadata.
- **Other** (user typed a custom axis via the tool's Other field) → drop a `# axis: <description>` comment near the `partitions_def` placeholder so the user can wire it themselves; emit `StaticPartitionsDefinition([...])` with an empty list and a TODO. The scaffold doesn't pretend to handle every categorical axis; it surfaces the user's intent and stays out of the way.
- **100+ (any axis)** → print a note: "At this partition count you likely want `DynamicPartitionsDefinition` + a sensor — partition keys get registered at runtime as new data arrives, not declared in code. The scaffold doesn't ship that pattern; the [Dagster dynamic partitions docs](https://docs.dagster.io/concepts/partitions-schedules-sensors/dynamic-partitions) cover the wiring."

The actual partition keys (or glob) get captured via free-text follow-ups after the batch, branched on Q1's answer:

- **Year / Month / Other** → "What are the partition keys? (e.g. `2022, 2023, 2024, 2025, 2026` or `Jan, Feb, Mar` or `vendor_a, vendor_b`.)"
- **File or directory layout** → "What's the file or directory glob? (e.g. `data/raw/*.csv` for one file per partition, or `data/raw/*/` for one subdirectory per partition.)"
- **None — single dataset** → no follow-up.

If Q2 was **11–25**, fire one more inline follow-up before scaffolding: "Is this partition count stable — will it stay around this size for the foreseeable future? Or growing — likely to hit 25+ within a year?" The answer routes the scaffold's choice of literal-list-vs-generator per the 11–25 branch rule above.

The free-text answer (and the stable/growing follow-up, when it fires) becomes the literal or generator-driver in the scaffolded `partitions_def`.

## When the partition column is dirty — surface it, let the operator choose

If the partition axis derives from a column the 01a scan flagged as dirty (a year/date with corrupted values, an out-of-range category), **do not silently pick the partition definition.** Re-surface the anomalous values at the confirm step and ask how to handle them — this is a data-quality decision the operator owns, not a default.

The **default is light and free**: declare only the valid keys in `partitions_def` (a row with an out-of-set key has no partition to land in, so it's excluded by construction; the source file still holds it), and surface the excluded count with one line of `add_output_metadata`/`log.warning` on the ingest asset or a single always-pass check. Don't scaffold a dedicated quarantine asset by default — it's a graph node and a path-convention footgun for what's usually one dataset's quirk. Offer the heavier options only when the operator asks:

- **Keep visible** — declare the bad value as its own partition key so it materializes as a partition you can't miss.
- **Remap** — fold it into the intended key (only when you *know* the corruption, e.g. `0023`→`2023`).
- **Quarantine asset** — when the operator wants the set-aside rows as a queryable artifact (inspect / route / repair), add the unpartitioned `quarantined_<grain>` asset from `concepts/02-partitioning.md`. Otherwise the free exclusion above already keeps them out of the aggregates.
- **Drop** — filter the bad rows at ingest, only when they're genuine garbage (never for a recoverable value — that loses data silently).

**The DuckDB date-sniffing sub-trap.** San Diego RIPA's `STOPDATE` carries a `0023` year stratum (1,000 of 5,000 rows) *alongside* a real `2023`. Deriving the partition key trips a trap: `read_csv_auto` sniffs `STOPDATE` as `DATE`, and `0023-12-21` is a legal year-23 date, so `LIKE '0023%'` binder-errors and a naive year-cast renders `23`, not `0023`. Derive with `SUBSTR(CAST(<col> AS VARCHAR), 1, 4)` to preserve the zero-padding, and key both the valid-year allow-list and any out-of-set surfacing off that same expression.
