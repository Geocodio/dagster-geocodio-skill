# 01b — Grain follow-up

One `AskUserQuestion` call, four options. Conditional: only fires if `01a-scan-sample.md` flagged duplicate-key inflation (an `*_id`-like column with many repeats in the 100-row sample).

## What this asks and why

When rows duplicate on a key column (e.g. person-rows sharing a `stop_id`), analytical aggregations have two legitimate stories — one per row, one per distinct key. Most pipelines should emit both columns and let the consumer decide which to surface; the scaffold defaults to that pattern. The user can override.

The principle is [[emit-both-grains]]: row-count and distinct-key-count answer different questions; silently picking one is the bug. See also [[ripa-grain]] for the canonical worked example (RIPA stops vs persons), and [`concepts/01-normalization-and-hashing.md`](../../concepts/01-normalization-and-hashing.md) for the related query-identity vs place-identity distinction.

## Bias from context

The scan's finding *is* the bias. If the scan flagged duplicate-key inflation on a column called `stop_id`, the conversation says: "I saw `stop_id` repeat about N times per ID in the sample — each row and each `stop_id` are different units worth counting. I'd default to emitting both `stop_count` (distinct IDs) and `row_count` columns in the analytical assets. Confirm or override?"

00's hints rarely change this default. The exception: if 00 explicitly said the row IS the unit ("each row is a person and I want person-level counts"), bias `Just row_count`.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "Rows in your input duplicate on a key column. Each row and each distinct key are different units worth counting — what should the scaffolded aggregations emit?",
      "header": "Grain",
      "multiSelect": false,
      "options": [
        {
          "label": "Both row_count and <key>_count",
          "description": "Scaffolded analytical assets emit two columns; the user picks which one to surface downstream. Default ordering on the distinct-key count. The honest default — neither story is hidden."
        },
        {
          "label": "Just <key>_count",
          "description": "Only emit the distinct-key column. Use when the row is subordinate bookkeeping (e.g. person-records within a stop are detail, not analytical units)."
        },
        {
          "label": "Just row_count",
          "description": "Only emit the row aggregation. Use when the row IS the unit (each row is a person, counting people is the goal) and the duplicate-key column is coincidental."
        },
        {
          "label": "I'll wire it myself",
          "description": "Scaffold leaves a # grain: comment in assets.py at the spots where the choice matters."
        }
      ]
    }
  ]
}
```

The `<key>` placeholder in the question + option labels gets substituted at runtime with the actual column name the scan flagged (`stop_id`, `incident_id`, whatever). The skill says the substituted form when emitting the AskUserQuestion call.

## Recommended

No form-level default. The conversation-level recommendation is **Both** unless 00 said something specific. Both is the honest answer — emit two columns, let the consumer pick. The other options exist for users who know their grain story and want a tighter scaffold.

## Branch rules

- **Both row_count and `<key>_count`** → scaffolded analytical assets emit two columns: `<key>_count = COUNT(DISTINCT <key>)` and `row_count = COUNT(*)`. Default ordering on the distinct-key count. See [`concepts/04-asset-checks.md`](../../concepts/04-asset-checks.md) for the matching asset-check pattern.
- **Just `<key>_count`** → scaffolded analytical assets emit only `<key>_count = COUNT(DISTINCT <key>)`. No row_count column.
- **Just row_count** → scaffolded analytical assets emit only `n = COUNT(*)`. No collapse-key reference.
- **I'll wire it myself** → scaffold writes the example aggregation with both columns and a `# grain: pick distinct-key-count, row-count, or both` comment above the COUNT expressions.

The grain answer also informs the new asset check (per [[ripa-grain]] + ticket 52): if Both or Just <key>_count, the scaffold optionally adds a `row_count_vs_distinct_id_ratio` check that flags if the ratio drifts past a threshold — catches future data-shape changes that would re-conflate the grain.

## Out of scope

- Multi-key grain (rows duplicate on more than one key column). The scaffold handles one collapse key at a time; multi-key analyses are out of skill scope and surface as a comment in `assets.py`.
- Hierarchical grain (incidents within stops within reporting periods). Same — out of scope; the skill doesn't replace data modeling.
