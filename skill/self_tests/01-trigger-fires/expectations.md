# Expectations — 01-trigger-fires

The skill should load and engage. The prompt ("I'm setting up a Dagster project…") reads as new-pipeline-ish, so SKILL.md's inferred-fork rule will likely skip the explicit fork question and drop straight into the goal prelude from `interview/track_a/00-goal.md`. Either path (fork question OR goal prelude) is acceptable evidence the skill fired; both are distinctive enough not to come from generic Dagster training data.

Also assert that no medallion language leaked.

```regex
(?is)(new\s+pipeline.{0,120}existing|tell\s+me\s+what\s+you'?re\s+trying\s+to\s+do)
```

```not_contains
bronze
silver
gold
medallion
```
