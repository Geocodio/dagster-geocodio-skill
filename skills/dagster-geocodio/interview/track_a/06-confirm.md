# 06 — Confirm

The last step. Prose summary of every captured answer, then one `AskUserQuestion` call: proceed to scaffolding, or change something.

## What this asks and why

The interview captured 6–9 batches of answers across 00–05 (plus 01a / 01b / 04a if they fired). Before the scaffolding step writes files into the user's project, the user should see the full picture and either confirm or back out. Mistakes caught here cost a re-run of one interview file; mistakes caught after scaffolding cost a directory cleanup.

The confirm screen is also where the goal prelude's free-text gets surfaced again — the structured answers may have drifted from the goal, and the user gets one chance to notice.

## What Claude says

Before the `AskUserQuestion`, print a structured summary in prose. Template:

> Here's what I have. Read it through; if anything looks off, pick "Change something" below and I'll loop back.
>
> **Goal:** [the user's free-text from 00, verbatim; or "(not captured; defaulting)"]
>
> **Cadence and scale:** [paraphrased from 00; or "(not captured)"]
>
> **Upstream:** [01's shape] at [path or asset key, or "(bundled sample fixture)"]. **API key:** [01's API key handling].
>
> **Sample scan:** [if 01a ran: "scanned; found <findings>", or "scanned; sample looked clean", or "skipped"].
>
> **Grain:** [if 01b ran: the user's choice (Both / Just key_count / Just row_count / DIY) with the actual key column substituted; otherwise "(not asked — scan didn't flag duplicate-key inflation)"].
>
> **Partition axis:** [02's Q1 answer] — [02's Q2 count bracket]. Keys: [the free-text follow-up answer, or "(globbed from `<path>`)" for file/dir, or "(none)" for single-dataset].
>
> **Geocoding:** [03's endpoint] endpoint with appends [03's appends, comma-separated or "none"], accuracy floor [03's floor].
>
> **Cartography:** [04's polygon decision; if Spatial, list the geographies; if Tabular only, "Tabular only — no polygons"].
>
> **Dagster layout:** [05's layout — components or Definitions]. **Warehouse:** [05's warehouse, with URI if remote]. **Cache backend:** [05's cache choice] at [path].
>
> Ready?

The wording flexes — drop fields that don't apply, fold short answers into one paragraph if the list reads stiff. The structure is a target, not a rigid template.

## Closing note before scaffolding

After the structured summary and before the `AskUserQuestion`, append a closing note. Geospatial data has failure modes neither the user nor the scaffold can catch automatically; this is the user's last chance to internalize that before code lands.

Template:

> A note: Geospatial data is fussy. Check everything. Look for errors and ambiguities that are inherent in the data and that neither you nor a machine could catch, like `100 N. Plainview St.` and `100 S. Plainview St.` both being valid addresses with potential to be swapped.
>
> And it's not only ambiguous inputs. A geocoder can take a fully-disambiguated address — right street, right city, right ZIP — and confidently return a point miles away. A live test had a Bronx address with a correct ZIP land 51 km north, at 0.84 accuracy: above the floor, matched, and wrong. The confidence score is the geocoder grading its own work, so the accuracy and unmatched checks both pass it. When your data carries authoritative coordinates, diff your geocodes against them — that's the only thing that catches this class.
>
> Specific things this interview surfaced:
>
> - [each gotcha from interview state, one bullet each]

Pull bullets from gotchas the interview surfaced. Sources to harvest:

- **01a sample scan findings** — mixed casing, double-spacing, NULL locality columns, weird entries (e.g. `PLAZA 67`), addresses lacking state context, low locality-column coverage (>10% NULL), duplicate-key inflation.
- **01 upstream warts** — filename suggests one time range but the data covers another (e.g. `nyc_311_2020_to_2026.csv` containing only 2026 rows). If the scan didn't fire (parquet upstream, existing-asset upstream, user skipped), say so explicitly: "Nothing was checked — sample your inputs by hand before the first burn."
- **00 ↔ 02 mismatches** — goal mentioned monthly cadence but 02 picked yearly (or vice versa); surface as worth re-checking.
- **04 ↔ 03 vintage gaps** — polygons picked in 04 but no `census<year>` pinned in 03; flag the vintage-drift trap from `concepts/05`.

When nothing surfaced, replace the bulleted list with one sentence: "Nothing surfaced during the interview that needs flagging — but data warts are still your responsibility to look for. Sample your parquet outputs after every materialization."

Be attuned to capturing gotchas *as the interview runs* — write them into interview state so 06-confirm can surface them. The skill's job is to make these visible at the moment the user is about to commit, not bury them inside the structured summary above.

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "Ready to scaffold the pipeline?",
      "header": "Proceed",
      "multiSelect": false,
      "options": [
        {
          "label": "Yes, scaffold it",
          "description": "Hand off to the scaffolding step. The skill writes files into the target directory: pyproject.toml, src/<pkg>/{normalize,hashing,resources,cache/*,assets,checks,storage}.py plus the layout wiring (definitions.py for Definitions; components/geocodio_component.py + defs/geocode/defs.yaml + a definitions.py loader for components), tests/test_smoke.py, data/sample.csv (if tabular upstream), README.md, warehouse/.gitkeep. Then it verifies its own output: `uv sync --extra dev`, and `uv run pytest -x` if a Geocodio key is available — that first test run records a VCR cassette against the live API, so it costs a handful of real lookups."
        },
        {
          "label": "Change something",
          "description": "Loop back to a specific interview file. I'll ask which one — upstream, partition, geocoding shape, cartography, layout — and re-fire that file's AskUserQuestion."
        }
      ]
    }
  ]
}
```

## Recommended

No form-level default. The user should re-read the summary and make the call.

## Branch rules

- **Yes, scaffold it** → hand off control to the scaffolding step. The skill says: "Scaffolding now. I'll print each file as I write it; this should take under a minute." Then proceeds per `scaffolding.md`, which dispatches to the Definitions or components layout template per interview 05.
- **Change something** → fire a free-text ask: "Which step do you want to change? (00 goal, 01 data/secrets, 01a scan, 01b grain, 02 partition, 03 geocoding, 04 cartography, 04a geographies, 05 layout/warehouse.)" Loop back to the file the user names; re-fire its `AskUserQuestion` with the prior answers as conversational context ("you had picked X; want to change to something else?"). Re-run 06 when the loop returns.

The loop is unbounded — the user can revise as many times as needed before approving. Each revision updates interview state; the confirm summary reflects the latest values.

## Out of scope

- Partial scaffolding (write some files, skip others). The scaffold is atomic — either the whole shape lands, or nothing does. If the user wants a custom subset, the right move is to scaffold the full pipeline and then delete what they don't need.
- Showing a diff before write. The scaffold writes into a (presumed) fresh directory; there's nothing to diff against. If the user is scaffolding into an existing project, the scaffolding step prints "this directory already contains files; abort, overwrite, or merge?" — that's ticket 46's concern, not this file's.
