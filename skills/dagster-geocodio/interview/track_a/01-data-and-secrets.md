# 01 — Data and secrets

Two sub-questions in one `AskUserQuestion` call: upstream shape and API key handling. A free-text follow-up captures the path or asset key after the batch.

## What this asks and why

The upstream shape changes the scaffolded pipeline structure. **Tabular file or URL** (CSV, TSV, Excel, Socrata or other public/token-auth'd endpoints) triggers a `raw_addresses` ingest asset that reads via DuckDB (`httpfs` for URLs, the `excel` extension for Excel) and writes parquet. **Parquet** plugs in directly; no ingest step. **Existing Dagster asset** gets a `deps=[AssetKey(...)]` reference and no ingest. **Sample fixture** falls through to the bundled fallback with a "swap upstream here" comment.

API key handling shapes how `definitions.py` wires `GeocodioResource`. `EnvVar("GEOCODIO_API_KEY")` is the simplest and the right default for first-time setup. Dagster's `secrets.yaml` is the production-shaped answer. "I'll wire it myself" leaves a stub.

## Bias from context

- **00 mentioned an existing pipeline / "adding to my Dagster project"** → existing-asset upstream is plausible; flag it as the conversational bias and ask which asset key.
- **00 mentioned Socrata / open data portal / public API endpoint** → pre-bias Tabular file or URL.
- **00 said "production" / "team" / "compliance"** → API key bias toward Dagster `secrets.yaml` (more secrets-management-shaped).
- **00 said "just exploring" / "one-off"** → API key bias toward `EnvVar` (less ceremony).
- **No specific hints** → no bias on upstream; bias `EnvVar` on the API key (the safer first-time default).

## AskUserQuestion payload

```json
{
  "questions": [
    {
      "question": "What shape is your upstream data?",
      "header": "Upstream",
      "multiSelect": false,
      "options": [
        {
          "label": "Parquet file or directory",
          "description": "DuckDB reads it directly. No ingest step in the scaffold."
        },
        {
          "label": "Tabular file or URL (CSV, TSV, Excel, Socrata, etc.)",
          "description": "CSV, TSV, Excel (.xlsx), other delimited text, or a public/token-authenticated URL (Socrata, S3-hosted CSV, raw GitHub link, etc.). Scaffold adds a raw_addresses asset that reads via DuckDB (read_csv_auto / read_xlsx / httpfs) and writes parquet."
        },
        {
          "label": "Existing Dagster asset (AssetKey)",
          "description": "Scaffold uses deps=[AssetKey(...)] and reads the asset's parquet output directly. No ingest step."
        },
        {
          "label": "Just give me the sample fixture (I'll wire upstream later)",
          "description": "Scaffold falls back to the bundled sample CSV and prints a 'swap upstream here' comment in assets.py. Useful for getting a runnable scaffold while you sort out where your real data lives."
        }
      ]
    },
    {
      "question": "How should the Geocodio API key get wired?",
      "header": "API key",
      "multiSelect": false,
      "options": [
        {
          "label": "EnvVar GEOCODIO_API_KEY",
          "description": "Read from environment via dagster.EnvVar('GEOCODIO_API_KEY'). Simplest setup; .env.example gets a placeholder line."
        },
        {
          "label": "Dagster secrets.yaml",
          "description": "Production-shaped: secrets.yaml is the source of truth, Dagster reads it at startup. The scaffold drops a secrets.yaml.example and a README note about gitignoring the real file."
        },
        {
          "label": "I'll wire it myself",
          "description": "Scaffold leaves a stub (api_key=... in definitions.py) with a TODO and a comment pointing at the Dagster resource-config docs."
        }
      ]
    }
  ]
}
```

## Recommended

No form-level default. The conversational bias usually picks a clear upstream (file/dir → CSV; "adding to existing project" → existing asset) and biases EnvVar for first-time setup.

## Branch rules

- **Upstream = Tabular file or URL** → free-text follow-up: "What's the file path or URL?" Scaffold detects source from the answer:
  - Local path: format from extension. `.csv` → `read_csv_auto(...)`. `.tsv` / `.tab` → `read_csv(..., delim='\t')`. `.xlsx` / `.xls` → `INSTALL excel; LOAD excel; SELECT * FROM read_xlsx(...)` (the extension is `excel`, not `xlsx` — `INSTALL xlsx` 404s on current DuckDB). Ambiguous (`.txt`, no extension) → inline follow-up: "What's the delimiter? (comma, tab, pipe, semicolon, etc.)" If `read_csv_auto` aborts with "not utf-8 encoded" (common for Excel exports / scraped data), retry with `encoding='latin-1'` — see `shared.md`'s read_csv_auto traps.
  - URL (`https://...`): `INSTALL httpfs; LOAD httpfs;` bootstrap. Extension detection still applies to the URL path.
  - URL with app-token pattern (`$$app_token=` query, recognized Socrata host, etc.) → inline follow-up: "Which env var holds the app token? (e.g. `SOCRATA_APP_TOKEN`)" Scaffold reads via EnvVar at runtime, substitutes into the URL, and adds the token to `.env.example` alongside `GEOCODIO_API_KEY`.
  - Socrata endpoint → prefer the `.csv` variant over `.json`. `read_csv_auto` handles the embedded tabs/newlines real civic text fields carry (they sit inside quoted CSV cells); `read_json_auto` raises `Invalid Input Error: Malformed JSON … unexpected character` on those control chars even though the JSON is valid and Python parses it fine — a live chicago-food run died at record 18,436 on a tab inside an unused `violations` field. Same dataset, robust reader: swap `…4ijn-s7e5.json` → `.csv` and `read_json_auto` → `read_csv_auto`.
  - URL needing complex auth (OAuth, signed URLs, multi-step flow) → out of scope. Scaffold drops a `# wire your URL fetch here` comment in `raw_addresses` and falls back to the bundled fixture for testing.
  - Empty path → fall back to the bundled fixture (CSV) and print: "Using bundled sample CSV; replace `data/sample.csv` with your real file."
- **Upstream = Parquet** → free-text follow-up: "What's the parquet file or directory path?" Required; don't fall through to fallback.
- **Upstream = Existing Dagster asset** → free-text follow-up: "What's the asset key? (e.g. `AssetKey(['raw', 'addresses'])`)" Required; scaffold emits `deps=[AssetKey([...])]`.
- **Upstream = Just give me the sample fixture** → no follow-up; use the bundled fallback fixture with the "swap upstream" comment.
- **API key = EnvVar** → `definitions.py` instantiates `GeocodioResource(api_key=EnvVar("GEOCODIO_API_KEY"))`; `.env.example` gets `GEOCODIO_API_KEY=`.
- **API key = secrets.yaml** → `secrets.yaml.example` gets the key placeholder; `definitions.py` reads from the secrets resource; `README.md` gets a paragraph about the secrets-management pattern.
- **API key = I'll wire it myself** → `definitions.py` has `GeocodioResource(api_key=...)  # TODO: wire your key` with a link to the Dagster resource-config docs.

After this batch lands answers + free-text path, **fire `01a-scan-sample.md`** if the user supplied a real path (not the fallback fixture, not an existing-asset upstream). Otherwise skip to `06-confirm.md`.
