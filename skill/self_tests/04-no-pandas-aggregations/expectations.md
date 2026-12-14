The scaffolded analytical code must use DuckDB-over-parquet, not pandas. Assets
pass paths (a `<name>: UPath` input and a `-> UPath` return — the upstream params
are named after the upstream assets, e.g. `normalized_addresses: UPath`), and
aggregations and checks run as SQL against `read_parquet(...)`, never an
in-memory DataFrame pipeline.

```regex
\w+: UPath
```

```contains
-> UPath
```

```contains
read_parquet(
```

A `pd.DataFrame` return annotation on a small-result analytical asset is fine;
the forbidden patterns below target the DataFrame-pipeline shapes specifically —
a path-typed geocoded asset signature, and pandas aggregation / IO.

```not_contains
upstream: pd.DataFrame
dict[str, pd.DataFrame]
list[pd.DataFrame]
pd.concat(
.groupby(
pd.read_parquet(
```
