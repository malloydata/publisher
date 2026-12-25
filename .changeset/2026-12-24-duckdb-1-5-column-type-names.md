---
"@malloy-publisher/server": patch
---

A version published on DuckDB 1.5 keeps answering when DuckDB 2.0 names a column's type differently

DuckDB 2.0 names some types another way for a file or a query that did not change, and a version published on 0.29.x was refused for it (409 `SOURCE_REFUSED`, `load-type-field-mismatch`). It now answers, and a new publish reads these as 0.29.x did, inside lists, structs and maps too:

- A nanosecond UTC timestamp or a nanosecond time in a Parquet file.
- An untyped `NULL`, an empty list, and a JSON field that is null in every row. A model can compute over an untyped `NULL` in `.sql()` again.

A column whose value changes, such as `x'00'`, `row(1, 2)`, a 42-digit integer literal or a JSON file's time with a zone (`2024-01-02T03:04:05Z`), is still refused. The [upgrade guide](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.30.md) lists them and says what to write.
