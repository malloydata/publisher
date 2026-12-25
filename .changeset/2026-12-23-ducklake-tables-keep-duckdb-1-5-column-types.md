---
"@malloy-publisher/server": patch
---

A DuckLake table keeps the column types DuckDB 1.5 gave it for an untyped `NULL` and nanosecond UTC timestamps

DuckDB 2.0 gives an untyped `NULL` and a Parquet file's nanosecond UTC timestamp types of their own, which a DuckLake catalog of format 1.0 (every one 0.29.x made) refuses. Builds, extracts and admin loads store them as 0.29.x did, in a catalog of any format and inside lists, structs and maps:

- An untyped `NULL` or an empty list is `INTEGER`, and a JSON file's field that is null in every row is `JSON`. One difference: in a build or an extract that reads a JSON file, a `NULL` you write yourself is `JSON` too. Write `NULL::INTEGER` to keep the old type.
- A nanosecond UTC timestamp is `TIMESTAMP WITH TIME ZONE`, and its digits past the microsecond are cut, not rounded. An extract cuts them without failing the build, as before.

A type the catalog's format still refuses fails with a 422 that names the type and says to cast the column.
