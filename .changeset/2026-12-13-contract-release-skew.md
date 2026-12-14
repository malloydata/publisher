---
"@malloy-publisher/server": minor
---

An input contract captured by another release no longer refuses an unchanged table

**[fix] A version's sources are no longer refused on upgrade (or rollback) because the new release spells a column's type differently.** The binding check compared each column of an inferred contract with the current release's read byte for byte, so a release that read an unchanged table as `TIMESTAMP WITH TIME ZONE` where the capturing one read `TIMESTAMPTZ`, BigQuery's `INTEGER` for `INT64`, `BOOLEAN` for `BOOL`, `NUMERIC(38,9)` for BigQuery's `NUMERIC`, Snowflake's `VARCHAR(16777216)` for `TEXT`, an `integer` number for a `BIGINT` read as `bigint`, a number for a column it captured as `sql native` or the reverse (a Malloy release that came to understand the native type, or a rollback across one), or a record's or an array's member read in any of those ways, answered `load-type-field-mismatch` and refused every source on the input, on every upgraded worker. Such a column is now compared as this release reads both sides, through one table of native-type synonyms per dialect, and reported with the new warning `load-type-field-remapped` (cause `contract`), which refuses nothing. A real change still refuses: a column gone, another Malloy type family, a narrowing, or a native type that is not a synonym on that dialect. The contract is never rewritten.

**A contract records the release that captured it**, as `capturedBy` (`publisher`, and `malloy` when known), beside `formatVersion`, which stays 1. A contract captured before 0.26.0 has none and is read and honoured as before; a release before 0.26.0 ignores the field. The warning names both releases.

**Who is affected:** a host or client that matches finding codes, which now include `load-type-field-remapped`. **What to do:** nothing; republish a version to capture its contract on the current release and clear the warning. See [docs/inputs.md](https://github.com/malloydata/publisher/blob/main/docs/inputs.md#a-contract-captured-by-another-release).
