---
"@malloy-publisher/server": patch
---

Text comparisons over a DuckDB database that uses `COLLATE` give the source's answer

DuckDB does not say how a column compares. When any table, view or macro of the source's database is defined with a `COLLATE`, or the definitions cannot be read, a query that filters, groups or sorts by text now reads live data and not a stored table. Its path report names the stored table as skipped, with the reason `COMPARISON_SEMANTICS` or a `declineCode` that ends in `_comparison`. A table that a build stored from a `COLLATE` column counts as one. Queries that compare no text, and databases without a `COLLATE`, use their stored tables as before. A column whose name only contains the word, such as `collated_at`, no longer counts as one.
