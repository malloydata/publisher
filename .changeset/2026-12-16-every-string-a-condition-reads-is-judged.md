---
"@malloy-publisher/server": patch
---

Every string a query's conditions read is judged

Stricter only. Answers do not change and no load fails. A few queries that were served from a stored table are now answered live, which costs more warehouse compute. An `#(extract)` build that reads such a query can fail.

- The check of what a result groups and orders by now reads a condition the way the check of a query's filters already did. That covers its `where:` and `having:` terms and a join's `on`. A condition that compares a string by anything but equality, or through a value computed from it, now counts as ordering that string. Examples: `length(c) > 3`, `lower(c) = 'x'`, `c ~ 'b%'`, `amt > 1 and c = 'x'`, and `lc = 'x'` where `lc is lower(c)`. Before, the result check read such a string as grouped, or as not compared at all. The change shows only where the result check judges a stored table that the filter check does not, and that table cannot be shown to order the string as its source does. A Postgres column that keeps its source's collation, and a DuckDB or BigQuery table under its default binary collation, serve these queries as before.
- Simulated materialization makes the run's decisions with the run's own functions. Some `#(materialize)` tables have an inlined `join_one` that a run refuses, because its key repeats or its key types or collations are not proved. The simulation now predicts such a table left out and answered live, logged with the step `inline_join`. A persisted view or named query over its table is predicted left out too (`upstream_not_built`). Before, the simulation predicted both built and served them.

See "Every string a query's conditions read is judged (0.26.1)" in [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md#every-string-a-querys-conditions-read-is-judged-0261).
