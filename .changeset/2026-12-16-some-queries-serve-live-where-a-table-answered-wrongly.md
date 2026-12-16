---
"@malloy-publisher/server": patch
---

Some queries are now answered live where a stored table answered them wrongly

Stricter only: nothing is refused and no load fails. Answers do not change, but some queries that were served from a stored table are now answered live, which costs more warehouse compute.

- A query's conditions over a stored table (its `where:` and `having:` terms, and a join's `on`) are judged by the fail-closed rule the check of its filters already used. A condition that compares a string by anything but equality (`length(c) > 3`, `lower(c) = 'x'`, `c ~ 'b%'`, `starts_with(c, 'b')`, `amt > 1 and c = 'x'`, or a field computed from a string, such as `lc = 'x'` where `lc is lower(c)`) needs a binary collation on the stored column. Before, the check of what a result compares read these as equality, or as no string compared, so a stored column with a deterministic, non-binary collation (a Postgres `en_US` column, an ICU locale) could answer them.
- Simulated materialization makes the run's decisions with the run's own functions. A `#(materialize)` table whose inlined `join_one` a run refuses (its key repeats, or its key types or collations are not proved) is now predicted left out and answered live, logged with the step `inline_join`, and so is a persisted view or named query over its table (`upstream_not_built`). Before, the simulation predicted both built and served them.

See "Some queries answered live where a table answered them wrongly (0.26.1)" in [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md#some-queries-answered-live-where-a-table-answered-them-wrongly-0261).
