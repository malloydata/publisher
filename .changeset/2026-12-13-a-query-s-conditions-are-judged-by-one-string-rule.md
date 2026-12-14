---
"@malloy-publisher/server": patch
---

A query's conditions over a stored table are judged by one string rule

A query answered from a stored table has its conditions (its `where:` and `having:` terms, and a join's `on`) judged by the fail-closed rule the check of its filters already used: a condition that compares a string by anything but equality (`length(c) > 3`, `lower(c) = 'x'`, `c ~ 'b%'`, `starts_with(c, 'b')`, `amt > 1 and c = 'x'`, or a field computed from a string, such as `lc = 'x'` where `lc is lower(c)`) needs a binary collation on the stored column. Before, the check of what a result compares read these as equality, or as no string compared. Answers do not change: such a query over a stored column with a deterministic, non-binary collation (a Postgres `en_US` column, an ICU locale) is now answered live, which costs more warehouse compute. See [docs/upgrading-to-0.26.md](https://github.com/malloydata/publisher/blob/main/docs/upgrading-to-0.26.md).
