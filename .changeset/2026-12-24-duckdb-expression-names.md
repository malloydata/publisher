---
"@malloy-publisher/server": patch
---

A DuckDB `.sql()` source with an expression that has no alias keeps answering after the move to DuckDB 2

DuckDB names a column with no alias by its expression, and DuckDB 2.0.1 spells some of those names another way: `trim(x)` was `main."trim"(x)` and is now `"trim"(x)`. A version published on 0.29.x whose `.sql()` source has such a column answered 409 `SOURCE_REFUSED` for every query of it. It now answers, with the warning `load-type-field-remapped`, when the SQL text shows it is the same column and nothing in the package names it. A query that names the column gets an error from the database. The source is still refused when the package uses the old name, in a field, a filter, an access rule, a classification or a stored table, or when the SELECT has a `*`. **What to do:** give each such expression an alias and publish a new version.
