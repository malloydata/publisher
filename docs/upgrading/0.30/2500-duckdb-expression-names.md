---
section: authors
breaking: yes
situation: A DuckDB `.sql()` source with an expression that has no alias, such as `trim(name)` or `cast(d as date)`
before: DuckDB 1.5.5 names the column `main."trim"("name")` or `CAST(d AS "DATE")`
after: DuckDB 2.0.1 names it `"trim"("name")` or `CAST(d AS date)`; functions, `extract()`, lists and records change too. A version published on 0.29.x keeps the old name. When nothing in its package names the column, it keeps answering, with the warning `load-type-field-remapped`, and only a query that names the column (or `select: *`) gets a 400 from the database. Otherwise, or when the SELECT has a `*` or a set operation, the source answers 409 `SOURCE_REFUSED` with `load-type-field-missing`; a stored table built from it keeps answering until its next rebuild, which fails when the table holds the column
action: give each such expression an alias (`trim(name) as name`), use that alias in the model, and publish a new version
check: Before you upgrade, search your models' DuckDB `.sql()` text for expressions with no `as`. After it, run `curl -s http://localhost:4000/api/v0/status | jq .degraded` a minute after the server is serving, since each version is checked in the background once it loads. It lists each package and version with refused sources, by name; the ones to look at have the code `load-type-field-missing`. The field is absent when nothing is refused. It covers the versions that are loaded, so an older version appears only after something uses it, and a source that a curated package hides is only counted, in `hiddenRefused`. `jq .inputFindings` on the same answer shows the versions with `load-type-field-remapped`, whose sources still answer. `--check` does not find either: it compiles the package afresh, with the new names.
rollback: 0.29.4 serves a version published on 0.29.x as before. A version published on 0.30.0 has the new names, so 0.29.4 refuses such a source until it is published again with an alias.
---
