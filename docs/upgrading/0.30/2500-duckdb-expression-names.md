---
section: authors
breaking: yes
situation: Hand-written DuckDB SQL whose SELECT has an expression with no alias, such as `trim(name)` or `cast(d as date)`
before: DuckDB names the column after the expression, for example `main."trim"("name")`, and the source answers
after: DuckDB 2.0.1 spells some of these names another way ([which ones](#unaliased-duckdb-expressions-that-change-name)). **When you publish:** a model that uses the old name does not load, and the error says that the name is not defined and to give the expression a name; a model that does not use it loads, and the column has its new name. **A version published before the upgrade** misses the column it was published with. Until its first check ends, a query for that column answers 400 and other columns answer. After it, the source, and every source that joins or extends it, answers 409 `SOURCE_REFUSED` with the finding `load-type-field-missing`, which says only that a column is missing, also for a query that does not use the column. The package's other sources answer. A source already stored as a table keeps answering from that table, but a rebuild of it fails, and after that it can answer 409 too. **A client that reads the columns of hand-written SQL by name** can find one renamed, with no error
action: give the expression an alias (`trim(name) as name`), use the alias wherever the model or a client names the column ([more](../../packages.md#expressions-without-a-name)), and publish a new version, before the upgrade if you can: an alias works on both releases
check: Search your models for DuckDB `.sql()` sources (`grep -rn --include='*.malloy' --include='*.malloynb' '\.sql(' .`) and look in each SELECT for an expression with no `as`, such as a cast, `extract()` or a function call. `--check` finds only a model that uses the old name: it compiles the package afresh, with the new names. After the upgrade, a minute after the server is serving, run `curl -s http://localhost:4000/api/v0/status | jq .degraded`: it names each loaded version's refused sources, and these have the code `load-type-field-missing`, or `load-dependency-refused` for some that are refused only through another source. It also names a stored source that still answers from its table, and only counts, in `hiddenRefused`, a source that the package's `index.malloy` hides. It is `null` when nothing is refused.
rollback: A version published on 0.29.x answers on 0.29.x as before. A version first published on 0.30.0 with an unaliased DuckDB expression that changed name holds the new name, so 0.29.x refuses the source. With an alias, it answers on both.
---

### Unaliased DuckDB expressions that change name

These were compared on DuckDB 1.5.5 and 2.0.1. The list is not complete, and the same change inside a
longer expression changes that name too. A plain column, `count(*)`, `sum(a)`, `a + b` and
`upper(name)` keep their names.

| Expression                   | Name in 0.29.x                             | Name in 0.30.0              |
| ---------------------------- | ------------------------------------------ | --------------------------- |
| `trim(name)`                 | `main."trim"("name")`                      | `"trim"("name")`            |
| `substring(name, 1, 2)`      | `main."substring"("name", 1, 2)`           | `"substring"("name", 1, 2)` |
| `position('a' in name)`      | `main."position"("name", 'a')`             | `"position"("name", 'a')`   |
| `extract(year from d)`       | `main.date_part('year', d)`                | `date_part('YEAR', d)`      |
| `cast(d as date)`, `d::date` | `CAST(d AS "DATE")`                        | `CAST(d AS date)`           |
| `a::double`                  | `CAST(a AS "DOUBLE")`                      | `CAST(a AS double)`         |
| `[a, b]`                     | `main.list_value(a, b)`                    | `list_value(a, b)`          |
| `{'k': a}`                   | `main.struct_pack(k := a)`                 | `struct_pack(k := a)`       |
| `if(a = 1, 2, 3)`            | `CASE  WHEN ((a = 1)) THEN (2) ELSE 3 END` | `"if"((a = 1), 2, 3)`       |
| `not (a = 1)`                | `(a != 1)`                                 | `(NOT (a = 1))`             |
| `-a`                         | `-(a)`                                     | `(-(a))`                    |
| `true`                       | `CAST('t' AS BOOLEAN)`                     | `true`                      |
