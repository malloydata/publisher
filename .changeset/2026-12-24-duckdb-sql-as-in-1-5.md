---
"@malloy-publisher/server": patch
---

Three forms of DuckDB SQL keep their DuckDB 1.5 meaning, with a warning that says what to write

DuckDB 2.0 changed them, and a later release of Publisher will follow it. For now they answer as in 0.29.x: `~` and `!~` match the whole text, `//`, `%`, `mod()` and `divide()` by zero answer null (Malloy's own `%` on a DuckDB source too), and `x -> x + 1` is a lambda. A package gets a warning for each use Publisher finds in its `.sql()` and `sql_*` text, with the file, line and column: `duckdb-regex-partial-match` (write `regexp_full_match(text, pattern)`), `duckdb-division-by-zero` (write `nullif(d, 0)` for the divisor) and `duckdb-arrow-lambda` (write `lambda x: x + 1`). Search a connection's `setupSQL` and Malloy's own `%` yourself.

One form does change: `SELECT * ~ 'x'` and `* SIMILAR TO 'x'`, which pick columns, now take only those whose whole name matches, where 0.29.x took a match in any part. Each use gets a `duckdb-star-regex-match` warning that names the source, and a load that misses such a column says the same: write `COLUMNS('x')`.

DuckDB 2 also reads some operators in another order when no brackets say which part belongs together: `a = j ->> 'k'` was `(a = j) ->> 'k'` and is now `a = (j ->> 'k')`. No setting restores it, and rows can change with no error. Each such expression gets a `duckdb-operator-order` warning: put brackets around the part that belongs together.

DuckDB also makes up other names for some expressions that the SQL does not name, such as `trim(name)`. A load that misses such a column says to give the expression a name: `trim(name) AS name`.

Publisher uses DuckDB's own settings `regex_match_operator_semantics`, `error_on_division_by_zero` and `lambda_syntax` for this, on every DuckDB connection, and a `SET` in a connection's `setupSQL` wins. A MotherDuck connection that refuses a setting opens without it, and the server log names it once: a division by zero or such a lambda then fails the query, and SQL that uses `~` or `!~` is refused.
