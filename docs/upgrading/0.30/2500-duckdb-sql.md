---
section: authors
breaking: yes
situation: Hand-written DuckDB SQL (`.sql()`, raw queries, `setupSQL`), now run by DuckDB 2.0.1
before: DuckDB 1.5.5: `~` matches the whole text; `x -> x + 1` is a lambda; `//`, `%`, `mod()` and `divide()` by zero answer `NULL`; a result column that is an untyped `NULL` is an `INTEGER`; an unnamed row value reads back as an object; a Catalog Error leaves an open transaction usable
after: `~` matches any part of the text, so a filter written with it can return more rows, and one written with `!~` fewer, with no error; `x -> x + 1` is refused; `//`, `%`, `mod()` and `divide()` by zero raise an error (`/` does not, nor do `%` and `mod()` of floating-point numbers); such a column has its own `NULL` type in a query's result (a stored table keeps `INTEGER`), and a model that computes over one in a `.sql()` source does not compile, so its package does not load; an unnamed row value reads back as an array; a Catalog Error aborts the open transaction
action: replace `text ~ pattern` with `regexp_full_match(text, pattern)` (and `!~` with `NOT` before it), write lambdas as `lambda x: x + 1`, guard a divisor with `nullif(d, 0)`, cast an untyped `NULL`, and do not probe for a missing table inside a transaction
check: The `duckdb-regex-partial-match` warning names the uses of `~` and `!~` it finds in a package's SQL. Search your models' DuckDB SQL and each `setupSQL` for `~`, `->`, `//`, `%`, `mod(` and `divide(`.
---
