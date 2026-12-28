---
section: authors
breaking: yes
situation: Hand-written DuckDB SQL (`.sql()`, raw queries, `setupSQL`), now run by DuckDB 2.0.1
before: DuckDB 1.5.5: an untyped `NULL` in a raw query's result is an `INTEGER`; an unnamed row value reads back as an object; a Catalog Error leaves an open transaction usable
after: an untyped `NULL` column has its own `NULL` type in a raw query's result (a model and a stored table keep `INTEGER`); an unnamed row value reads back as an array; a Catalog Error aborts the open transaction
action: cast an untyped `NULL` in a raw query, and do not probe for a missing table inside a transaction
check: Search each `setupSQL` for `BEGIN`, and your DuckDB SQL for rows with no names, such as `row(1, 2)`.
---
