---
section: clients
breaking: yes
situation: A published version whose DuckDB `.sql()` this DuckDB refuses: a syntax error, or, in a version published on 0.29.x or earlier and not read by a check since, a function DuckDB 2.0 does not have or that does not take a column's type
before: a query answers 400 with DuckDB's error, and the version reports `load-check-incomplete`
after: the source answers 409 `SOURCE_REFUSED` with `load-sql-refused` and `retry: none`; the rest of the version answers
action: change the SQL and publish the package again as a new version; DuckDB's error is in the server log
---
