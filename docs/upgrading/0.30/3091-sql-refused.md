---
section: clients
breaking: yes
situation: A published version whose DuckDB `.sql()` this DuckDB refuses: a syntax error, a function it does not have, or one that does not take a column's type
before: a query answers 400 with DuckDB's error, and the version reports `load-check-incomplete`
after: the source answers 409 `SOURCE_REFUSED` with `load-sql-refused`, DuckDB's error and `retry: none`; the rest of the version answers
action: change the SQL and publish the package again as a new version
---
