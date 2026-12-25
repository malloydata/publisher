---
section: clients
breaking: yes
situation: A run that builds a stored table, view, query, rollup or extract over a DuckDB input that 2.0.1 reads as another type, in a version published before the upgrade
before: the build reads the input and writes the table
after: Nothing is written, and the table that serves is kept. This is so when 2.0.1 itself makes the new type of the old one, such as `TIMESTAMP` to `TIMESTAMP WITH TIME ZONE`; over any other changed column the build runs as before, until 0.30.1. The entry in `manifest.failures` has the new `code` `source_refused`. `retryable` is `false` when the type changed, and `true` while the input waits for its first check after the upgrade. The run's other targets build
action: when `retryable` is `true`, run the build again. When it is `false`, publish a new version with the type written out ([which columns](#duckdb-columns-that-change-type))
---
