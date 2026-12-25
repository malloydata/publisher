---
"@malloy-publisher/server": patch
---

A version published on 0.29.x waits for its first check before it reads a DuckDB file whose types may have changed

DuckDB 2.0 can read a column of a file as another type than DuckDB 1.5 did: text and timestamps in a JSON file, text and decimals in a CSV file. After the upgrade, a query of a version published on 0.29.x or earlier that reads such a column of a file, or any DuckDB table or view by name, waits, for up to 5 seconds, until the version's background check, which reads all of its connections, has ended. Then it answers, or is refused for the type that changed. If the check takes longer or cannot read the file, the query answers 409 `SOURCE_REFUSED` with the finding `load-check-incomplete` and `retry: same_target`. Other sources, and versions published on 0.30.0, answer at once.

A build of a stored table, view, query, rollup or extract over such an input now fails too, where it wrote a table with the new values, when the new type is one DuckDB 2.0 itself makes of the old one: its entry in `manifest.failures` has the new `code` `source_refused`, with `retryable: false` when the type changed and `true` while the input still waits for its first check. The run's other sources build, and the table that serves is kept.
