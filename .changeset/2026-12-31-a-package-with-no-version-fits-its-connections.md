---
"@malloy-publisher/server": minor
---

A package with no version is refused, too, where a table name leads to another table, and `/status` lists it (#3514)

A package that is served with no version, as in watch mode, is now compared with its connections in the same way as a published version. After a change of `defaultProjectId` on BigQuery, or of a storage destination, what reads a table name that leads to another table answers 409 `SOURCE_REFUSED` with `load-table-resolves-elsewhere`. What reads a `publisher` connection waits, up to 5 seconds, until the connection is open and the kind of its remote is known; where it does not open in that time, the query answers 503 `INPUT_CHECK_PENDING`, and where it fails to open, the connection's own error. A build of what is refused fails in the same way, and a table that is stored already stays as it is.

Set the connection back, and the package answers again with no reload. Or reload the package, which then reads the table that the name leads to now. Until then `/status` lists the package under `loadErrors` with `stale: true`, and names the connection.
