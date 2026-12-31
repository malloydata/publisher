---
"@malloy-publisher/server": patch
---

A build says which database it was made in: `targetTag` on a connection, `builtTargetTag` on a manifest entry

A connection takes an optional `targetTag`, a host's own name for the database the connection points at. Each build of a stored table copies it to the table's manifest entry as `builtTargetTag`, and an entry that a run carries without building it keeps the one it had. A host that points a connection at another database can then tell which tables were built where.

Publisher compares the two with nothing. The tag is no part of a stored table's address, so setting or changing it rebuilds no table and takes none out of serving. An update of the connection that leaves `targetTag` out keeps it, unless the update points the connection at another database: then the tag is cleared. A new host, port, database, catalog, schema, account, project or bucket is another database; a new password, token, key, role or user is not, but for a connection whose settings do not say where it points (a Postgres string that names no database or is in keyword/value form, a MotherDuck connection). So send the tag with every update; the page below lists the changes by connector type. Both fields are absent unless a host sends the tag, and an `#(extract)`'s entry has none, since its table is in a storage destination. See [Telling which database a table was built in](https://github.com/malloydata/publisher/blob/main/docs/connections.md#telling-which-database-a-table-was-built-in-targettag).
