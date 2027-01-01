---
"@malloy-publisher/server": minor
---

A published version no longer moves to another table when a connection's settings change (#3514)

After a change of `defaultProjectId` on BigQuery, or of a storage destination, a table name of a published version can lead to another table than the one it was published with. What reads that table now answers 409 `SOURCE_REFUSED` with the new finding `load-table-resolves-elsewhere`, and a build of it fails, under every `inputs.policy` and with `refuseOnDrift` off. The rest of the version answers.

Set the connection back, and the version answers again with no reload. Or publish a new version: raise `version` in `publisher.json`, and change nothing else to read the new table. To keep the old table on BigQuery, write its full path, `project.dataset.table`.

Set `defaultProjectId` on each BigQuery connection that names no project. Only then can the server tell that the project changed.

Where a connection is another kind of database than a version was published on, a refused query or build and `/status` now say so. The code is `load-table-unreadable`, as before.
