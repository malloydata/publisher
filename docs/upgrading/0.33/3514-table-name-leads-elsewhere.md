---
section: operators
breaking: yes
situation: A connection's settings now send a table name of a published version to another table, such as after a change of `defaultProjectId` on BigQuery or of a storage destination
before: after an edit of a connection, the columns of the tables that the version reads are checked again
after: a query that reads that name answers 409 `SOURCE_REFUSED` with `load-table-resolves-elsewhere`, and a build of a stored table or an extract over it fails, under every `inputs.policy` and with `refuseOnDrift` off. The readers of such an extract, and of each extract that copies it, answer 409 too. On BigQuery, a table that the version's contract lacks is not read until the project is set back. The rest of the version answers
action: set the connection back, and the version answers again with no reload. Or publish a new version: raise `version` in `publisher.json`, and change nothing else to read the new table; to keep the old one on BigQuery, write its full path, `project.dataset.table`. See [When a connection no longer fits a version](../../inputs.md#when-a-connection-no-longer-fits-a-version)
check: Set `defaultProjectId` on each BigQuery connection that names no project. Only then can the server tell that the project changed.
---
