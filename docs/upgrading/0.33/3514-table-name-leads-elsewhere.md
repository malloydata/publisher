---
section: operators
breaking: yes
situation: A connection's settings now send a table name of a published version to another table, such as after a change of `defaultProjectId` on BigQuery or of a storage destination
before: the version can move to the new table by itself
after: what reads the table answers 409 `SOURCE_REFUSED` with `load-table-resolves-elsewhere`, under every `inputs.policy` and with `refuseOnDrift` off. The rest of the version answers
action: set the connection back, and the version answers again with no reload. Or publish a new version: raise `version` in `publisher.json`, and change nothing else to read the new table; to keep the old one on BigQuery, write its full path, `project.dataset.table`. See [When a connection no longer fits a version](../../inputs.md#when-a-connection-no-longer-fits-a-version)
check: Set `defaultProjectId` on each BigQuery connection that names no project. Only then can the server tell that the project changed.
---
