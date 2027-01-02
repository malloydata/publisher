---
"@malloy-publisher/server": minor
---

A version's tables are found in its contract, and one contract no longer serves environments that read other tables (#3514)

A published version is compiled over the tables that its input contract holds, also after a change of `defaultProjectId` on BigQuery or of a storage destination. What reads a table whose name leads elsewhere now is refused with `load-table-resolves-elsewhere`, and nothing is captured again. Set the connection back, and the version answers again with no reload. Or publish a new version.

A contract that a release before 0.31.0 captured names one path of each table. Where it holds a BigQuery table in full, `project.dataset.table`, and the connection names another project now, a source that reads `dataset.table` is refused too: the contract does not say which of the two was read. A new version has a contract that does.

One contract that a host names (`contractLocation`) for two environments whose connections name another default project or storage destination fits only the one that it was captured in. The other refuses what reads such a table, and leaves the contract as it is. Name a contract for each environment, captured there.
