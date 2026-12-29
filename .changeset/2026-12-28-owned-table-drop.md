---
"@malloy-publisher/server": minor
---

The admin API does not drop a table a build marked, unless the caller names its mark

`DELETE /catalogs/{catalogName}/schemas/{schemaName}/tables/{tableName}` on the admin API answers `409 TABLE_OWNED_ELSEWHERE` for a table that carries a materialization build's ownership mark, on an admin-only server too. It used to drop the table, even while a package was serving it. A table with no mark is dropped as before.

**What to do.** Drop the table with the package's own drop route on the serving API, which the message names and which checks whether the package still serves the table. When the package or its environment is gone, repeat the admin call with `ownedBy` set to the mark from the message, whole and URL-encoded. The mark is read and the table dropped in one transaction, so a table built again since then is kept and the call answers 409 with the mark it carries. A write of a table with no mark that keeps committing during the drop answers `409 LOAD_CONFLICT`: retry.

An older server ignores `ownedBy` and drops the table.
