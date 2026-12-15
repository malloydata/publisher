<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Upgrading to 0.26.0

This guide lists each behaviour change in 0.26.0 by who has to act. It is filled in as the changes
merge.

## 2. API clients and hosts

| Route                                                                                                                                                                             | 0.25.x                                                               | 0.26.0                                                                                                                                                                                                                                      | What to do                                                                                                                                                                |
| --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `DELETE …/storageDestinations/{destinationName}/materializedTables/{tableName}` (`drop-storage-materialized-table`), retried for a table only a failed run's recorded writes name | 404 `TABLE_NOT_FOUND`                                                | 204 once the table is gone (read on a read-only session with a deadline). A table still there, or one whose state cannot be read, still answers 404 `TABLE_NOT_FOUND` and is not dropped; a table no run record names answers 404 as before | A client that treated 404 as "already gone" on a retry gets 204 now; treat both as done. Dropping a failed run's table that is still there needs a committed run's record |
| `DELETE …/connections/{connectionName}/materializedTables/{tableName}` (`drop-materialized-table`) and `drop-storage-materialized-table`                                          | Each route refused `TABLE_IN_USE` for a binding of its own kind only | Either route refuses `TABLE_IN_USE` while a loaded copy is bound to the table in either kind (a host manifest's database binding or an extract's storage-destination binding)                                                               | Nothing, unless a drop relied on the other kind's binding being ignored: unbind first                                                                                     |
