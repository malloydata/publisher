---
"@malloy-publisher/server": patch
---

An extract's `__head` table can be dropped once no generation is left

`DELETE /environments/{environmentName}/packages/{packageName}/storageDestinations/{destinationName}/materializedTables/{tableName}` now drops an extract's `<address>__head` table when no generation table of that address is left in the destination, and answers `409 TABLE_IN_USE` while one is. It used to answer `404 TABLE_NOT_FOUND`, so nothing on a serving process removed the table. The next build of the address makes it again.
