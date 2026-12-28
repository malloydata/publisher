---
"@malloy-publisher/server": patch
---

A query's path names a table that the package refused to build

When the package refuses to build a source, rollup, view or named query before its table has an address, and a query on it is answered live, `considered` now holds an entry for it: `skipped`, with `reason` `NOT_SERVED` and `code` `refused`. The entry has no `tableId`, which is now optional there, in the access record too. MCP's `firstSkip` says the same. Before, the report named no table at all. No answer changes.
