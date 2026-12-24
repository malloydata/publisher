---
"@malloy-publisher/server": patch
---

Deleting a package no longer drops a table the package never built

- A run records the tables it will write before it checks who holds each one. When a `name=` was already taken by a table with no Publisher mark (one made by hand, say), the run refused the source and left the table alone, but deleting the package later, or its last version, dropped that table. The same happened when a run was stopped before it reached the source, or its build failed before it wrote the table.
- The delete now keeps a table with no mark that no run of the package wrote. A table a run did build is still dropped, unless its build failed after putting the table in place and left no mark on it. Runs recorded since 0.28.0 are covered.
- `drop-materialized-table` with the `materializationId` of such a run answers 409 `TABLE_OWNERSHIP_UNVERIFIED` where it dropped the table.
