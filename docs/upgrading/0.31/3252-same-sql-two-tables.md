---
section: clients
breaking: yes
situation: Two stored sources with the same SQL, for which the bound manifest names different tables, or a table for one while the other, with `freshness.fallback="refuse"`, has none
before: a query that could have read one source's table for the other was refused with 409 `SOURCE_REFUSED`, finding `load-table-key-conflict`
after: each source reads its own table, so the query is answered, and `load-table-key-conflict` is never sent. A query that needs the source without a table is refused with `load-table-unbuilt`
action: remove a branch on `load-table-key-conflict`. A host need no longer send one table for both sources
---
