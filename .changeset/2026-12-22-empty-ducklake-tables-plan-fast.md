---
"@malloy-publisher/server": patch
---

Queries over empty DuckLake tables no longer reread their statistics from the catalog

**[fix] A keyed load, a define or a copy that leaves a DuckLake table with no row now also leaves its statistics in the catalog (pre-existing).** DuckLake writes a table's statistics with its first rows, and on DuckDB 1.5 it does not remember that a table has none: planning a query read them from the catalog again for every use of the table. One query over about 50 uses of empty tables made 2,104 catalog reads and now makes 150.

The write is followed by one more snapshot, by the same author with the message `statistics <schema>.<table>`. It inserts an all-NULL row and deletes it in one transaction, so no reader sees the row, and it writes no file and no entry in the table's change feed. If it fails, the load still succeeds and logs a warning.

**When you upgrade:** a table that is already empty is repaired by its next load, even one that changes nothing. A table with a `NOT NULL`, `VARIANT` or `GEOMETRY` column, and an extract built with no rows, are unchanged.
