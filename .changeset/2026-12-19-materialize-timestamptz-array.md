---
"@malloy-publisher/server": patch
---

A query-shaped `#(materialize)` table stores and serves a `TIMESTAMPTZ[]` column

A zoned-timestamp list (or a struct holding a zoned timestamp) was left out of a `#(materialize)` table's binding, so a query reading it answered live, and a table whose only columns were zoned bound nothing. The binding now takes each captured column that holds a zoned timestamp at any depth, and the path report names a table the served copy declined for a left-out column (`served_copy_column_left_out`).
