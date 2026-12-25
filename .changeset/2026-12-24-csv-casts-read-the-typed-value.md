---
"@malloy-publisher/server": patch
---

A cast of a CSV column answers as it did on DuckDB 1.5

DuckDB 2.0 moves a cast into its CSV reader, so the cast reads the file's text and not the column's value: `ts::date` failed on a timestamp column, and `d::string` on a date written `2024/01/02` kept that spelling. Publisher now runs DuckDB without that optimizer (`type_pushdown`). Only a MotherDuck connection that refuses the option keeps it, and the server log says so once. A connection whose `setupSQL` sets `disabled_optimizers` keeps its own list, with `type_pushdown` added.
