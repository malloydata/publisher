---
"@malloy-publisher/server": patch
---

A condition on a joined number is answered from a stored table only where its type is exact

**[fix] On Postgres, Snowflake and MySQL, a condition (a filter, a `where:` or an access rule) on a number of an `inline=` join is answered live unless the column is an integer of 32 bits or fewer, an 8-byte float, or a whole number declared with a precision of 15 or less.** On a `bigint`, a `numeric` with decimals, a `real` or a column of a Postgres domain the query is answered live, and the path report says `ROW_LEVEL_GATE` or `COMPARISON_SEMANTICS`. No table is built again. A source with `freshness.fallback="refuse"` answers such a query live too. **What to do:** upgrade if an access rule or a filter of yours reads such a number. Before, an answer from the table could hold rows that the condition leaves out. Nothing in the package has to change. An `#(extract)` with such a condition keeps serving its old copy until it is built again: **build it again right after the upgrade**, as the note on extracts built from their origin says. Such a query takes as long as it would without the table.
