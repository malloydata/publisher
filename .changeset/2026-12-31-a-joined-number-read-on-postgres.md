---
"@malloy-publisher/server": patch
---

On Postgres, a query that reads a joined `bigint`, `numeric` or `real` is answered live

**[fix] On Postgres, a query that reads a number of an `inline=` join is answered live where the column is a `bigint`, a `numeric` with decimals or of more than 15 digits, a `real`, or of a domain.** That holds for an amount such as `numeric(10,2)` too, shown or summed, and such a query is slower, as it no longer reads the table. The same holds for a rollup whose grain is such a number, and for a join that fans out. The path report says `MISSING_FIELD`. This changes no other query, and no table is built again. A source with `freshness.fallback="refuse"` answers such a query live too. On Snowflake and MySQL, such a number that is only shown, grouped or summed is still read from the table, and may not be exact above 15 digits. Before, on Postgres, such a value or total from the table could differ from live. **What to do:** upgrade; nothing in the package has to change. An `#(extract)` that reads such a number keeps serving its old copy until it is built again: **build it again right after the upgrade**, as the note on extracts built from their origin says. A `double precision` column is read from the table, but it is not exact above 15 digits.
