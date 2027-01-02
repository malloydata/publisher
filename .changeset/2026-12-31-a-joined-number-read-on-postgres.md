---
"@malloy-publisher/server": patch
---

On Postgres, a query that reads a joined `bigint`, `numeric` or `real` is answered live

**[fix] On Postgres, a query that reads a number of an `inline=` join is answered live where the column is a `bigint`, a `numeric` with decimals or of more than 15 digits, a `real`, or of a domain.** That holds for an amount such as `numeric(10,2)` too, shown or summed, and such a query is slower, as it no longer reads the table. The same holds for a rollup whose grain is such a number, and for a join that fans out. The path report says `MISSING_FIELD`. Every other query still reads the table, and no table is built again. A source with `freshness.fallback="refuse"` answers such a query live too. **What to do:** nothing in the package has to change. Coming from 0.32.7 or earlier: such a value or total from the table could differ from live, which 0.32.8 already fixes. Build each `#(extract)` that reads such a number again right after the upgrade, since its old copy is served until then, as the note on extracts built from their origin says. To read the number from the table, declare it as a dimension of the source itself (`dimension: tenant is accounts.tenant_id`) and build again. For a join that fans out, a dimension does not help: give the joined source the column as `double precision`.
