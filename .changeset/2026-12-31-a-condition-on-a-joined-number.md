---
"@malloy-publisher/server": patch
---

A condition on a joined number is answered from a stored table only where its type is exact

**[fix] On Postgres, Snowflake and MySQL, an access rule, a `where:` or a query's filter on a number of an `inline=` join is answered live unless the column is an integer of 32 bits or fewer, an 8-byte float, or a whole number declared with a precision of 15 or less.** On a `bigint`, a `numeric` with decimals, a `real` or a column of a Postgres domain the query is answered live, and the path report says `ROW_LEVEL_GATE` or `COMPARISON_SEMANTICS`. No table is built again. A source with `freshness.fallback="refuse"` answers such a query live too. **What to do:** nothing for right answers. To answer such a condition from the table, declare the number as a dimension of the source itself (`dimension: tenant is accounts.tenant_id`), compare that, and build again.
