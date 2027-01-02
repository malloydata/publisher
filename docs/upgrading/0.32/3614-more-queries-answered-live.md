---
section: authors
breaking: no
situation: (0.32.8) A query over a source with a stored table that reads a number of an `inline=` join which the table does not give back exactly, or a stored field over a name that an extension or the query declares again
before: the stored table answers it, and the answer can hold a wrong value, or rows that a filter, a `where:` or an access rule leaves out
after: it is answered live, also where the source says `freshness.fallback="refuse"`. For a joined number that is so in a condition (a filter, a `where:` or an access rule) on Postgres, Snowflake and MySQL, and in every other use on Postgres, where the column is not of one of the types that [compare exactly](../../materialization.md): a `bigint`, a `numeric` with decimals, a `real` or a domain is not. For a name that is declared again it is so on every database. No table is built again. A stored table on top of a source with such a field has a row of its own, and so has an `#(extract)` that reads such a number or field
action: nothing in the package has to change. Build each `#(extract)` that reads such a number or field again right after the upgrade, as its own row says: until then its old copy is served. Expect these queries to take as long as they would without the table, and the load of them on the warehouse
check: After the upgrade, look in the path reports of your queries for `MISSING_FIELD`, `ROW_LEVEL_GATE` and `COMPARISON_SEMANTICS`, and check that the warehouse has room for the queries that are answered live.
---
