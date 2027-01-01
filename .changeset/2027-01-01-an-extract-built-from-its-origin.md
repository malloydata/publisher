---
"@malloy-publisher/server": patch
---

An extract is built from its origin where a stored table does not hold what it reads

**[fix] An extract over a `#(materialize)` source is built from the origin where the source's table does not give a field as the extract's query reads it live.** That is the case for a number of an `inline=` join on Postgres that is a `bigint`, a `numeric` with decimals, a `real` or of a domain, and, in a filter or a `where:`, on Snowflake and MySQL too, and on every database for a stored field that reads a name which an extension declares again. Before, such a copy could hold a wrong number, or rows that a filter or a `where:` of the extract leaves out. It is served until the extract is built again. Its build now reads the origin, also where the source says `freshness.fallback="refuse"`, so it can take longer and cost more. In every other case an extract is still built over the stored table, or its build fails.

On Postgres, a column of such a copy can change its type in the target, for example from `DOUBLE` to `DECIMAL(10,2)`, `INTEGER` or `BIGINT`. Malloy reads each as a `number`. **What to do:** build these extracts again after the upgrade. A standalone server builds each extract at its next run; a host has to instruct a new generation of each. If another tool reads the target, check that it takes the new column types. If a tool needs the old type, cast the column in that tool's query.
