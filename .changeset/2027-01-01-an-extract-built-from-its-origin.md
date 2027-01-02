---
"@malloy-publisher/server": patch
---

An extract is built from its origin where a stored table does not hold what it reads

**[fix] An extract over a `#(materialize)` source is built from the origin where the source's table does not give a field as the extract's query reads it live.** That is the case for a number of an `inline=` join on Postgres that is a `bigint`, a `numeric` with decimals or of more than 15 digits, a `real` or of a domain, and, in a filter or a `where:`, on Snowflake and MySQL too, and on every database for a stored field that reads a name which an extension declares again. Its build now reads the origin, also where the source says `freshness.fallback="refuse"`, so it can take longer and cost more. In every other case an extract is still built over the stored table, or its build fails.

On Postgres, a column of such a copy can change its type in the target, for example from `DOUBLE` to `DECIMAL(10,2)`, `INTEGER` or `BIGINT`. Malloy reads each as a `number`. **What to do:** coming from 0.32.7 or earlier, build these extracts again right after the upgrade. Their old copies can hold a wrong number, or rows that a filter or a `where:` of the extract leaves out, and are served until then; 0.32.8 already fixes the build. A standalone run of the whole package does that; a host instructs a new generation of each. An extract that reads one of them comes after it. If another tool reads the target, check that it takes the new column types.
