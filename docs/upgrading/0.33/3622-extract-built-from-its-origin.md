---
section: clients
breaking: no
situation: Coming from 0.32.7 or earlier: an `#(extract)` whose query reads a stored table that does not give a field as the query reads it live: a number of an `inline=` join on Postgres that is a `bigint`, a `numeric` with decimals or of more than 15 digits, a `real` or of a domain (and, in a filter or a `where:`, on Snowflake and MySQL too), or, on every database, a stored field over a name that an extension declares again, or a sum or an average of a field that reads an `inline=` join
before: up to 0.32.7 the extract is built over the stored table, and the copy can hold a wrong number, or rows that a filter or a `where:` of the extract leaves out. From 0.32.8 it is built from its origin
after: the whole extract is built from its origin, also where the source says `freshness.fallback="refuse"`. A copy that 0.32.7 or an earlier release built is served until the extract is built again. On Postgres a column can have another type in the target, such as `DECIMAL(10,2)` where it was `DOUBLE` ([targets](../../extracts.md#targets-and-running-them))
action: build these extracts again right after the upgrade, unless 0.32.8 has built them: on a standalone server start a run of the whole package, and under a host instruct a new generation of each. Build an extract that reads one of them after it. Check the run's failures, as the old copy can stay in use where a build fails. If you are not sure which extracts these are, build every extract once. The build reads the origin's rows, so allow for a longer build and for the load on the origin
check: Coming from 0.32.7 or earlier, find the extracts that read a `#(materialize)` source with `inline=`, or one whose extension declares a name again, to build them again right after the upgrade.
---
