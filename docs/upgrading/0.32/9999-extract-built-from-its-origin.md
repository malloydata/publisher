---
section: clients
breaking: no
situation: (0.32.8) An `#(extract)` whose query reads a stored table that does not give a field as the query reads it live: a number of an `inline=` join on Postgres that is a `bigint`, a `numeric` with decimals, a `real` or of a domain (and, in a filter or a `where:`, on Snowflake and MySQL too), or, on every database, a stored field over a name that an extension declares again
before: the extract is built over the stored table, and the copy can hold a wrong number, or rows that a filter or a `where:` of the extract leaves out. It is served until the extract is built again
after: the whole extract is built from its origin, also where the source says `freshness.fallback="refuse"`. Its manifest entry has no `extract.upstreams`, its `dataAsOf` is the start of its own build, and on Postgres a column can have another type in the target, such as `DECIMAL(10,2)` where it was `DOUBLE` ([targets](../../extracts.md#targets-and-running-them)). Every other extract over a stored table is built as before
action: a standalone server builds such an extract again at its next run, started by you or by the scheduler. A host that instructs its builds has to instruct a new generation of each, or the old copy stays and is served. The build reads the origin's rows, so allow for a longer build and for the load on the origin, and check that the connection's login can read them. If a tool needs the old type of a column, cast the column in that tool's query
check: Find the extracts that read a `#(materialize)` source with `inline=`, or one whose extension declares a name again, and the tools that read such an extract's target, and check that they take the new column types.
---
