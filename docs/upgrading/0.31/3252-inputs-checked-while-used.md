---
section: clients
breaking: yes
situation: A query on a published version whose tables have not been checked since the version loaded or its connection was edited
before: the version was checked after each load, and a query was answered by the last verdict meanwhile
after: on DuckDB and Postgres the first query on a table waits for its check, for at most 5 seconds; if the check does not end in that time, it answers 503 `INPUT_CHECK_PENDING` with `Retry-After: 5`. Where the check could not reach the database, a query can answer the same 503 until a check succeeds, where it answered 502 `CONNECTION_FAILED`. When a server started while a database was down, it can take up to a minute after the database is back until it reads that database's stored tables again; until then a source with a stored table is answered live, or refused where it declares `freshness.fallback="refuse"`, and one that waits for its check answers the 503. It holds its query slot while it waits, where the wait for a first check on a new DuckDB release held none before, so a database that answers slowly can bring a server to `query.maxConcurrent` sooner. Later queries wait for a check when the last one is over an hour old, and when the last one found the table changed or could not read it, then once a minute at most. On any database, a query also waits for the first check of a table whose contract an earlier release captured with DuckDB 1.x
action: retry a 503 after its `Retry-After`, as for any other 503. Where many queries reach a slow database at once, raise `query.maxConcurrent`
---
