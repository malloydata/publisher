---
"@malloy-publisher/server": patch
---

A package load reads a connection's table schemas four at a time

**[perf] The schema fetch of a package load overlaps its table reads instead of awaiting them one by one.** Malloy's default `fetchSchemaForTables` reads a request's tables in sequence, so a model over N tables on a remote warehouse paid N round trips in a row. The main thread now reads up to four tables of one request at once, per connection, and returns the same result: each table's schema or error under its own key, in the order requested, one failing table not failing the others. A connection that implements its own batched `fetchSchemaForTables` keeps that single call, and so does DuckDB, which is in-process and serializes its reads. **What to do:** nothing.
