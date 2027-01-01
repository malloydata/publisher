---
"@malloy-publisher/server": patch
---

A reload no longer drops the tables that a package's own in-memory DuckDB holds

A `#(materialize)` source on a package's own `duckdb` connection stores its table in a DuckDB database in memory. From 0.31.0, if you reloaded the package, or saved a file of it in watch mode, and then asked it nothing for 30 seconds, that database closed and its tables were gone. The source then answered live until its table was built again, or failed with `Table with name … does not exist` where its `freshness.fallback` is `refuse`. The reloaded package now keeps the database, and its tables with it.

Build again after a restart of the server, after the package is unloaded or deleted and added again, after a version is archived and brought back, and after a reload that finds a file or folder added or removed at the package's top level: each starts an empty database.
