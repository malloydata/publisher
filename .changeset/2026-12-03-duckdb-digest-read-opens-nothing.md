---
"@malloy-publisher/server": patch
---

Reading a DuckDB connection's digest no longer opens its database file

**[fix] A plain DuckDB or MotherDuck connection's digest, which a load, a bind or a build reads to tell which connections may share one, is now spelled from the connection's options instead of from a connection built to read it (pre-existing, from #2203).** Building one opens its database file, and that open, outside the scope of the package that uses the file, made the package's own open of it a refused second open: the package failed to load with `DuckDB database file … is already open for another environment, package or connection`. A MotherDuck connection was also logged in just to read its digest. The digest is unchanged.
