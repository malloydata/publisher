---
"@malloy-publisher/server": patch
---

A storage destination's DuckDB instance can have its own memory limit, thread count and cache validation

Three new settings apply only to the DuckDB instance each DuckLake storage destination serves stored reads on. Every other instance, one per loaded package included, keeps `PUBLISHER_DUCKDB_MEMORY_LIMIT` and `PUBLISHER_DUCKDB_THREADS`:

- `PUBLISHER_DUCKDB_DESTINATION_MEMORY_LIMIT` (`duckdb.destinationMemoryLimit`). Unset, the destination takes `PUBLISHER_DUCKDB_MEMORY_LIMIT` as before.
- `PUBLISHER_DUCKDB_DESTINATION_THREADS` (`duckdb.destinationThreads`). Unset, the destination keeps the pool it opened with.
- `PUBLISHER_DUCKDB_DESTINATION_CACHE_VALIDATION` (`duckdb.destinationCacheValidation`): `VALIDATE_ALL`, `VALIDATE_REMOTE` or `NO_VALIDATION`, DuckDB's `validate_external_file_cache`. Unset leaves DuckDB's default.

With none of them set, nothing changes. A stored read over a large table was slow every time, not only the first: under a small memory limit an aggregate spills and pushes the destination's cached Parquet ranges out of memory, so each read fetches every row group again. A larger limit for the destination alone keeps them cached, more threads put more range requests in flight on a first read, and `NO_VALIDATION` drops the per-file check a cached read otherwise makes. Measured with DuckDB 1.5.5 on a 45M-row file over HTTP at 100 ms a request: a repeat read went from 14.4–14.8 s at `768MB` and 4 threads to 0.27–0.32 s at `2GB`, 16 threads and `NO_VALIDATION`.

A `statement_usage` record of a statement on a destination with its own thread count reports that count in `threads`. A new gauge, `publisher_duckdb_instances{owner}`, counts the open DuckDB instances of the server's main thread by what owns them (`destination`, `environment`, `package`, `session`, `unscoped`), every owner reported and 0 when it has none, so the per-destination values can be budgeted: each is per destination per environment a worker serves, and every destination instance is in the main thread. Package sandboxes opened in package-load worker threads are not counted. If `@malloydata/db-duckdb`'s internals changed shape, a destination's instance cannot be told apart, and the server warns at startup that the destination settings are not applied. See [docs/configuration.md](docs/configuration.md).
