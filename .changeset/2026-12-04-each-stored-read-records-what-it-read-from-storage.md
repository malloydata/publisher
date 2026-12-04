---
"@malloy-publisher/server": patch
---

Each stored read records what it read from storage

**[feature] A query answered by a storage destination now carries `storageRead` in its access record.** It says how many HTTP requests the query made and how many bytes they fetched, how many Parquet row groups and files it read, how long it waited for a DuckDB session of the destination, whether it fetched anything over the network (`coldRead`), and how many bytes the destination's DuckDB instance spilled to its temp files while it ran (`instanceSpillBytes`: every query on the instance, not this one alone). A field that cannot be measured is `null` and named in `notMeasured`, never 0. Peak memory and file-cache hits are not reported: DuckDB 1.5 gives neither. See [docs/access-record.md](docs/access-record.md#storageread).

**[feature] A `storage=` build's `materialization.build.finished` now carries `storedTable`:** the table's live Parquet `files`, their `bytes` and their `rowGroups`, so a query's `rowGroupsRead` can be read against how many there were.

Both are on by default. `duckdb.storageReadStats` (`PUBLISHER_DUCKDB_STORAGE_READ_STATS`, `--no-duckdb-storage-read-stats`) turns them off. The measurement uses DuckDB's own log on each destination's instance and costs 5 to 12 ms per stored query to read back, plus 2 to 8 ms to empty the log when the query is the destination's only read, both after the response: the next query on that session waits for them, the caller does not, and the access record is written once they are done; the build facts cost one read-only session per `storage=` build.
