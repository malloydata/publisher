---
"@malloy-publisher/server": patch
---

Each extract read records what it read from storage

**[feature] A query an extract answers now carries `storageRead` in its access record.** It says how many HTTP requests the query made, how many bytes they fetched, and how many Parquet row groups and files it read. `bytesFetched` is `null`, never 0, when a response gave no length. A query with no block says why in `storageReadUnavailable`: `not_logged`, `no_session_hold`, `log_read_failed`, `log_emptied`, `clock_stepped` or `timed_out`. Peak memory, file-cache hits and spill are not reported: DuckDB 1.5 does not give them per query. See [docs/access-record.md](docs/access-record.md#storageread).

**[feature] An extract's `materialization.build.finished` now carries `storedTable`:** its table's live Parquet `files`, and their `bytes`, counting data and delete files as the table stats route does. It is one catalog query on the build's own session.

`storageRead` is on by default; `duckdb.storageReadStats` (`PUBLISHER_DUCKDB_STORAGE_READ_STATS`, `--no-duckdb-storage-read-stats`) turns it off. It uses DuckDB's own log on each storage destination's instance. Measured over a 366-row-group Parquet file: reading a query's rows back and emptying the log took 2.6 to 4.1 ms after the response, which the next query on that session waits for and the caller does not. A full scan showed no difference within noise. A selective query was about 2.5 ms slower, because DuckDB logs every row group a scan considers, skipped ones included. The access record's log line waits at most 2 seconds for the read; its trace attributes are set at the response. A graceful shutdown writes every record still waiting for its read before it closes the logger, so a query answered just before SIGTERM keeps its record.
