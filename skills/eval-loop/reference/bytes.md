# Bytes: before a query runs, and after

Every byte count the simulation uses says where it came from: `reported` (the query said so when it ran) or `dry_run` (BigQuery's estimate before it ran). An unknown count stays unknown, never 0.

## Bytes before a query runs: a dry run

A query that ran reports the bytes it scanned (`queryCostBytes`). One that
did not report them, or a build that has not run, has no number. A null is
unknown, never 0: an older host behind a proxy reports none.

`simulate --dry-run-bytes` asks BigQuery instead. For each workload query and
each candidate table's build, Publisher compiles the Malloy to SQL (nothing
runs) and `bq query --dry_run` returns the bytes it would scan. A dry run
reads no data and is free.

- Each number keeps where it came from (`bytes_basis` on each prediction and
  build): `reported` when the query ran, `dry_run`, a table's size, or a
  guess for a build. A reported number always wins; a dry run fills only an
  unknown one. A prediction's bytes are 0 only when that is known: `lake`
  (a table in the lake answers it, so it scans no warehouse bytes) or
  `fails` (the option leaves it with no answer, so it never runs). An
  unknown is null with basis `unknown`.
- A build's bytes, best first: a real build's (a check measured it), the dry
  run of its own query, the server's `buildCost` fact, `source_bytes`, the
  largest query on the source. A dry run of the build's query reads only the
  columns it selects, so it is the best number before a build.
- Where a query has both, the report compares them: the dry run's bytes over
  the reported bytes, as a median and a range.
- It needs direct BigQuery access: a `bigquery` connection on the
  environment, a project to bill the dry run to (the connection's, or
  `--bq-project`), and the `bq` command. Through a proxy it skips, and the
  report says why, unless `--bq-project` names a project. Then `bq` sends
  each dry run to that project directly, not through the proxy; the SQL
  still comes from the local Publisher's compile. When it skips, unknown
  bytes stay unknown.

## Checking reported bytes against BigQuery's job log

`simulate --check <sim> --against <replay> --reconcile-jobs` also compares the bytes the replay's calls reported with BigQuery's own job log. It is optional and read-only.

1. It reads `region-<region>.INFORMATION_SCHEMA.JOBS` (`--bq-region`, default `us`) for the replay's jobs.
2. It ties each job to the call that ran it, and says how (`matched_by`):
   - `query_id`: Publisher labels each BigQuery job with the call's `queryCorrelationId` as `query_id`, and the replay keeps each call's id.
   - `tables_and_time`, for a query none of whose calls matched by label. Through a proxy, the host labels each job itself, with its own `query_id`, and drops ours. Then a job is tied to a call when it read exactly the tables in the query's compiled SQL (its `referenced_tables`) and started during the call. The replay keeps each call's start and end (`call_log`) and each source count's (`source_rows_calls` in the summary). A replay from before those were kept has only the run's window: a query is then matched only when exactly one job a call read its tables, taken in order, the warm-up first.
3. It reports how many calls matched each way, and the reported bytes against what the log says was processed and billed, as a percentage difference. Billed bytes include BigQuery's minimum a query.

Nothing is guessed. A job two replayed queries could have run stays unmatched, and so do those queries, with the reason. A query whose tables are unknown (its compile was refused) is unmatched, and a job during one of its calls is not given to a neighbour. Every job in the window that matched no call is listed, with why. A call no job matched is counted as unmatched, never as 0 bytes, and with no query compared the totals are unknown, not 0.

Reading the job log is a real query, billed at its minimum. Without direct BigQuery access (the `bq` command, a `bigquery` connection, a project), it skips and says why. Through a proxy, `--bq-project` reads the job log from that project directly.
