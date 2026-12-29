# Bytes: before a query runs, and after

Every byte count the simulation uses says where it came from: `reported` (the query said so when it ran) or `dry_run` (BigQuery's estimate before it ran). An unknown count stays unknown, never 0.

## Bytes before a query runs: a dry run

A query that ran reports the bytes it scanned (`queryCostBytes`). For one that
did not, or a build that has not run, `simulate --dry-run-bytes` asks BigQuery. For each workload query and
each candidate table's build, Publisher compiles the Malloy to SQL (nothing
runs) and `bq query --dry_run` returns the bytes it would scan. A dry run
reads no data and is free.

- `bytes_basis` on each prediction and build says where its number came
  from. A reported number always wins; a dry run fills only an unknown one.
  A prediction's bytes are 0 only when known: `lake` (a lake table answers
  it) or `fails` (it never runs). An unknown is null with basis `unknown`.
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

## Bytes the replays themselves read

Each replay row keeps `replay_bytes`: every call's bytes, the untimed warm-up's too. `R end` adds them over the run's replays and prints the sum. It is what measuring cost, so no option's cost holds it.

## Checking reported bytes against BigQuery's job log

`simulate --check <sim> --against <replay> --reconcile-jobs` also compares the bytes the replay's calls reported with BigQuery's own job log. It is optional and read-only.

1. It reads `region-<region>.INFORMATION_SCHEMA.JOBS` (`--bq-region`, default `us`) for the replay's jobs.
2. It ties each job to the call that ran it, and says how (`matched_by`):
   - `query_id`: Publisher labels each BigQuery job with the call's `queryCorrelationId` as `query_id`, and the replay keeps each call's id.
   - `tables_and_time`, when no call matched by label (through a proxy the host relabels each job): a job read exactly the tables in the query's compiled SQL (`referenced_tables`) and started during the call (`call_log`).
3. It reports how many calls matched each way, and the reported bytes against what the log says was processed and billed, as a percentage difference. Billed bytes include BigQuery's minimum a query.

Nothing is guessed: an ambiguous job or query stays unmatched, with the reason, and every unmatched job in the window is listed. A call no job matched counts as unmatched, never as 0 bytes.

Reading the job log is a real query, billed at its minimum. Without direct BigQuery access (the `bq` command, a `bigquery` connection, a project), it skips and says why. Through a proxy, `--bq-project` reads the job log from that project directly.
