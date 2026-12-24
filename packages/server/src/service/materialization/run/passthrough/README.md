# passthrough

## Purpose

Each passthrough source type's engine-specific part in an extract build. An
extract whose origin is BigQuery, Snowflake, Postgres or MySQL is built on a
transient, build-scoped DuckDB session. That session reads the origin through
DuckDB's native passthrough (`bigquery_query`, `snowflake_query`,
`postgres_query`, `mysql_query`), so the warehouse computes the rows, and
writes them once into a generation in the destination's DuckLake catalog.

What happens around the read is here: labelling it, costing it, cancelling
it, and keeping its values exact. The credentials and the passthrough call
itself belong to the connection type (`service/connections/types/`). The
build session that runs the read is
[`../materialization_build_session.ts`](../materialization_build_session.ts).
SQL text that differs by dialect belongs in [`../sql/`](../sql/README.md),
reached through [`../warehouse_sql.ts`](../warehouse_sql.ts).

The contract is
[`docs/extracts.md`, "Building a generation"](../../../../../../../docs/extracts.md#building-a-generation).

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

These files are read by [`../passthrough_build.ts`](../passthrough_build.ts)
alone, which assembles them into `PASSTHROUGH_BUILDS`. Its
`passthroughBuildOf` is called by the build session.

| File                             | Exports used by the port                                                                                             |
| -------------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| [`bigquery.ts`](./bigquery.ts)   | `prepareBigQueryRead`, `splitBigQueryRead`, `trackBigQueryBuildJobs`, `BigQueryBuildJobs`, `bigQueryQueryLabelValue` |
| [`snowflake.ts`](./snowflake.ts) | `tagSnowflakeSession`, `snowflakeReadCostAfterBuild`, `clearSnowflakeSessionTag`, the session-parity and check SQL   |
| [`postgres.ts`](./postgres.ts)   | `recastPostgresNumerics`, `numericStorageFor`                                                                        |

## Domain model

**`PassthroughBuild`** (in `../passthrough_build.ts`) is the port. It is
keyed by the source connection's configured type (`FederatedSourceType`),
never by Malloy's dialect. `PASSTHROUGH_BUILDS` is total over that type, so a
new passthrough type does not compile until it has an entry. Its members:

- `prepareRead` (required): the SQL the CTAS reads and, where the engine can,
  a label.
- `splitRead`: the labelled read issued in its own shape.
- `beforeRead` / `release`: session setup before the read, and undo before
  the session is released.
- `readCost`: what the read cost, asked while the session still holds the
  credentials.
- `trackJobs`: track the warehouse jobs the reads start, and cancel them on
  abort.
- `recastColumns` and `keepsWarehouseTypes`: keep exact a column the
  passthrough would read inexactly.

| Type      | Its part                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| --------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| BigQuery  | Each read is marked with the build session's comment. A cancel lists the service account's running jobs and cancels the marked ones, best-effort and bounded, because DuckDB's interrupt stops only its own wait while BigQuery runs and bills the job. A labelled read goes through the split (`bigquery_execute` sets `@@query_label`, `bigquery_scan` reads the result). Its cost is read from the job record. A lost billed read fails the build (`billed_read_lost`). |
| Snowflake | DuckDB reuses one session across `snowflake_query()` calls. It is aligned with Malloy's live session settings and checked, set to abort a statement whose client goes away (`ABORT_DETACHED_QUERY`, best-effort), tagged with the build's query metadata, its cost read back from session history, and the tag cleared before release.                                                                                                                                     |
| Postgres  | DuckDB reads an unconstrained `numeric` (and any `p > 38`) as DOUBLE. Those columns are found by a probe Postgres plans but does not run, read as exact text, staged, and stored as the `DECIMAL(38, s)` that holds every value, or kept as text when none does (logged `extract_numeric_kept_as_text`). A `bytea` or `interval` keeps its warehouse type.                                                                                                                 |
| MySQL     | No file of its own. Its entry in `PASSTHROUGH_BUILDS` reads as written.                                                                                                                                                                                                                                                                                                                                                                                                    |

## Architecture

The build session calls `passthroughBuildOf(type)` and never branches on a
source type itself. These files hold no state beyond the per-build job
tracker (`BigQueryBuildJobs`) and take no lock; the run that called the
build holds its locks (see
[server-domain.md §1.6](../../../../../../../docs/design/server-domain.md#16-the-run-aggregate-and-the-host-contract)).
Every effect is SQL on the build session or BigQuery's job API, plus logs and
telemetry through `../run_telemetry.ts`.

- **Imports:** `../warehouse_sql.ts`, `../build_read_cost.ts`,
  `../run_telemetry.ts`, `../billed_read_error.ts`; `../../domain/dialect.ts`
  and `../../subselect.ts` (Postgres); `service/duckdb/duckdb_session_setup.ts`,
  `core/bounded_sql.ts`, `core/quoting.ts`, `connections/query_metadata.ts`;
  `logger`, `error_code`; `@google-cloud/bigquery` (the job lister).
- **Imported by:** `../passthrough_build.ts` alone.

Adding a passthrough type to `FederatedSourceType` makes `PASSTHROUGH_BUILDS`
fail to compile until it carries its part.

## Where to start reading

1. [`../passthrough_build.ts`](../passthrough_build.ts)
2. [`bigquery.ts`](./bigquery.ts)
3. [`postgres.ts`](./postgres.ts)
4. [`snowflake.ts`](./snowflake.ts)
