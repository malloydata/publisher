# `materialization/run/passthrough/`

Each **passthrough source type's** engine-specific part in an extract build.
An extract whose origin is BigQuery, Snowflake, Postgres or MySQL is built on
a transient, build-scoped DuckDB session. That session reads the origin through
DuckDB's native passthrough (`bigquery_query`, `snowflake_query`,
`postgres_query`, `mysql_query`), so the warehouse computes the rows, and writes
them once into a generation in the destination's DuckLake catalog. The
credentials and the passthrough call itself are the connection type's
(`service/connections/types/`, `passthrough`). What happens around the read is here:
labelling it, costing it, cancelling it, and keeping its values exact. See
[`../README.md`](../README.md) for the run layer and
[`docs/extracts.md`, "Building a generation"](../../../../../../../docs/extracts.md#building-a-generation)
for the contract. In
[server-domain.md §1.6](../../../../../../../docs/design/server-domain.md#16-the-run-aggregate-and-the-host-contract)
this is inside one run's build, under the run aggregate's guarantees.

## The model

**`PassthroughBuild`** (`../passthrough_build.ts`) is the port. It is keyed by
the source connection's **configured type** (`FederatedSourceType`), never by
Malloy's dialect. `PASSTHROUGH_BUILDS` is total over that type, so a new
passthrough type does not compile until it has an entry. Its optional members are:

- `prepareRead` (required): the SQL the CTAS reads and, where the engine can, a label;
- `splitRead`: the labelled read issued in its own shape;
- `beforeRead` / `release`: session setup before the read and undo before the
  session is released;
- `readCost`: what the read cost, asked while the session still holds the
  credentials;
- `trackJobs`: track the warehouse jobs the reads start and cancel them on abort;
- `recastColumns` and `keepsWarehouseTypes`: keep exact a column the passthrough
  would read inexactly.

The build session (`../materialization_build_session.ts`) is the only caller
(`passthroughBuildOf`). It never branches on a source type itself.

| Type      | Its part                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |
| --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| BigQuery  | Each read marked with the build session's comment. A cancel lists the service account's running jobs and cancels the marked ones, best-effort and bounded, because DuckDB's interrupt stops only its own wait while BigQuery runs and bills the job. A read with query metadata is labelled through the split (`bigquery_execute` sets `@@query_label`, `bigquery_scan` reads the result) after a probe that job records can be listed. Its cost is read from the same job record. A lost billed read fails the build (`billed_read_lost`) |
| Snowflake | DuckDB reuses one session across `snowflake_query()` calls. It is aligned with Malloy's live session settings and checked, set to abort a statement whose client goes away (`ABORT_DETACHED_QUERY`, best-effort), tagged with the build's query metadata (rendered as the Malloy connector renders it), its cost read back from session history, and the tag cleared before release                                                                                                                                                        |
| Postgres  | DuckDB reads an unconstrained `numeric` (and any `p > 38`) as DOUBLE. Those columns are found by a probe Postgres plans but does not run, read as Postgres's exact text, staged, and stored as the `DECIMAL(38, s)` that holds every value, or kept as text when none does (logged `extract_numeric_kept_as_text`). A `bytea` or `interval` keeps its warehouse type                                                                                                                                                                       |
| MySQL     | No module of its own. Its entry in `PASSTHROUGH_BUILDS` reads as written                                                                                                                                                                                                                                                                                                                                                                                                                                                                   |

These modules hold no state of their own beyond the per-build job tracker
(`BigQueryBuildJobs`). They take no lock. The run that called the build holds
its locks. Every effect is SQL on the build session or the warehouse's job API,
plus logs and attribution-skipped counts.

## Map

| File           | Holds                                                                                                                     |
| -------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `bigquery.ts`  | Read marking, the job lister and cancel (`BigQueryBuildJobs`), the label grammar, the split read and its cost             |
| `snowflake.ts` | The session-parity and check SQL, the query-tag value and statements, the read cost after the build, the tag clear        |
| `postgres.ts`  | The numeric probe, exact-text read, staging and recast (`recastPostgresNumerics`), the storage rule (`numericStorageFor`) |

## Seams

- **Depends on:** `../warehouse_sql.ts` (the tag and cost statements),
  `../build_read_cost.ts`, `../run_telemetry.ts`, `../billed_read_error.ts`;
  `materialization/domain/dialect.ts` and `materialization/subselect.ts`
  (Postgres); `service/duckdb/duckdb_session_setup.ts`, `bounded_sql.ts`,
  `quoting.ts`, `query_metadata.ts`; `logger`, `error_code`.
- **Depended on by:** `../passthrough_build.ts` alone.
- **Rule:** keyed by connection type, as `service/connections/types/` and
  `domain/source_connection_type.ts`'s `PASSTHROUGH_SOURCE_TYPES` are. Adding a
  type there makes this table and the dialect registry fail to compile until each
  carries its part. SQL text that differs by dialect belongs in
  `service/materialization/run/sql/`, reached through `warehouse_sql.ts`.
