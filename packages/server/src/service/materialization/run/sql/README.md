# sql

## Purpose

The SQL half of a Malloy dialect's port. Each dialect has one row of pure
functions from SQL text to SQL text: how it writes a literal, probes a
relation, marks and swaps a table, reads its catalog (column types,
collations, stats, relation kind) and bounds a watermark.

It is keyed by Malloy's `dialectName`, like the capability row in
[`../../domain/dialect.ts`](../../domain/dialect.ts), and not by connection
type, which is the key of `service/connections/types/`. It runs nothing:
[`../warehouse_sql.ts`](../warehouse_sql.ts) says what each statement is for
and runs it. Its place in the layering is
[server-domain.md §4.3](../../../../../../../docs/design/server-domain.md#43-layering).

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

One importer: [`../warehouse_sql.ts`](../warehouse_sql.ts), which re-exports
the helpers other `run/` files need.

| File                             | Exports                                                                                                                                                   |
| -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`index.ts`](./index.ts)         | `sqlOf(dialect)`: the row for a dialect, or `UNREGISTERED_SQL` for one the table does not name                                                            |
| [`port.ts`](./port.ts)           | `DialectSql`, the batch and read shapes, `UNREGISTERED_SQL`, `swapStatements` and the shared catalog helpers (`field`, `catalogNumber`, `catalogInstant`) |
| [`bigquery.ts`](./bigquery.ts)   | `BIGQUERY_COST_COLUMNS`                                                                                                                                   |
| [`duckdb.ts`](./duckdb.ts)       | `duckdbNameMatch`, `duckdbStorageEstimateRead`                                                                                                            |
| [`snowflake.ts`](./snowflake.ts) | `snowflakeScriptingBlock`, `snowflakeCostSQL`, `snowflakeSetQueryTagStatement`                                                                            |

## Domain model

**`DialectSql`** ([`port.ts`](./port.ts)) is one row's shape. Its members
fall into these groups:

- **Text:** `literal`, `escape`, `numberLiteral`, `dateLiteral`,
  `timestampLiteral`, `probeSelect`, `withStatementTimeout`,
  `driverStatements` (what the driver tries for a raw request).
- **Probes and marks:** `relationProbe`, `ownedTableProbe`, `tableComment`
  (the ownership mark a build writes), `relationKindRead`, `serverVersion`.
- **Catalog reads**, batched where the catalog allows:
  `nativeTypeCatalogRead`, `nativeTypeCatalogBatches` (a `CatalogBatch` says
  `ambiguous` when a name matched two tables), `collationCatalogBatches`,
  `defaultCollationRead`, `liveCollationReads`, `targetColumnsProbe`,
  `deltaColumnTypes`, `tableStatsRead`.
- **Build:** transaction keywords, `transactionalSwap` (a staging table onto
  its physical name, with its rollback), and `passesUnless` (a per-row guard
  that fails the statement).
- **Watermarks:** `watermarkText`, `numberText`, `nonFiniteWatermark`,
  `bytewiseWatermark`.

## Architecture

`UNREGISTERED_SQL` is the row for a dialect no entry names. Every other row
spreads it and overrides only where the dialect differs. A row's methods read
`this`, so a statement that writes a literal writes its own dialect's.

The table in [`index.ts`](./index.ts) is total over `DialectName`, so a new
Malloy dialect does not compile without a row. Trino and Presto share a
family base in [`trino.ts`](./trino.ts); Presto overrides the ownership
probe, as it reads no table comment. Every statement each row produces is
pinned per dialect in
[`../dialect_statements.golden.json`](../dialect_statements.golden.json).

| File                               | Row                                                                                   |
| ---------------------------------- | ------------------------------------------------------------------------------------- |
| [`duckdb.ts`](./duckdb.ts)         | DuckDB (and DuckLake through DuckDB): catalog reads, attached catalogs, collations    |
| [`postgres.ts`](./postgres.ts)     | Postgres: catalog reads, collations, comments, swap                                   |
| [`bigquery.ts`](./bigquery.ts)     | BigQuery (`standardsql`): dataset INFORMATION_SCHEMA reads, description marks, guards |
| [`snowflake.ts`](./snowflake.ts)   | Snowflake                                                                             |
| [`sqlserver.ts`](./sqlserver.ts)   | SQL Server                                                                            |
| [`mysql.ts`](./mysql.ts)           | MySQL                                                                                 |
| [`databricks.ts`](./databricks.ts) | Databricks                                                                            |
| [`trino.ts`](./trino.ts)           | Trino and Presto                                                                      |

Pure: no I/O, logger, connection, state or lock.

- **Imports:** `core/quoting.ts` (identifiers, `TablePath`);
  `../../domain/` (`dialect.ts`, `collation.ts`, `sql_literal.ts`);
  `connections/types/types.ts` (`RelationKind`), and, in `duckdb.ts`,
  `connections/types/duckdb.ts` and `connections/types/motherduck.ts`.
- **Imported by:** `../warehouse_sql.ts` alone.

## Where to start reading

1. [`port.ts`](./port.ts)
2. [`index.ts`](./index.ts)
3. [`postgres.ts`](./postgres.ts)
4. [`../warehouse_sql.ts`](../warehouse_sql.ts)
