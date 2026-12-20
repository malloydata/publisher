# Dialect SQL

The SQL half of a Malloy dialect's port. Each dialect has one row of pure
functions from SQL text to SQL text. The rows cover how the dialect writes a
literal, probes a relation, marks and swaps a table, reads its catalog (column
types, collations, stats, relation kind) and bounds a watermark. It is keyed by
Malloy's `dialectName`, like the capability row in
`materialization/domain/dialect.ts`, and **not** by connection type, which is
the parent registry's key ([`../README.md`](../../../connections/types/README.md)). It is part of the
connections and materialization layering that
[server-domain.md §4.3](../../../../../../../docs/design/server-domain.md#43-layering)
orders. There is no aggregate and no state here.

## The model

**`DialectSql`** (`port.ts`) is one row's shape. Its members fall into these groups:

- **Text:** `literal`, `escape`, `numberLiteral`, `dateLiteral`,
  `timestampLiteral` (a UTC instant when zoned), `probeSelect`,
  `withStatementTimeout`, `driverStatements` (what the driver tries for a raw
  request).
- **Probes and marks:** `relationProbe`, `ownedTableProbe`, `tableComment`
  (the ownership mark a build writes), `relationKindRead`, `serverVersion`.
- **Catalog reads**, batched where the catalog allows:
  `nativeTypeCatalogRead`, `nativeTypeCatalogBatches` (`CatalogBatch`, which
  says `ambiguous` when a name matched two tables), `collationCatalogBatches`,
  `defaultCollationRead`, `liveCollationReads` (judge how a statement's columns
  compare live), `targetColumnsProbe`, `deltaColumnTypes`, `tableStatsRead`
  (`catalog` or `counted`).
- **Build:** transaction keywords, `transactionalSwap` (a staging table onto its
  physical name, with its rollback), and `passesUnless` (a per-row guard that
  fails the statement).
- **Watermarks:** `watermarkText`, `numberText`, `nonFiniteWatermark`,
  `bytewiseWatermark`.

**`UNREGISTERED_SQL`** is the row a dialect no entry names gets. Every other
row spreads it and overrides only where the dialect differs, and a row's methods
read `this`, so a statement that writes a literal writes its own dialect's.
**`sqlOf(dialect)`** (`index.ts`) picks the row. The record is total over
`DialectName`, so a new Malloy dialect does not compile without one. Trino and
Presto share a family row. Every statement each row produces is pinned per
dialect in `materialization/run/dialect_statements.golden.json`.

## Map

| File            | Holds                                                                                                      |
| --------------- | ---------------------------------------------------------------------------------------------------------- |
| `index.ts`      | `sqlOf`: the total row table by `dialectName`                                                              |
| `port.ts`       | `DialectSql`, the batch and read shapes, `UNREGISTERED_SQL`, the shared catalog helpers                    |
| `duckdb.ts`     | DuckDB (and DuckLake via DuckDB): catalog reads, attached catalogs, collations                             |
| `postgres.ts`   | Postgres: catalog reads, collations, comments, swap                                                        |
| `bigquery.ts`   | BigQuery (`standardsql`): dataset INFORMATION_SCHEMA reads, `OPTIONS(description)` marks, `ERROR()` guards |
| `snowflake.ts`  | Snowflake                                                                                                  |
| `sqlserver.ts`  | SQL Server                                                                                                 |
| `mysql.ts`      | MySQL                                                                                                      |
| `databricks.ts` | Databricks                                                                                                 |
| `trino.ts`      | Trino and Presto (one family row; Presto reads no comment)                                                 |

## Seams

- **Depends on:** `service/core/quoting.ts` (identifiers, `TablePath`),
  `materialization/domain` (`dialect.ts`, `collation.ts`, `sql_literal.ts`),
  the parent's `types.ts` (`RelationKind`, in `port.ts` and `bigquery.ts`), and, in `duckdb.ts`, the
  parent's `DUCKDB` and `MOTHERDUCK` entries. Pure:
  no I/O, logger or connection.
- **Depended on by:** one module, `materialization/run/warehouse_sql.ts`, the
  dispatcher that says what each statement is for and runs it.
- **Placement:** its only importer is materialization's run layer, and it
  imports only `service/core/quoting.ts`, materialization's domain, and its
  parent's `types.ts`, `duckdb.ts` and `motherduck.ts`. Its key is the dialect,
  not the connection type. It is materialization's warehouse-SQL port living
  under the connection-type registry.
