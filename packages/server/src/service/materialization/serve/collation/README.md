# collation

## Purpose

How a dialect's string collation is read from its warehouse. A stored copy
answers a string comparison (an equality, an ordering, a gate on a string
column) only when the copy compares those strings exactly as its source does
live. Read admission and the source capability decide that from facts
gathered at bind (never per query) and from each table's column contract.
This directory holds the per-dialect reads behind those facts.

It does not judge. The judgement is pure data in
[`../../domain/collation.ts`](../../domain/collation.ts), and the policy (what
each comparison needs, and the refusal text) is
[`../admission_lookup.ts`](../admission_lookup.ts). What a table read reports
is in
[`docs/connections.md`, "Table collations and stats"](../../../../../../../docs/connections.md#table-collations-and-stats).

## Interface

**Public files:** none; outside code enters through the parent module's public
files.

| Export                                                         | File                               | Called by                                                                                            |
| -------------------------------------------------------------- | ---------------------------------- | ---------------------------------------------------------------------------------------------------- |
| `collationReaderOf(dialect)`                                   | [`index.ts`](./index.ts)           | `../admission_lookup.ts`, `../source_capability.ts`                                                  |
| `catalogIO`, `sharedCatalogIO`, `CatalogIO`, `CollationReader` | [`catalog_io.ts`](./catalog_io.ts) | `../source_capability.ts`, `../../simulated_build.ts`; `catalogIO` re-exported by `../../index.ts`   |
| `BigQueryCatalog`, `placeTable`, `TABLE_TYPES`, `columnKey`    | [`bigquery.ts`](./bigquery.ts)     | `../admission_lookup.ts`, `../source_capability.ts`, `../../simulated_build.ts`                      |
| `dryRunResult`, `DRY_RUN_CANARY_SQL`, `canaryPassed`           | [`bigquery.ts`](./bigquery.ts)     | re-exported by `../../index.ts` for `service/extracts/bigquery_describe.ts` and `duckdb_describe.ts` |
| `isUncollatableType`, `isColumnError`                          | [`postgres.ts`](./postgres.ts)     | `../source_capability.ts`                                                                            |

## Domain model

Every read answers a `Collation` (from `domain/collation.ts`): `binary`
(byte-exact under every operator), `deterministic` (byte-exact for equality
only) or `unknown` (fails closed).

- **`CatalogIO`** ([`catalog_io.ts`](./catalog_io.ts)): what a read goes
  through. It covers one connection's catalog rows, each read admitted past
  a locked DuckDB instance's gate and capped at `CATALOG_ROW_LIMIT`, and a
  BigQuery driver's dry-run answers. A reader sends SQL through it and never
  holds a connection. `sharedCatalogIO` shares one round's reads and refuses
  every statement once released (`CatalogReadReleasedError`).
- **`CollationReader`**: one dialect's reads. `sourceColumns` (what a
  source's strings compare under, from SQL that selects them), `storedTable`
  (by path) and `tableListed`. Its `scope` must agree with the dialect's
  `stringCollation` capability in `domain/dialect.ts` (a spec checks it).

| Scope      | Reader               | How                                                                                                                                                                                                                                                                                            |
| ---------- | -------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `instance` | `DUCKDB_COLLATION`   | A column's collation is not readable. Bytes unless the instance sets `default_collation` or a `COLLATE` appears in the SQL or any definition it holds. An unlisted table is unknown.                                                                                                           |
| `column`   | `POSTGRES_COLLATION` | Each column's own collation (`pg_collation_for`) from the source's SQL or the table's catalog row, judged by provider and locale, never by name, plus the database default for literals and givens. A type that takes no collation (42804) is retried column by column.                        |
| `dataset`  | `BIGQUERY_COLLATION` | A project's collated datasets by region, the types of the tables a query reads, and a dataset's tables with collated columns and `STRUCT` fields. For author SQL, a dry run's result schema, held to a per-connection canary and to the catalog of each referenced table (`resultCollations`). |

A dialect whose capability is `binary`, or absent, has no reader: its strings
compare as bytes, or a comparison of them on a stored copy fails closed.

## Architecture

[`index.ts`](./index.ts) holds `COLLATION_READERS`, one reader per scope,
picked by `collationReaderOf` from `capabilitiesOf(dialect).stringCollation`.
These reads are part of a version's binding, redone at every bind
([server-domain.md §1.5](../../../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)).

No state here. BigQuery's reads are kept in a `BigQueryCatalog` the caller
holds per model of a version and bind (`../admission_lookup.ts`,
`../source_capability.ts`); it is read again at the next bind and nothing
expires on a clock. No lock is taken; a DuckDB read goes through the
instance's statement gate (`duckdb/duckdb_lockdown.ts`).

- **Imports:** `../../domain/` (`collation.ts`, `dialect.ts`,
  `sql_literal.ts`); `core/quoting.ts`,
  `duckdb/duckdb_lockdown.ts`, `sessions/scope.ts`,
  `connections/bigquery_table_get.ts`, `connections/types/types.ts`,
  `driver_errors.ts`.
- **Imported by:** `../admission_lookup.ts`, `../source_capability.ts`,
  `../../simulated_build.ts` and `../../index.ts`. Serve's layer rule applies:
  no `plan/` or `run/` imports (rule R8).

A new dialect's reader is a new `stringCollation` scope in
`domain/dialect.ts` and a row in `COLLATION_READERS`.

## Where to start reading

1. [`catalog_io.ts`](./catalog_io.ts)
2. [`index.ts`](./index.ts)
3. [`postgres.ts`](./postgres.ts)
4. [`bigquery.ts`](./bigquery.ts)
