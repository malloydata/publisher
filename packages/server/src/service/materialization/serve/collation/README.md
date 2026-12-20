# `materialization/serve/collation/`

How a dialect's **string collation** is read from its warehouse. A stored copy
answers a string comparison (an equality, an ordering, a gate on a string
column) only when the copy compares those strings exactly as its source does
live. Read admission and the source capability decide that from facts gathered
at bind (never per query) and from each table's column contract. This directory
holds the per-dialect reads behind those facts. The judgement itself is pure
data in `domain/collation.ts`: every read answers a `Collation`, which is
`binary` (byte-exact under every operator), `deterministic` (byte-exact for
equality only) or `unknown` (fails closed). The policy, meaning what each
comparison needs and the refusal text, belongs to `../admission_lookup.ts`. See
[`../README.md`](../README.md) for the serve layer, and
[`docs/connections.md`, "Table collations and stats"](../../../../../../../docs/connections.md#table-collations-and-stats)
for what a table read reports. In
[server-domain.md](../../../../../../../docs/design/server-domain.md#15-the-versionslots-runtime-state-and-the-binding)'s
terms, these reads are part of a version's binding, redone at every bind.

## The model

**`CatalogIO`** (`catalog_io.ts`) is what a read goes through. It covers one
connection's catalog rows, each read admitted past a locked DuckDB instance's
gate, capped at `CATALOG_ROW_LIMIT`, and a BigQuery driver's dry-run answers. A
reader sends SQL through it and never holds a connection. `sharedCatalogIO`
shares one round's reads and refuses every statement once released
(`CatalogReadReleasedError`).

**`CollationReader`** is one dialect's reads: `sourceColumns` (what a source's
strings compare under, read from SQL that selects them), `storedTable` (by
path) and `tableListed`. Its `scope` says how the dialect is read, and it
must agree with the dialect's `stringCollation` capability
(`domain/dialect.ts`, checked by a spec):

| Scope      | Reader               | How                                                                                                                                                                                                                                                                                           |
| ---------- | -------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `instance` | `DUCKDB_COLLATION`   | A column's collation is not readable. Bytes unless the instance sets `default_collation` or a `COLLATE` appears in the SQL or any definition it holds. An unlisted table is unknown                                                                                                           |
| `column`   | `POSTGRES_COLLATION` | Each column's own collation (`pg_collation_for`) from the source's SQL or the table's catalog row, judged by provider and locale, never by name, plus the database default for literals and givens. A type that takes no collation (42804) is retried column by column                        |
| `dataset`  | `BIGQUERY_COLLATION` | A project's collated datasets by region, the types of the tables a query reads, and a dataset's tables with collated columns and `STRUCT` fields. For author SQL, a dry run's result schema, held to a per-connection canary and to the catalog of each referenced table (`resultCollations`) |

`collationReaderOf(dialect)` (`index.ts`) picks the reader by that capability. A
dialect with none (`binary`, or no fact) has no read: its strings compare as
bytes, or a comparison of them on a stored copy fails closed.

State: none here. BigQuery's reads are kept in a map the caller holds per
model runtime and bind (`BigQueryCatalog`, owned by `admission_lookup.ts` and
`source_capability.ts`). The map is read again at the next bind, and nothing
expires on a clock. No lock is taken. A DuckDB read goes through the instance's
statement gate.

## Map

| File            | Holds                                                                                                       |
| --------------- | ----------------------------------------------------------------------------------------------------------- |
| `index.ts`      | `collationReaderOf`: the readers by `stringCollation` scope                                                 |
| `catalog_io.ts` | `CatalogIO`, `SharedCatalogIO`, `CollationReader`, the dry-run shapes, the gated catalog read               |
| `duckdb.ts`     | `DUCKDB_COLLATION`: instance-wide reads                                                                     |
| `postgres.ts`   | `POSTGRES_COLLATION`: per-column reads, the uncollatable-type and column-error tests                        |
| `bigquery.ts`   | `BigQueryCatalog` and `BIGQUERY_COLLATION`: dataset, table and dry-run reads, host-collated answers, limits |

## Seams

- **Depends on:** `domain/collation.ts`, `domain/dialect.ts` and
  `domain/sql_literal.ts`; `service/core/quoting.ts`, `duckdb_lockdown.ts`,
  `sessions/scope.ts`, `bigquery_table_get.ts`, `dialects/types.ts` (a proxy's
  forwarded collations) and `driver_errors.ts`.
- **Depended on by:** `../source_capability.ts` (read at every bind),
  `../admission_lookup.ts` (the lookups' policy), `../../simulated_build.ts`,
  and `../../index.ts`, which re-exports `catalogIO` and the BigQuery dry-run
  helpers for the extract describers (`extracts/duckdb_describe.ts`,
  `bigquery_describe.ts`), which read an extract's text collations the same way.
- **Rule:** serve's layer rules apply (no `plan/` or `run/` imports, rule R8).
  A new dialect's reader is a new `stringCollation` scope in
  `domain/dialect.ts` and a row in `COLLATION_READERS`.
