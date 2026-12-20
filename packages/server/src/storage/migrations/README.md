# storage/migrations

## Purpose

The store's schema history and the runner that applies it. Each
`NNNN_name.ts` file is one forward-only change, recorded in the
`schema_migrations` ledger. At boot the runner applies the migrations the store
has not recorded, refuses a store it cannot vouch for, and checks that the
result has the shape the migrations declare. The same migrations run on
`publisher.db` and on a Postgres catalog.

The full contract (what a boot does, rolling back, the ledger, writing a
migration, `--initialize-storage`, backends) is
[migrations.md](../../../../../docs/migrations.md). Read
[Writing a migration](../../../../../docs/migrations.md#writing-a-migration)
before adding one. What lives where on disk is in
[local-state.md](../../../../../docs/local-state.md).

It does not open the store or decide when to migrate:
`duckdb/schema.ts` `initializeSchema` calls `migrate`, and
[`StorageManager`](../StorageManager.ts) calls that on each catalog. It does
not set aside a store it refuses; that is
[`../unusable_store.ts`](../unusable_store.ts).

## Interface

- [`runner.ts`](runner.ts): `migrate(db)`, `readLedger`, `declaredShape`,
  `assertDeclaredShape`, `isForeignLedger`, `LEDGER_TABLE`, and the refusals
  `StoreTooNewError` (`PUBLISHER_STORE_TOO_NEW`),
  `StoreMigrationChangedError` (`PUBLISHER_STORE_MIGRATION_CHANGED`) and
  `StoreSchemaMismatchError` (`PUBLISHER_STORE_SCHEMA_MISMATCH`). Called by
  `duckdb/schema.ts`; `LEDGER_TABLE` also by `test_helpers/pre_ledger_store.ts`.
- [`index.ts`](index.ts): `MIGRATIONS`, every migration in id order.
- [`migration.ts`](migration.ts): the `Migration` type, `migrationChecksum`,
  `migrationPreviousChecksums`, `migrationLabel`.
- [`checksums.ts`](checksums.ts): generated; the SHA-256 of each migration
  file, and earlier checksums still accepted. Do not edit it by hand.
- [`file_checksums.ts`](file_checksums.ts): how a file's checksum is computed
  and merged. Read only by `scripts/generate-migration-checksums.ts`
  (`bun run generate-migration-checksums`) and the spec that keeps
  `checksums.ts` current, never by the server.
- [`introspect.ts`](introspect.ts): `information_schema` reads (`tableExists`,
  `tableColumns`, `primaryKey`, `hasRows`) for `run` steps that depend on what
  a store already holds. Frozen: its text is part of the checksums of the
  migrations that import it.
- `duckdb/schema.ts` also imports four retrieval migrations (0011, 0012, 0014, 0017) to build those tables in specs.

## Domain model

- **`Migration`**: `id` (1, 2, 3, … with no gaps), `name` (`snake_case`, the
  file name after its number), `compatibleWithPrior` (whether the previous
  release can still open the store), `statements`, and an optional
  `run(tx, applyStatements)` for steps that depend on the store's contents.
- **Ledger row** (`LedgerRow`): `version`, `name`, `checksum`,
  `compatible_with_prior`, `applied_at`.
- **Lifecycle of a migration.** Added with the next id, appended to
  `MIGRATIONS`, its checksum generated. Once shipped it is never edited or
  removed; a change is a new migration. A deliberate rewrite of a shipped one
  keeps its old checksum accepted (`--accept-previous`).
- **History.** 0001 to 0019 are the schema's history up to 0.18.10, written
  to be idempotent because a store from before the ledger may already hold any
  prefix of them.

## Architecture

`migrate(db)`, in order:

1. Checks `MIGRATIONS` is well formed, and refuses a `schema_migrations` table
   that is not Publisher's (no `checksum` column).
2. Creates the ledger if absent and reads it.
3. Refuses, before writing anything, a recorded migration this build does not
   know whose `compatible_with_prior` is false (too new), and a known one
   recorded under another name or checksum not listed as an earlier copy
   (changed). Newer migrations that are all compatible are logged and the
   store is opened as is.
4. Applies each unrecorded migration in its own transaction, writing its
   ledger row in the same transaction, so a migration that throws leaves
   nothing behind.
5. Compares the store's shape with the shape the same migrations build in an
   empty store of the same kind (an in-memory DuckDB, or a scratch schema on
   the same Postgres server), and refuses a mismatch.

Checksums come from the committed `checksums.ts`, not from the source files,
because the server ships as a Bun bundle that rewrites a `run` step's source.

Imports in: `../catalog_driver`, `../catalog_shape`, `../duckdb/schema_shape`,
`logger` (the runner); `../catalog_driver` and `logger` (some migrations and
`introspect.ts`). Imported by `duckdb/schema.ts`, the checksum script and test
helpers.

[`migrations.spec.ts`](migrations.spec.ts) covers the history, upgrades from
each pre-ledger release, the ledger, refusals, the shape check, `--init`,
rewritten migrations and the checksum generator.

## Where to start reading

1. [`migration.ts`](migration.ts): what a migration is.
2. [`runner.ts`](runner.ts): `migrate`, top to bottom.
3. [`index.ts`](index.ts): the history.
4. A recent migration, such as
   [`0032_materialization_targets.ts`](0032_materialization_targets.ts).
