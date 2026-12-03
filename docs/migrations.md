<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# publisher.db migrations

Publisher's own database, `publisher.db`, changes shape only through recorded, forward-only migrations in
`packages/server/src/storage/migrations/`. Every boot applies the ones the store has not recorded, then checks
that the store holds the schema they declare. This is step 3's migration runner from
[publisher-v1.md](publisher-v1.md#schema-evolution); this page is how to write a migration and what each
refusal means.

## What a boot does

1. Creates the ledger, `schema_migrations`, if the store has none.
2. Refuses the store, before changing anything, if the ledger records a migration this release does not know
   whose `compatible_with_prior` is false: `PUBLISHER_STORE_TOO_NEW`. A newer release's migrations that are all
   compatible are ignored, and the store opens as it is.
3. Applies, in id order, every migration this release knows and the ledger does not record. Each runs in its
   own transaction with its ledger row, so a migration that throws, or a process killed inside one, leaves
   neither behind and the next boot applies it again.
4. Builds the schema the migrations declare in an empty in-memory database and compares the store with it:
   every declared table and column, with its type, nullability, default and constraints. A difference refuses
   the store: `PUBLISHER_STORE_SCHEMA_MISMATCH`, naming each one. What the store holds beyond the declaration
   (a newer release's table or column, a relic no release reads) is left alone.

A refusal stops startup with `PUBLISHER_INIT_FAILED` and the code in its message; readiness never turns
`200`, and `publisher.db` is not changed by the refusal.

| Code | Means | What to do |
|---|---|---|
| `PUBLISHER_STORE_TOO_NEW` | A newer release migrated the store in a way this one cannot read. It names the migrations. | Run that release or a newer one. |
| `PUBLISHER_STORE_SCHEMA_MISMATCH` | The store differs from the schema the migrations declare, and no migration explains it: changed by hand, by an unreleased build, or by an older release's `--init` that kept the ledger. | Restore a backup of `publisher.db`, or start with `--initialize-storage`, which rebuilds the store from the config and discards what was created through the API. |

A ledger row whose checksum differs from this release's copy of that migration is logged
(`store_migration_checksum_mismatch`) and not refused: the shape check is what decides whether the store is
usable.

## The ledger

```sql
CREATE TABLE schema_migrations (
  version INTEGER PRIMARY KEY, name VARCHAR NOT NULL, checksum VARCHAR NOT NULL,
  compatible_with_prior BOOLEAN NOT NULL, applied_at TIMESTAMP NOT NULL);
```

`checksum` is SHA-256 over the migration's id, name and statements (whitespace-insensitive). It does not cover
a migration's `run` code: the server ships as a Bun bundle, which renames identifiers, so the same `run` reads
differently in the source tree and in the bundle. CI covers the rest: `migrations.spec.ts` pins every shipped
migration's checksum (`SHIPPED_CHECKSUMS`) and the SHA-256 of every shipped migration file and of `guards.ts`
(`SHIPPED_SOURCES`), so an edit to a shipped migration's statements, its `run`, or a guard it calls fails CI, and
so does removing one.

### When a shipped migration is edited anyway

Say stores are at 0023 and a change edits 0020 (and its pins). A store that recorded 0020 never runs it again,
so the edit reaches only stores that have not applied 0020 yet: fresh ones, and ones still behind it. At boot:

| What the edit changed | A store that already applied 0020 | A store that has not |
|---|---|---|
| The schema it builds: adds or changes a table, column, type, default or constraint | `store_migration_checksum_mismatch` logged if its statements changed, then refused with `PUBLISHER_STORE_SCHEMA_MISMATCH`, because the declared schema is built from the edited copy | Gets the edited schema |
| The schema it builds: only drops something the old 0020 created | Opens and keeps it: what a store holds beyond the declaration is not a difference | Never has it |
| Only data, or only its `run` steps, with the same resulting schema | Opens; it keeps what the old 0020 did. A statement edit is logged as a checksum mismatch; a `run`-only edit leaves no trace | Gets the edited behaviour, so two stores at the same version hold different data |

Neither outcome is a fix for the stores that already applied 0020, which is why a shipped migration is never
edited: the fix is migration 0024, which every store runs once.

## The history before the ledger: 0001 to 0019

Releases up to 0.18.10 kept no ledger: each boot ran `CREATE TABLE IF NOT EXISTS`, a few shape-guarded drops
and a column reconcile. Those changes are migrations 0001 to 0019, one per schema change, in release order.
A store from before the ledger may hold any prefix of them, so each is idempotent: `CREATE TABLE IF NOT EXISTS`,
`ADD COLUMN IF NOT EXISTS` with no default, and drops guarded by the shape on disk. The first boot of such a store
applies all 19 (most are no-ops) and records them.

| Migration | Release | Change |
|---|---|---|
| 0001 `drop_projects_schema` | 0.0.196 (#696) | drop a pre-rename `projects` schema (its data is lost, as it was before) |
| 0002 `environments_packages_connections` | 0.0.196 (#503, #696) | `environments`, `packages`, `connections` |
| 0003 `materializations` | 0.0.196 (#666) | `materializations`, the one-active-run index |
| 0004 `materializations_manifest` | 0.0.206 | `materializations.manifest` |
| 0005 `themes` | 0.0.220 (#786) | `themes` |
| 0006 `entity_embeddings` | 0.0.232 (#923) | `entity_embeddings` |
| 0007 `storage_destinations` | 0.0.236 (#950) | `storage_destinations` |
| 0008 `incremental_ledger` | 0.0.239 (#977) | `incremental_ledger`, keyed on the package |
| 0009 `incremental_ledger_by_table` | 0.0.240 (#983) | re-keyed on the table (dropped and recreated) |
| 0010 `incremental_ledger_by_destination` | 0.0.250 (#1053) | the destination joins the key (dropped and recreated) |
| 0011 `entity_embeddings_facet` | 0.2.4 (#1028) | `facet` joins the key (dropped and recreated) |
| 0012 `keyphrases_and_summaries` | 0.9.4 (#1302) | `entity_keyphrases`, `source_summaries` |
| 0013 `package_versions` | 0.11.0 (#1354) | `versions`, `packages.latest_version`, `materializations.version` |
| 0014 `retrieval_catalog` | 0.12.0 (#1469) | the find, connect, judge engine's tables |
| 0015 `workload_log` | 0.13.0 (#1603) | `workload_log` |
| 0016 `versions_host_owned` | 0.15.0 (#1864) | `versions.host_owned`, filled once on older rows |
| 0017 `dimension_value_reads` | 0.18.1 (#1908) | `dimension_value_reads` |
| 0018 `drop_workload_log` | 0.18.8 (#2102) | drop `workload_log` |
| 0019 `versions_restore_status` | 0.18.9 (#2035) | `versions.restore_status` |

A table that was re-keyed is created at its original key and re-keyed by the later migration, so a fresh store
replays the history exactly: `migrations.spec.ts` checks that migrations 1 to N on an empty store give exactly
the schema the release in that row declared, and that a store built from each of those releases' DDL, with a
row in every table, migrates to today's schema keeping every row a migration was not meant to drop.
`tests/fixtures/stores/schema_history.json` holds each release's DDL and shape; it is generated from the
release tags by `generate_schema_history.ts` there.

## Writing a migration

1. Add `NNNN_name.ts` with the next id, exporting a `Migration`:

   ```ts
   export const versionColumns: Migration = {
      id: 20,
      name: "version_columns",
      compatibleWithPrior: true,
      statements: [
         "ALTER TABLE versions ADD COLUMN seq BIGINT",
         "UPDATE versions SET seq = …",
      ],
   };
   ```

   Append it to `MIGRATIONS` in `index.ts`, its checksum to `SHIPPED_CHECKSUMS` and its file's hash to
   `SHIPPED_SOURCES` in `migrations.spec.ts` (the spec prints the values it expects).
2. Use `statements` alone when the SQL is the same for every store. Add `run(tx, applyStatements)` only when
   a step depends on what the store holds (a guarded drop, a data move computed in code); it runs inside the
   migration's transaction and must issue every statement through `tx`. Everything a migration does is one
   transaction with its ledger row.
3. Set `compatibleWithPrior`. True only when the release before it can still open the store and read and write
   it correctly: a new table, a nullable column, an index, a backfill of a column it does not read. False for
   anything it would misread: a rename, a dropped or retyped column it reads, a constraint it would violate, a
   column it must write. The first `false` is the point of no return: from it on, rolling back means restoring a
   backup taken before the upgrade, and the release notes say so.
4. Forward-only. A mistake is fixed by a new migration, never by editing one that has shipped; the pins fail
   CI on an edit (see [When a shipped migration is edited anyway](#when-a-shipped-migration-is-edited-anyway)).
   A pin is updated only for a migration that has not shipped in a release yet. `guards.ts` is pinned with them:
   a guard a shipped migration calls is changed by adding a new one.
5. Keep it idempotent if it touches a retrieval cache table (`RETRIEVAL_CACHE_TABLES` in `schema.ts`):
   `--initialize-storage` keeps those tables, drops the ledger with everything else, and runs every migration
   again over them.

### What DuckDB will not do in place

The embedded store's engine sets three limits worth knowing before writing the SQL:

- `ALTER TABLE … ADD COLUMN` takes no constraint (`NOT NULL`, `UNIQUE`, `PRIMARY KEY`, `CHECK`, a foreign key);
  a bare `DEFAULT` is accepted and fills existing rows. A constrained column needs the table rebuilt.
- `DROP COLUMN`, `RENAME COLUMN` and `ALTER COLUMN … TYPE` are refused on a table that has an index or that a
  foreign key references ("Cannot alter entry … because there are entries that depend on it"). Most control
  tables have one, so such a change is expand/contract: create the new table, copy, switch the readers, and drop
  the old table a release later, with a guarded drop.
- On DuckDB 1.5.0 to 1.5.3 (duckdb/duckdb#23209) `ADD COLUMN IF NOT EXISTS … DEFAULT` on an existing
  fixed-width column overwrites every row with the default. Give an `IF NOT EXISTS` add no default; backfill
  with an `UPDATE` instead.

### Tests

- `src/storage/migrations/migrations.spec.ts`: the ledger, the refusals, the shape check, `--init`, the
  history against every release's schema, and the pinned checksums and file hashes. A new migration usually needs a case
  here for the store it changes: seed the old shape, call `forgetMigrationLedger` from
  `src/test_helpers/pre_ledger_store.ts` if the shape predates the ledger, migrate, and read the rows back.
- `tests/integration/store_migrations/`: the stores 0.10.7, 0.17.1 and 0.18.10 wrote, as gzipped fixtures,
  upgraded by a second process and read back row by row; and a migration killed mid-transaction by `SIGKILL`.
  To add a release's store, run `bun hammer/store/build_fixtures.ts <version>` with `HAMMER_STORE_WORK_DIR`
  under `/tmp` (the store records absolute paths, and the fixture is committed).
- `.github/workflows/store-migrations.yml`, on a pull request that changes `src/storage/` or these tests:
  `hammer/upgrade/run.ts` (the latest release builds, this build serves) and `hammer/store/downgrade.ts` (this
  build writes, the latest release must serve the store, and this build reopens it without re-migrating). The
  downgrade check is what holds `compatibleWithPrior: true` to its word.

## `--initialize-storage`

Drops every table the store holds except the retrieval caches, the ledger and any relic included, then runs
every migration again. The table list is read from the store, so a table no release declares any more goes too.

## Backends

The runner works through the store's transaction interface. The Postgres catalog the rest of step 3 adds runs
the same migrations and the same ledger; Postgres DDL is transactional too. More than one process on one
Postgres catalog would need the runner to hold an advisory lock while it migrates; until that is settled
(publisher-v1.md, open question 4) the catalog has one process, as `publisher.db` has by its file lock.
