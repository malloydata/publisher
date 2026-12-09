// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The migration runner (docs/migrations.md): applies the migrations this
// build knows that the store has not recorded, in id order, one transaction
// each, and records each in `schema_migrations` inside its transaction.

import { logger } from "../../logger";
import type { DuckDBConnection } from "../duckdb/DuckDBConnection";
import {
   readShape,
   shapeDifferences,
   shapeOfFreshStore,
   type StoreShape,
} from "../duckdb/schema_shape";
import { dropProjectsSchema } from "./0001_drop_projects_schema";
import { MIGRATIONS } from "./index";
import { type Migration, migrationChecksum, migrationLabel } from "./migration";

export const LEDGER_TABLE = "schema_migrations";

/** The ledger, in the plan's portable DDL (publisher-v1.md, "Catalog records"). */
const LEDGER_DDL = `
   CREATE TABLE IF NOT EXISTS ${LEDGER_TABLE} (
      version INTEGER PRIMARY KEY,
      name VARCHAR NOT NULL,
      checksum VARCHAR NOT NULL,
      compatible_with_prior BOOLEAN NOT NULL,
      applied_at TIMESTAMP NOT NULL
   )
`;

export interface LedgerRow {
   version: number;
   name: string;
   checksum: string;
   compatible_with_prior: boolean;
   applied_at: Date | string;
}

/**
 * The store recorded a migration this build does not know and that says the
 * release before it cannot read the store. Thrown before anything is
 * written, so the store is left as it was.
 */
export class StoreTooNewError extends Error {
   readonly code = "PUBLISHER_STORE_TOO_NEW";
   constructor(readonly unknown: LedgerRow[]) {
      super(
         `PUBLISHER_STORE_TOO_NEW: publisher.db was migrated by a newer release ` +
            `(${unknown.map((row) => migrationLabel({ id: row.version, name: row.name })).join(", ")}) ` +
            `that this release cannot read; publisher.db is unchanged. See docs/migrations.md#rolling-back-a-release`,
      );
      this.name = "StoreTooNewError";
   }
}

/**
 * The store recorded a migration under a different name or checksum than this
 * release's copy of it: a migration that had already been applied was edited
 * (or renamed) afterwards. Its new form would never run on this store, so the
 * store cannot be vouched for. Thrown before anything is written.
 */
export class StoreMigrationChangedError extends Error {
   readonly code = "PUBLISHER_STORE_MIGRATION_CHANGED";
   constructor(readonly changed: string[]) {
      super(
         `PUBLISHER_STORE_MIGRATION_CHANGED: publisher.db applied ${changed.join("; ")}; publisher.db is unchanged. ` +
            `See docs/migrations.md#when-a-shipped-migration-is-edited-anyway`,
      );
      this.name = "StoreMigrationChangedError";
   }
}

/**
 * After every migration, the store still differs from the shape this build's
 * migrations declare. Nothing this build runs can repair it: it was changed
 * by hand, by an unreleased build, or by an older release's `--init` that
 * left the ledger behind.
 */
export class StoreSchemaMismatchError extends Error {
   readonly code = "PUBLISHER_STORE_SCHEMA_MISMATCH";
   constructor(readonly differences: string[]) {
      super(
         `PUBLISHER_STORE_SCHEMA_MISMATCH: publisher.db does not match the schema this release's migrations declare: ` +
            `${differences.join("; ")}. See docs/migrations.md#what-a-boot-does`,
      );
      this.name = "StoreSchemaMismatchError";
   }
}

/**
 * The store was written before projects became environments (0.0.195 or
 * earlier): it holds `projects`, no `environments` and no ledger. Nothing in
 * it can be carried forward (migration 0001 would drop its tables, and with
 * them everything created through the API), so it is refused before anything
 * is written, and the operator chooses `--initialize-storage` knowingly.
 */
export class StoreTooOldError extends Error {
   readonly code = "PUBLISHER_STORE_TOO_OLD";
   constructor() {
      super(
         `PUBLISHER_STORE_TOO_OLD: publisher.db was written by 0.0.195 or earlier, before projects became environments, ` +
            `and this release cannot read it; publisher.db is unchanged. Run 0.0.195 against it to keep what it holds, or start with ` +
            `--initialize-storage, which rebuilds the store from the config and discards what was created through the API. ` +
            `See docs/migrations.md#what-a-boot-does`,
      );
      this.name = "StoreTooOldError";
   }
}

export interface MigrateResult {
   /** Labels of the migrations this call applied, in order. */
   applied: string[];
   /** Recorded migrations this build does not know, all compatible with it. */
   newer: string[];
}

/**
 * Bring the store up to `migrations`, then refuse it unless it holds the
 * shape they declare.
 *
 * Refuses, before writing anything, a store from before projects became
 * environments (`PUBLISHER_STORE_TOO_OLD`), one that recorded a migration
 * this build does not know whose `compatible_with_prior` is false
 * (`PUBLISHER_STORE_TOO_NEW`), and one that recorded a migration this build
 * knows under another name or checksum (`PUBLISHER_STORE_MIGRATION_CHANGED`).
 * `checksumOf` is for specs that run migrations of their own.
 */
export async function migrate(
   db: DuckDBConnection,
   migrations: readonly Migration[] = MIGRATIONS,
   checksumOf: (migration: Migration) => string = migrationChecksum,
): Promise<MigrateResult> {
   assertWellFormed(migrations);
   // Checked here and not in migration 0001, whose file every store's ledger
   // holds the checksum of. 0001's drop no longer finds such a store: this
   // refuses it, and --initialize-storage drops its tables before 0001 runs.
   // The ledger may exist without 0001's row: an earlier release's boot
   // commits the ledger before 0001's own transaction, so one that stopped
   // between the two leaves the legacy tables beside an empty ledger.
   if (
      !(await hasTable(db, "environments")) &&
      (await hasTable(db, "projects")) &&
      !(await ledgerRecords(db, dropProjectsSchema.id))
   ) {
      throw new StoreTooOldError();
   }
   // A store from a release before the ledger (0.18.10 or earlier) has
   // `environments` and no ledger. Its first boot runs every migration over
   // what it already holds, so it is logged as that rather than as applied.
   // A fresh file has no tables, and --initialize-storage drops `environments`.
   const adopting =
      !(await hasTable(db, LEDGER_TABLE)) &&
      (await hasTable(db, "environments"));
   await db.run(LEDGER_DDL);
   const recorded = await db.all<LedgerRow>(
      `SELECT version, name, checksum, compatible_with_prior, applied_at FROM ${LEDGER_TABLE} ORDER BY version`,
   );
   const known = new Map(migrations.map((m) => [m.id, m]));
   const latestKnown = migrations.length
      ? migrations[migrations.length - 1].id
      : 0;

   const newer = recorded.filter((row) => row.version > latestKnown);
   const incompatible = newer.filter((row) => !row.compatible_with_prior);
   if (incompatible.length > 0) {
      throw new StoreTooNewError(incompatible);
   }
   if (newer.length > 0) {
      logger.info(
         "publisher.db was migrated by a newer release; every migration this release does not know says it can still be read, so it is opened as is",
         {
            newer: newer.map((row) =>
               migrationLabel({ id: row.version, name: row.name }),
            ),
         },
      );
   }

   const changed: string[] = [];
   for (const row of recorded) {
      const migration = known.get(row.version);
      if (!migration) continue;
      const recordedLabel = migrationLabel({ id: row.version, name: row.name });
      const expected = checksumOf(migration);
      if (row.name !== migration.name) {
         changed.push(
            `${recordedLabel}, which this release names ${migrationLabel(migration)}`,
         );
      } else if (row.checksum !== expected) {
         changed.push(
            `${recordedLabel} with checksum ${row.checksum}, and this release's copy has ${expected}`,
         );
      }
   }
   if (changed.length > 0) {
      throw new StoreMigrationChangedError(changed);
   }

   const applied = new Set(recorded.map((row) => row.version));
   const result: MigrateResult = {
      applied: [],
      newer: newer.map((row) =>
         migrationLabel({ id: row.version, name: row.name }),
      ),
   };
   const startedAll = Date.now();
   for (const migration of migrations) {
      if (applied.has(migration.id)) {
         continue;
      }
      const label = migrationLabel(migration);
      const started = Date.now();
      await db.transaction(async (tx) => {
         const applyStatements = async () => {
            for (const statement of migration.statements) {
               await tx.run(statement);
            }
         };
         if (migration.run) {
            await migration.run(tx, applyStatements);
         } else {
            await applyStatements();
         }
         await tx.run(
            `INSERT INTO ${LEDGER_TABLE} (version, name, checksum, compatible_with_prior, applied_at) VALUES (?, ?, ?, ?, ?)`,
            [
               migration.id,
               migration.name,
               checksumOf(migration),
               migration.compatibleWithPrior,
               new Date().toISOString(),
            ],
         );
      });
      result.applied.push(label);
      logger.info(
         adopting
            ? `publisher.db: ran migration ${label} against a store from before the ledger, and recorded it`
            : `publisher.db: applied migration ${label}`,
         { durationMs: Date.now() - started },
      );
   }
   if (result.applied.length > 0) {
      const range = `${result.applied[0]} to ${result.applied[result.applied.length - 1]}`;
      logger.info(
         adopting
            ? `publisher.db has no migration ledger (written by 0.18.10 or earlier): ran ${range} against it, each changing only what the store lacked, and recorded them`
            : `publisher.db: applied ${result.applied.length} migration(s), ${range}`,
         { durationMs: Date.now() - startedAll },
      );
   }

   await assertDeclaredShape(db, migrations);
   const ledger = await readLedger(db);
   const top = ledger[ledger.length - 1];
   logger.info(
      `publisher.db: migrations complete, schema verified at ${top ? migrationLabel({ id: top.version, name: top.name }) : "an empty ledger"} ` +
         `(${ledger.length} recorded, ${result.applied.length === 0 ? "none" : result.applied.length} applied this boot)`,
   );
   return result;
}

/**
 * Refuse the store unless it holds every table and column `migrations`
 * declare, at the declared type, nullability, default and constraints. The
 * declared shape is what the same migrations build in an empty in-memory
 * database, so it has no second definition to drift from.
 */
export async function assertDeclaredShape(
   db: DuckDBConnection,
   migrations: readonly Migration[] = MIGRATIONS,
): Promise<void> {
   const differences = shapeDifferences(
      await declaredShape(migrations),
      await readShape(db),
   );
   if (differences.length > 0) {
      throw new StoreSchemaMismatchError(differences);
   }
}

/** The shape `migrations` build in an empty in-memory database. */
export async function declaredShape(
   migrations: readonly Migration[] = MIGRATIONS,
): Promise<StoreShape> {
   return shapeOfFreshStore(async (scratch) => {
      for (const migration of migrations) {
         await scratch.transaction(async (tx) => {
            const applyStatements = async () => {
               for (const statement of migration.statements) {
                  await tx.run(statement);
               }
            };
            if (migration.run) {
               await migration.run(tx, applyStatements);
            } else {
               await applyStatements();
            }
         });
      }
   });
}

/** Whether the store's ledger records migration `version` (false with no ledger). */
async function ledgerRecords(
   db: DuckDBConnection,
   version: number,
): Promise<boolean> {
   if (!(await hasTable(db, LEDGER_TABLE))) return false;
   const rows = await db.all<{ one: number }>(
      `SELECT 1 AS one FROM ${LEDGER_TABLE} WHERE version = ?`,
      [version],
   );
   return rows.length > 0;
}

async function hasTable(db: DuckDBConnection, table: string): Promise<boolean> {
   const rows = await db.all<{ name: string }>(
      "SELECT table_name AS name FROM duckdb_tables() WHERE schema_name = 'main' AND database_name = current_database() AND table_name = ?",
      [table],
   );
   return rows.length > 0;
}

/** The ledger, oldest first; [] when the store has none. */
export async function readLedger(db: DuckDBConnection): Promise<LedgerRow[]> {
   const present = await db.all<{ name: string }>(
      "SELECT name FROM sqlite_master WHERE type='table' AND name=?",
      [LEDGER_TABLE],
   );
   if (present.length === 0) {
      return [];
   }
   return db.all<LedgerRow>(
      `SELECT version, name, checksum, compatible_with_prior, applied_at FROM ${LEDGER_TABLE} ORDER BY version`,
   );
}

/** Ids 1, 2, 3, … with no gap or repeat, and names a label can carry. */
function assertWellFormed(migrations: readonly Migration[]): void {
   migrations.forEach((migration, index) => {
      if (migration.id !== index + 1) {
         throw new Error(
            `Migration ${migrationLabel(migration)} is at position ${index + 1}: ids run 1, 2, 3, … in order`,
         );
      }
      if (!/^[a-z0-9_]+$/.test(migration.name)) {
         throw new Error(
            `Migration ${migration.id} has name "${migration.name}": use snake_case`,
         );
      }
   });
}
