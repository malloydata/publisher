// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The migration runner (docs/migrations.md): applies the migrations this
// build knows that the store has not recorded, in id order, one transaction
// each, and records each in `schema_migrations` inside its transaction.

import { logger } from "../../logger";
import { redactSecrets } from "../../redaction";
import type { CatalogDriver } from "../catalog_driver";
import { freshCatalogShape, readCatalogShape } from "../catalog_shape";
import {
   shapeDifferences,
   shapeOfFreshStore,
   type StoreShape,
} from "../duckdb/schema_shape";
import { MIGRATIONS } from "./index";
import {
   type Migration,
   migrationChecksum,
   migrationLabel,
   migrationPreviousChecksums,
} from "./migration";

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
 * Refuses, before writing anything, a store that recorded a migration this
 * build does not know whose `compatible_with_prior` is false
 * (`PUBLISHER_STORE_TOO_NEW`), and one that recorded a migration this build
 * knows under another name or checksum (`PUBLISHER_STORE_MIGRATION_CHANGED`).
 * A checksum `previousOf` lists for that migration, an earlier copy of a
 * migration rewritten on purpose, is accepted and left as recorded, and a
 * store that applies such a migration for the first time records its original
 * (first listed) checksum, so the release before this one recognizes every
 * row whichever copy wrote it. `checksumOf` and
 * `previousOf` are for specs that run migrations of their own.
 */
/**
 * Whether the store holds a table named like the ledger that is not
 * Publisher's: in a Postgres schema shared with another application, Rails
 * or golang-migrate keep one under the same name. Publisher's has a checksum.
 */
export async function isForeignLedger(
   db: Pick<CatalogDriver, "all">,
): Promise<boolean> {
   const columns = await db.all<{ column_name: string }>(
      `SELECT column_name FROM information_schema.columns
       WHERE table_catalog = current_database()
         AND table_schema = current_schema() AND table_name = ?`,
      [LEDGER_TABLE],
   );
   return (
      columns.length > 0 &&
      !columns.some((column) => column.column_name === "checksum")
   );
}

export async function migrate(
   db: CatalogDriver,
   migrations: readonly Migration[] = MIGRATIONS,
   checksumOf: (migration: Migration) => string = migrationChecksum,
   previousOf: (
      migration: Migration,
   ) => readonly string[] = migrationPreviousChecksums,
): Promise<MigrateResult> {
   assertWellFormed(migrations);
   // A store from a release before the ledger (0.18.10 or earlier) has
   // `environments` and no ledger. Its first boot runs every migration over
   // what it already holds, so it is logged as that rather than as applied.
   // A fresh file has no tables, and --initialize-storage drops `environments`.
   const adopting =
      !(await hasTable(db, LEDGER_TABLE)) &&
      (await hasTable(db, "environments"));
   if (await isForeignLedger(db)) {
      throw new Error(
         `The catalog's schema already holds a ${LEDGER_TABLE} table that is not Publisher's (another tool's migration ledger). Give store.postgresUrl a schema of its own.`,
      );
   }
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
   const earlierCopies: string[] = [];
   for (const row of recorded) {
      const migration = known.get(row.version);
      if (!migration) continue;
      const recordedLabel = migrationLabel({ id: row.version, name: row.name });
      const expected = checksumOf(migration);
      if (row.name !== migration.name) {
         changed.push(
            `${recordedLabel}, which this release names ${migrationLabel(migration)}`,
         );
      } else if (
         row.checksum !== expected &&
         previousOf(migration).includes(row.checksum)
      ) {
         earlierCopies.push(recordedLabel);
      } else if (row.checksum !== expected) {
         // What the row should hold: a rewritten migration's original
         // checksum, which every store records, so the repair the refusal
         // names is the right one.
         const records = previousOf(migration)[0] ?? expected;
         changed.push(
            `${recordedLabel} with checksum ${row.checksum}, and this release records ${records}`,
         );
      }
   }
   if (changed.length > 0) {
      throw new StoreMigrationChangedError(changed);
   }
   if (earlierCopies.length > 0) {
      // Every store holds a rewritten migration's original checksum, so this
      // is the normal case on every boot, not an event.
      logger.debug(
         "publisher.db recorded the original checksum of migrations this release rewrote; their checksums are accepted and kept as recorded",
         { code: "store_migration_earlier_copy", migrations: earlierCopies },
      );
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
      await applying(label, () =>
         db.transaction(async (tx) => {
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
                  // A rewritten migration records its original checksum, which
                  // every release since it shipped knows, so a store that first
                  // applies the rewritten copy still opens after a rollback.
                  previousOf(migration)[0] ?? checksumOf(migration),
                  migration.compatibleWithPrior,
                  new Date().toISOString(),
               ],
            );
         }),
      );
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
   db: CatalogDriver,
   migrations: readonly Migration[] = MIGRATIONS,
): Promise<void> {
   const differences = shapeDifferences(
      await declaredShape(migrations, db),
      await readCatalogShape(db),
   );
   if (differences.length > 0) {
      throw new StoreSchemaMismatchError(differences);
   }
}

/**
 * The shape `migrations` build in an empty store of `db`'s kind: an
 * in-memory DuckDB, or a scratch schema on the same Postgres server.
 */
export async function declaredShape(
   migrations: readonly Migration[] = MIGRATIONS,
   db?: CatalogDriver,
): Promise<StoreShape> {
   const fresh = (create: (scratch: CatalogDriver) => Promise<void>) =>
      db ? freshCatalogShape(db, create) : shapeOfFreshStore(create);
   return fresh(async (scratch) => {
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

/** Postgres's code for a drop that something else in the database depends on. */
const DEPENDENTS_STILL_EXIST = "2BP01";

/**
 * `apply`, whose failure names the migration `label` that it stopped. A
 * Postgres refusal for what depends on a table also gives the database's own
 * line that names it (`view v depends on table t`): the store's database is
 * the operator's, and a view of their own over a store table is what refuses a
 * migration that drops or changes it. No other error's detail is added, since
 * one may quote a row. The error is the one that was thrown, so what reads its
 * code or its class reads them as before.
 */
async function applying(
   label: string,
   apply: () => Promise<void>,
): Promise<void> {
   try {
      await apply();
   } catch (error) {
      if (error instanceof Error) {
         const { code, detail } = error as { code?: unknown; detail?: unknown };
         const named =
            code === DEPENDENTS_STILL_EXIST && typeof detail === "string"
               ? ` (${redactSecrets(detail, "operator")}). Drop what depends on it and start again. Create it again afterwards if what it reads is still there`
               : "";
         error.message = `Migration ${label} failed: ${error.message}${named}`;
      }
      throw error;
   }
}

async function hasTable(db: CatalogDriver, table: string): Promise<boolean> {
   const rows = await db.all<{ name: string }>(
      "SELECT table_name AS name FROM information_schema.tables WHERE table_catalog = current_database() AND table_schema = current_schema() AND table_name = ?",
      [table],
   );
   return rows.length > 0;
}

/** The ledger, oldest first; [] when the store has none. */
export async function readLedger(db: CatalogDriver): Promise<LedgerRow[]> {
   if (!(await hasTable(db, LEDGER_TABLE))) {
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
