// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import { dimensionValueReads } from "../migrations/0017_dimension_value_reads";
import { keyphrasesAndSummaries } from "../migrations/0012_keyphrases_and_summaries";
import { retrievalCatalog } from "../migrations/0014_retrieval_catalog";
import {
   declaredShape,
   isForeignLedger,
   LEDGER_TABLE,
   migrate,
} from "../migrations/runner";
import { readCatalogShape } from "../catalog_shape";
import { settleSecrets } from "../settle_secrets";
import { clearStaleAfterOlderRelease } from "../store_mark";
import type { CatalogDriver } from "../catalog_driver";
import { moveOldContracts } from "./VersionContractRepository";
import { shapeDifferences, tableShape } from "./schema_shape";

export {
   type ColumnShape,
   type ConstraintRow,
   constrainedColumnsOf,
   planColumnReconcile,
} from "./schema_shape";

/**
 * Bring publisher.db to the schema this build declares: apply the
 * migrations it has not recorded (src/storage/migrations, docs/migrations.md),
 * then refuse it unless it holds that schema. Then leave each connection and
 * destination stored once, and every secret as the keys set ask for
 * (settle_secrets.ts). Last, clear what a stay on 0.30.x made stale
 * (store_mark.ts), and move the contracts of the old column
 * (VersionContractRepository.ts, moveOldContracts).
 *
 * With `force` (`--init`), every table but the retrieval caches is dropped
 * first, the migration ledger included, so the migrations rebuild the store.
 *
 * Throws `PUBLISHER_STORE_TOO_NEW` for a store an incompatible newer release
 * migrated, before changing it, and `PUBLISHER_STORE_SCHEMA_MISMATCH` for a
 * store whose shape no migration explains, and
 * `PUBLISHER_STORE_SECRETS_NOT_SEALED` when a key is set and a secret could
 * not be encrypted under it.
 */
export async function initializeSchema(
   db: CatalogDriver,
   force: boolean = false,
): Promise<void> {
   if (force) {
      await dropAllTables(db);
   }
   await migrate(db);
   await settleSecrets(db);
   await clearStaleAfterOlderRelease(db);
   await moveOldContracts(db);
}

/**
 * The retrieval cache tables as the migrations declare them, for specs that
 * build only these. Production stores get them from `migrate`.
 */
export async function createCatalogTables(db: CatalogDriver): Promise<void> {
   for (const statement of [
      ...retrievalCatalog.statements,
      ...dimensionValueReads.statements,
      keyphrasesAndSummaries.statements[1],
   ]) {
      await db.run(statement);
   }
}

/**
 * What 0.32.x keeps its search index in, and this release never reads. A stay
 * on 0.32.x after a rollback fills them again, with values read from
 * databases too, and migration 0047 does not run twice.
 */
const TABLES_OF_0_32 = [
   "catalog_embeddings",
   "value_embeddings",
   "dimension_value_reads",
   "source_summaries",
] as const;

/**
 * The tables of retrieval's in the records' database, which `--init` keeps.
 * The chat model's doc parts and questions are the ones in use: each row is
 * reused only while its input hash is unchanged, so a kept row is never served
 * stale, and dropping them would only repeat the calls. The others are
 * {@link TABLES_OF_0_32}; the rest of what retrieval keeps is in the derived
 * store (derived_store.ts).
 * Holds every table in ENGINE_TABLES (retrieval/index/catalog_store.ts).
 */
export const RETRIEVAL_CACHE_TABLES = [
   "doc_parts",
   "node_questions",
   ...TABLES_OF_0_32,
] as const;

/**
 * At a start, delete the retrieval rows of every package that `named` leaves
 * out: the packages neither the catalog nor the config names. One removed from
 * the config before `--init`, or whose delete stopped halfway, is never
 * deleted through the API, so nothing else would remove them. What 0.32.x left
 * goes for every package ({@link TABLES_OF_0_32}).
 */
export async function deleteUnnamedRetrievalRows(
   db: CatalogDriver,
   named: readonly { environment: string; packages: readonly string[] }[],
): Promise<void> {
   const pairs = named.flatMap((e) =>
      e.packages.map((p) => [e.environment, p]),
   );
   const keep =
      pairs.length === 0
         ? "FALSE"
         : `(environment_name, package_name) IN (${pairs.map(() => "(?, ?)").join(", ")})`;
   for (const table of ["doc_parts", "node_questions"]) {
      try {
         await db.run(`DELETE FROM ${table} WHERE NOT ${keep}`, pairs.flat());
      } catch (err) {
         // Empty the table rather than keep a removed package's values.
         logger.warn(
            `Could not delete the rows of packages nothing names from ${table}; emptying it`,
            err,
         );
         await db.run(`DELETE FROM ${table}`);
      }
   }
   await db.transaction(async (tx) => {
      for (const table of TABLES_OF_0_32) await tx.run(`DELETE FROM ${table}`);
   });
}

/**
 * `--init`: drop every table the store holds except the retrieval caches,
 * which it keeps (see {@link RETRIEVAL_CACHE_TABLES}), and the ledger with
 * them, so the migrations run again from 0001 over what is left. Read from
 * the store rather than a list, so a table no release declares any more (a
 * relic such as `build_manifests`) goes too. Children before parents: DuckDB
 * refuses to drop a table another table references. The ledger goes last: a
 * store this was stopped in is then refused by name (its shape is not what the
 * ledger records) until `--init` runs again, and never migrated from 0001 over
 * the tables that were left.
 *
 * A Postgres catalog's schema may hold other applications' tables, and no
 * release before this one wrote relics to it, so there only the tables this
 * release declares, and the ledger, are dropped.
 */
async function dropAllTables(db: CatalogDriver): Promise<void> {
   const keep = new Set<string>(RETRIEVAL_CACHE_TABLES);
   const ours =
      db.dialect === "postgres"
         ? new Set<string>([
              // Not another tool's ledger of the same name.
              ...((await isForeignLedger(db)) ? [] : [LEDGER_TABLE]),
              ...(await declaredShape(undefined, db)).columns.map(
                 (column) => column.table_name,
              ),
           ])
         : null;
   let remaining = (
      await db.all<{ table_name: string }>(
         `SELECT table_name FROM information_schema.tables
          WHERE table_catalog = current_database()
            AND table_schema = current_schema()
            AND table_type = 'BASE TABLE'`,
      )
   )
      .map((row) => row.table_name)
      .filter((table) => !keep.has(table) && (!ours || ours.has(table)));
   logger.debug(`Dropping tables: ${remaining.join(", ")}`);
   const hasLedger = remaining.includes(LEDGER_TABLE);
   remaining = remaining.filter((table) => table !== LEDGER_TABLE);
   // Each pass drops every table nothing left references; a pass that drops
   // nothing means a reference this cannot resolve, which fails the boot.
   while (remaining.length > 0) {
      const failed: string[] = [];
      let lastError: unknown;
      for (const table of remaining) {
         try {
            await db.run(`DROP TABLE IF EXISTS "${table}"`);
         } catch (err) {
            failed.push(table);
            lastError = err;
         }
      }
      if (failed.length === remaining.length) {
         throw lastError;
      }
      remaining = failed;
   }
   await dropDriftedRetrievalCaches(db);
   if (hasLedger) await db.run(`DROP TABLE "${LEDGER_TABLE}"`);
}

/**
 * Drop each kept retrieval cache table whose shape differs from what this
 * release's migrations declare, so `--init` clears the drift there too (a
 * table a newer release changed, say): the migrations then recreate it, and
 * its rows are rebuilt from the models, which is all a cache costs.
 */
async function dropDriftedRetrievalCaches(db: CatalogDriver): Promise<void> {
   const declared = await declaredShape(undefined, db);
   const onDisk = await readCatalogShape(db);
   const present = new Set(onDisk.columns.map((c) => c.table_name));
   for (const table of RETRIEVAL_CACHE_TABLES) {
      if (!present.has(table)) continue;
      const differences = shapeDifferences(
         tableShape(declared, table),
         tableShape(onDisk, table),
      );
      if (differences.length > 0) {
         logger.info(
            `--init: dropping the retrieval cache table ${table}, whose shape differs from this release's (${differences.join("; ")}); it is recreated and rebuilt from the models`,
         );
         await db.run(`DROP TABLE "${table}"`);
      }
   }
}
