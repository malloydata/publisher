// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { logger } from "../../logger";
import { dimensionValueReads } from "../migrations/0017_dimension_value_reads";
import { entityEmbeddingsFacet } from "../migrations/0011_entity_embeddings_facet";
import { keyphrasesAndSummaries } from "../migrations/0012_keyphrases_and_summaries";
import { retrievalCatalog } from "../migrations/0014_retrieval_catalog";
import { declaredShape, LEDGER_TABLE, migrate } from "../migrations/runner";
import { DuckDBConnection } from "./DuckDBConnection";
import { readShape, shapeDifferences, tableShape } from "./schema_shape";

export {
   type ColumnShape,
   type ConstraintRow,
   constrainedColumnsOf,
   planColumnReconcile,
} from "./schema_shape";

/**
 * Bring publisher.db to the schema this build declares: apply the
 * migrations it has not recorded (src/storage/migrations, docs/migrations.md),
 * then refuse it unless it holds that schema.
 *
 * With `force` (`--init`), every table but the retrieval caches is dropped
 * first, the migration ledger included, so the migrations rebuild the store.
 *
 * Throws, before changing it, `PUBLISHER_STORE_TOO_OLD` for a store from
 * before projects became environments (0.0.195 or earlier) and
 * `PUBLISHER_STORE_TOO_NEW` for a store an incompatible newer release
 * migrated; and `PUBLISHER_STORE_SCHEMA_MISMATCH` for a store whose shape no
 * migration explains.
 */
export async function initializeSchema(
   db: DuckDBConnection,
   force: boolean = false,
): Promise<void> {
   if (force) {
      await dropAllTables(db);
   }
   await migrate(db);
}

/**
 * The retrieval cache tables as the migrations declare them, for specs that
 * build only these. Production stores get them from `migrate`.
 */
export async function createSourceSummariesTable(
   db: DuckDBConnection,
): Promise<void> {
   await db.run(keyphrasesAndSummaries.statements[1]);
}

export async function createEntityKeyphrasesTable(
   db: DuckDBConnection,
): Promise<void> {
   await db.run(keyphrasesAndSummaries.statements[0]);
}

/** Also drops a pre-`facet` copy of the table, as migration 0011 does. */
export async function createEntityEmbeddingsTable(
   db: DuckDBConnection,
): Promise<void> {
   await db.transaction(async (tx) => {
      await entityEmbeddingsFacet.run!(tx, async () => {
         for (const statement of entityEmbeddingsFacet.statements) {
            await tx.run(statement);
         }
      });
   });
}

export async function createCatalogTables(db: DuckDBConnection): Promise<void> {
   for (const statement of [
      ...retrievalCatalog.statements,
      ...dimensionValueReads.statements,
   ]) {
      await db.run(statement);
   }
}

/**
 * What retrieval derived from the models and the warehouse: value reads,
 * embeddings and LLM output. `--init` keeps them. Each row is reused only
 * while what it was built from is unchanged (a source's definition hash, the
 * embedded text, an LLM input hash), so a kept row is never served stale, and
 * dropping them would only repeat the warehouse reads and provider calls.
 * Holds every table in ENGINE_TABLES (retrieval/index/catalog_store.ts).
 */
export const RETRIEVAL_CACHE_TABLES = [
   "catalog_nodes",
   "catalog_edges",
   "doc_parts",
   "node_questions",
   "catalog_embeddings",
   "dimension_values",
   "value_embeddings",
   "dimension_value_reads",
   "source_summaries",
] as const;

/**
 * After `--init`, delete the retrieval rows of every package the config no
 * longer serves. A package removed from the config is never deleted through
 * the API, so nothing else would remove them, and some hold warehouse values.
 */
export async function deleteUnconfiguredRetrievalRows(
   db: DuckDBConnection,
   configured: { environment: string; packages: string[] }[],
): Promise<void> {
   const pairs = configured.flatMap((e) =>
      e.packages.map((p) => [e.environment, p]),
   );
   const keep =
      pairs.length === 0
         ? "FALSE"
         : `(environment_name, package_name) IN (${pairs.map(() => "(?, ?)").join(", ")})`;
   for (const table of RETRIEVAL_CACHE_TABLES) {
      try {
         await db.run(`DELETE FROM ${table} WHERE NOT ${keep}`, pairs.flat());
      } catch (err) {
         // Empty the table rather than keep a removed package's values.
         logger.warn(
            `Could not delete the rows of unconfigured packages from ${table}; emptying it`,
            err,
         );
         await db.run(`DELETE FROM ${table}`);
      }
   }
}

/**
 * `--init`: drop every table the store holds except the retrieval caches,
 * which it keeps (see {@link RETRIEVAL_CACHE_TABLES}), and the ledger with
 * them, so the migrations run again from 0001 over what is left. Read from
 * the store rather than a list, so a table no release declares any more (a
 * relic such as `build_manifests`) goes too. Children before parents: DuckDB
 * refuses to drop a table another table references.
 */
async function dropAllTables(db: DuckDBConnection): Promise<void> {
   const keep = new Set<string>(RETRIEVAL_CACHE_TABLES);
   let remaining = (
      await db.all<{ table_name: string }>(
         `SELECT table_name FROM duckdb_tables()
          WHERE schema_name = 'main' AND database_name = current_database()`,
      )
   )
      .map((row) => row.table_name)
      .filter((table) => !keep.has(table));
   logger.debug(`Dropping tables: ${remaining.join(", ")}`);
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
}

/**
 * Drop each kept retrieval cache table whose shape differs from what this
 * release's migrations declare, so `--init` clears the drift there too (a
 * table a newer release changed, say): the migrations then recreate it, and
 * its rows are rebuilt from the models, which is all a cache costs.
 */
async function dropDriftedRetrievalCaches(db: DuckDBConnection): Promise<void> {
   const declared = await declaredShape();
   const onDisk = await readShape(db);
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

/** The migration ledger's table, which `--init` drops with the rest. */
export const MIGRATION_LEDGER_TABLE = LEDGER_TABLE;
