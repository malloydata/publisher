// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The clean-up a delete owes: every row retrieval stored for a package or an
 * environment. Its own module so the entity-identity helpers in
 * embedding_index.ts need not import the stores they are keys into.
 */

import type {
   DuckDBConnection,
   TransactionQueries,
} from "../../storage/duckdb/DuckDBConnection";
import { deleteEngineRowsIn } from "./catalog_store";
import {
   deleteEnvironmentSourceSummaries,
   deletePackageSourceSummaries,
} from "./source_summaries";

/**
 * Remove a deleted package's rows: the engine's tables (its catalog, LLM
 * output, vectors and stored values), the tables an earlier release's index
 * wrote (cached embeddings and keyphrases, which nothing reads or writes
 * now), and its source summaries. The stored values are warehouse data, so
 * they must not outlive the package.
 *
 * One transaction, so a failure leaves all of the rows or none. With `within`,
 * the caller's own transaction (the one deleting the package's row) carries
 * it instead, and the purge commits or rolls back with that delete.
 */
export async function deletePackageEmbeddings(
   db: DuckDBConnection,
   environmentName: string,
   packageName: string,
   within?: TransactionQueries,
): Promise<void> {
   const purge = async (tx: TransactionQueries) => {
      // First: these hold warehouse values, the rest only model text.
      await deleteEngineRowsIn(tx, environmentName, packageName);
      await tx.run(
         `DELETE FROM entity_embeddings
          WHERE environment_name = ? AND package_name = ?`,
         [environmentName, packageName],
      );
      await tx.run(
         `DELETE FROM entity_keyphrases
          WHERE environment_name = ? AND package_name = ?`,
         [environmentName, packageName],
      );
      await deletePackageSourceSummaries(tx, environmentName, packageName);
   };
   await (within ? purge(within) : db.transaction(purge));
}

/** Remove a deleted environment's rows from the same tables, in one transaction. */
export async function deleteEnvironmentEmbeddings(
   db: DuckDBConnection,
   environmentName: string,
   within?: TransactionQueries,
): Promise<void> {
   const purge = async (tx: TransactionQueries) => {
      await deleteEngineRowsIn(tx, environmentName);
      await tx.run(`DELETE FROM entity_embeddings WHERE environment_name = ?`, [
         environmentName,
      ]);
      await tx.run(`DELETE FROM entity_keyphrases WHERE environment_name = ?`, [
         environmentName,
      ]);
      await deleteEnvironmentSourceSummaries(tx, environmentName);
   };
   await (within ? purge(within) : db.transaction(purge));
}
