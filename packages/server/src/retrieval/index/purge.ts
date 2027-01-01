// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The clean-up a delete owes: every row retrieval stored for a package or an
 * environment. Its own module so the entity-identity helpers in
 * embedding_index.ts need not import the stores they are keys into.
 */

import type { CatalogDatabase } from "../../service/server_root/environment_ports";
import type { TransactionQueries } from "../../storage/duckdb/DuckDBConnection";
import { deleteEngineRowsIn } from "./catalog_store";

/**
 * Remove a deleted package's rows. Stored values are the database's data, so
 * they must not outlive the package: the derived store's rows
 * (storage/derived_store.ts) go first, before the record of the package, and
 * no transaction holds both. A process that stops between the two loses rows
 * the next build makes again, and leaves no value behind.
 *
 * The tables in the records' database go in one transaction, so a failure
 * leaves all of their rows or none. With `within`, the caller's own
 * transaction (the one deleting the package's row) carries that delete.
 */
export async function deletePackageRows(
   catalog: CatalogDatabase,
   environmentName: string,
   packageName: string,
   within?: TransactionQueries,
): Promise<void> {
   await deleteRows(catalog, environmentName, packageName, within);
}

/** Remove a deleted environment's rows from the same places. */
export async function deleteEnvironmentRows(
   catalog: CatalogDatabase,
   environmentName: string,
   within?: TransactionQueries,
): Promise<void> {
   await deleteRows(catalog, environmentName, undefined, within);
}

async function deleteRows(
   catalog: CatalogDatabase,
   environmentName: string,
   packageName: string | undefined,
   within: TransactionQueries | undefined,
): Promise<void> {
   await catalog.getDerivedStore().deleteOwned(environmentName, packageName);
   const purge = (tx: TransactionQueries) =>
      deleteEngineRowsIn(tx, environmentName, packageName);
   await (within
      ? purge(within)
      : catalog.getDuckDbConnection().transaction(purge));
}
