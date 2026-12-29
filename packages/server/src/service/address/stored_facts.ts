// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a stored table's address reads of its package version, as plain data:
 * enough to compute the address again with no plan, no compile and no
 * database.
 *
 * Kept apart, because each is read when the address is computed:
 *
 * - the connection's identity, so an address always follows the connection
 *   as it is configured now. Facts hold none, nor a digest or a credential;
 * - the environment and package names;
 * - the table fold, which is decided over a whole plan
 *   (plan/addressing.ts, `foldDistinctTableNames`).
 *
 * Facts belong to one version: they hold its package files' hashes, or its
 * id, and its upstream tables' types.
 */

import type { SourceColumnRead } from "./source_column_reads";
import {
   storedTextAddress,
   upstreamFold,
   type PackageFileInput,
   type StoredText,
   type UpstreamColumns,
} from "./stored_address";

/** One input a table's build reads. */
interface UpstreamFact {
   read: SourceColumnRead;
   /** The types of the columns read; absent where the input has none to read. */
   found?: { columns: UpstreamColumns; dialect?: string };
}

/** One stored table's facts. JSON keeps them exactly. */
export interface StoredTableFacts {
   connectionName: string;
   text: StoredText;
   upstream: readonly UpstreamFact[];
   packageFiles?: readonly PackageFileInput[];
   /** Stands for the package files, as `StoredAddressInput.versionId` does. */
   versionId?: string;
   readsOriginals?: true;
}

/** The address of the table `facts` describe, on its connection as it is now. */
export function storedAddressOfFacts(
   facts: StoredTableFacts,
   at: {
      environmentName: string;
      packageName: string;
      /** The `storedIdentity/1` of `facts.connectionName`. */
      connectionIdentity: string;
      /** For its epoch: the connection's type (`bigquery`), as a load's plan names it. */
      dialect: string;
      tableFold?: string;
   },
): string {
   const { upstream, ...rest } = facts;
   const found = new Map(upstream.map((u) => [u.read, u.found]));
   return storedTextAddress({
      ...rest,
      ...at,
      upstream: upstreamFold([...found.keys()], (read) => found.get(read)),
   });
}
