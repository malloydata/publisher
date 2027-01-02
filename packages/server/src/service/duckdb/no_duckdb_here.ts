// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBInstance, DuckDBInstanceCache } from "@duckdb/node-api";

/**
 * From now on no DuckDB instance opens on this thread. A package-load worker calls
 * it as it starts: what needs DuckDB is asked of the main thread
 * (package/load/protocol.ts).
 */
export function refuseDuckDBHere(): void {
   const refuse = async (): Promise<never> => {
      throw new Error("A package-load worker opens no DuckDB instance.");
   };
   DuckDBInstance.create = refuse;
   DuckDBInstanceCache.prototype.getOrCreateInstance = refuse;
}
