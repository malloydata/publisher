// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   duckDBIsolationScopeKeyForTesting,
   onDuckDBInstanceOpened,
   openDuckDBInstances,
} from "../service/duckdb/duckdb_instance_sharing";

/**
 * The DuckDB instances opened from now on for the package folder `packagePath`.
 * Those of every other package are left out: a server opens its packages' sandboxes
 * when it gets to them, also after a publish has answered.
 */
export function sandboxesOpenedFor(packagePath: string): {
   /** How many were opened, closed again or not. */
   opened(): number;
   /** How many of them are open now. */
   open(): number;
   stop(): void;
} {
   const instances: unknown[] = [];
   const stop = onDuckDBInstanceOpened((connection) => {
      const scope = duckDBIsolationScopeKeyForTesting(connection);
      const [owner, root] = scope?.startsWith("[")
         ? (JSON.parse(scope) as string[])
         : [];
      if (owner !== "package" || root !== packagePath) return;
      const { shareKey } = connection as { shareKey: string };
      instances.push(
         (DuckDBConnection as unknown as { activeDBs: Record<string, unknown> })
            .activeDBs[shareKey],
      );
   });
   return {
      opened: () => instances.length,
      open: () =>
         openDuckDBInstances().filter(({ activeDB }) =>
            instances.includes(activeDB),
         ).length,
      stop,
   };
}
