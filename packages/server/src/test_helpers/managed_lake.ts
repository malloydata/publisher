// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A managed DuckLake `credible` on local files, as an environment sees it: the
 * connection that models name, and the destination that extracts are written to.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { MalloyConfig } from "@malloydata/malloy";
import * as path from "path";
import type { components } from "../api";
import {
   managedSchemas,
   recordConnectionType,
} from "../service/connections/connection_type";
import { recordManagedScope } from "../service/connections/types/ducklake_catalog";
import { snapshotsChangingTables } from "../service/materialization/run/extract_catalog";

const catalog = {
   postgresConnection: { host: "catalog.test", port: 5432, databaseName: "l" },
};

/** Its files are under `folder`, which the caller deletes after `close`. */
export async function managedLake(folder: string) {
   const lake = path.join(folder, "data") + "/";
   const destination = new DuckDBConnection(
      "lake",
      path.join(folder, "dest.duckdb"),
   );
   await destination.runSQL("INSTALL ducklake");
   await destination.runSQL("LOAD ducklake");
   await destination.runSQL(
      `ATTACH 'ducklake:${path.join(folder, "meta.ducklake")}' AS credible (DATA_PATH '${lake}')`,
   );
   await destination.runSQL("CREATE SCHEMA credible.extracts");
   const destinations = new MalloyConfig({ connections: {} });
   destinations.wrapConnections(() => ({
      lookupConnection: async () => destination,
   }));
   const managed = recordConnectionType(
      new DuckDBConnection("credible", path.join(folder, "managed.duckdb")),
      "ducklake",
      {
         managed: true,
         schemas: managedSchemas(),
         config: {
            name: "credible",
            type: "ducklake",
            managed: true,
            ducklakeConnection: { catalog, storage: { bucketUrl: lake } },
         },
      },
   );
   // Opened first: a scope is recorded on the instance the connection holds.
   await managed.runSQL("SELECT 1");
   recordManagedScope(managed, "credible", [`${lake}main/`]);
   const configured = {
      name: "credible",
      type: "ducklake",
      ducklakeConnection: {
         catalog,
         storage: { bucketUrl: lake },
         destinationSchema: "extracts",
      },
   } as components["schemas"]["Connection"];
   return {
      managed,
      /** What `ExtractEnvironment` says of the destination. */
      extracts: {
         snapshotsChangingTables,
         destinations: () => [configured] as never,
         destinationConfig: () => destinations,
      },
      async close() {
         await managed.close();
         await destination.close();
      },
   };
}
