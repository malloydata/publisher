// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { SQLServerConnection } from "@malloydata/db-sqlserver";
import { getConnectionTypeDef } from "@malloydata/malloy/connection";
import type { components } from "../../api";
import { buildEnvironmentMalloyConfig } from "./connection";
import {
   EnvironmentSQLServerConnection,
   sqlserverConfigFromEntry,
} from "./sqlserver_connection";

type ApiConnection = components["schemas"]["Connection"];

/** A SQL Server connection whose address refuses at once, should anything log in. */
function sqlserver(name: string): ApiConnection {
   return {
      name,
      type: "sqlserver",
      sqlserverConnection: {
         server: "127.0.0.1",
         port: 1,
         database: "wiring",
         user: "u",
         password: "p",
      },
   } as ApiConnection;
}

describe("an environment's SQL Server connection", () => {
   it("is the brokered connection, one per name, for a named lookup and for the default", async () => {
      const config = buildEnvironmentMalloyConfig(
         [sqlserver("mssql_wire"), sqlserver("mssql_other")],
         "/tmp",
      );
      try {
         const lookup = config.malloyConfig.connections;
         const named = await lookup.lookupConnection("mssql_wire");
         expect(named).toBeInstanceOf(EnvironmentSQLServerConnection);
         expect(await lookup.lookupConnection("mssql_wire")).toBe(named);
         // The first connection is the default: an unnamed lookup gets the
         // same brokered connection, not the registry's own.
         expect(await lookup.lookupConnection()).toBe(named);
         expect(await lookup.lookupConnection("mssql_other")).not.toBe(named);
      } finally {
         await config.releaseConnections();
      }
   });

   it("is closed when its environment's connections are released, and a statement after is refused", async () => {
      const config = buildEnvironmentMalloyConfig(
         [sqlserver("mssql_release")],
         "/tmp",
      );
      const connection =
         await config.malloyConfig.connections.lookupConnection(
            "mssql_release",
         );
      await config.releaseConnections();
      const err = await (connection as EnvironmentSQLServerConnection)
         .runRawSQL("SELECT 1")
         .catch((e: Error) => e);
      expect((err as Error).message).toBe(
         "Connection 'mssql_release' is closed",
      );
   });

   it("is built again, not served from the cache, after a release", async () => {
      const config = buildEnvironmentMalloyConfig(
         [sqlserver("mssql_clear")],
         "/tmp",
      );
      const lookup = config.malloyConfig.connections;
      const first = await lookup.lookupConnection("mssql_clear");
      await config.releaseConnections();
      const again = await lookup.lookupConnection("mssql_clear");
      expect(again).toBeInstanceOf(EnvironmentSQLServerConnection);
      expect(again).not.toBe(first);
      await config.releaseConnections().catch(() => undefined);
   });
});

describe("a SQL Server core entry's configuration", () => {
   it("is read as Malloy's own sqlserver factory reads it", async () => {
      const entry = {
         is: "sqlserver",
         server: "h,1500",
         port: 1500,
         instanceName: "i",
         database: "d",
         authentication: "azure-service-principal",
         user: "u",
         password: "p",
         clientId: "c",
         tenantId: "t",
         clientSecret: "s",
         encrypt: false,
         trustServerCertificate: true,
         hostNameInCertificate: "cert",
         applicationName: "app",
         readOnlyIntent: true,
         multiSubnetFailover: true,
         setupSQL: "SET NOCOUNT ON",
         requestTimeoutMs: 1234,
         poolMin: 0,
         poolMax: 9,
         // Of the wrong type, as a hand-written entry might be: both drop it.
         port_typo: "x",
         domain: 7,
      };
      const factory = getConnectionTypeDef("sqlserver")!.factory;
      const made = (await factory({
         name: "m",
         ...entry,
      } as never)) as SQLServerConnection;
      const factoryConfig = Object.fromEntries(
         Object.entries(
            (made as unknown as { config: Record<string, unknown> }).config,
         ).filter(([, v]) => v !== undefined),
      );
      expect(sqlserverConfigFromEntry(entry)).toEqual(factoryConfig);
   });
});
