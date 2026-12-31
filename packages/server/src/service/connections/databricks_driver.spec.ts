// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DatabricksConnection } from "@malloydata/db-databricks";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as http from "http";
import * as https from "https";
import { createRequire } from "module";
import * as net from "net";
import * as path from "path";
import { streamDatabricksRows } from "../materialization/run/databricks_build_session";
// The module every Databricks connection is built through.
import "./connection";
import { checkServerCertificates, databricksDriver } from "./databricks_driver";
import { DATABRICKS } from "./types/databricks";

type ConnectionOptions = ConstructorParameters<
   typeof databricksDriver.connections.HttpConnection
>[0];

/** The agent the driver makes for a connection opened with `options`. */
async function agentFor(options: Partial<ConnectionOptions> = {}) {
   const client = new databricksDriver.DBSQLClient({
      logger: { log: () => undefined },
   });
   const connection = new databricksDriver.connections.HttpConnection(
      { host: "127.0.0.1", port: 443, path: "/", https: true, ...options },
      client,
   );
   return { connection, agent: await connection.getAgent() };
}

describe("the Databricks driver's HTTPS agent", () => {
   it("is one agent per connection, with the TLS options that Publisher sets", async () => {
      const { connection, agent } = await agentFor();
      expect(agent).toBeInstanceOf(https.Agent);
      expect((agent as https.Agent).options.rejectUnauthorized).toBe(true);
      expect(await connection.getAgent()).toBe(agent);
   });

   it("keeps the driver's other options", async () => {
      const { agent } = await agentFor({ socketTimeout: 1234 });
      expect((agent as https.Agent).options).toMatchObject({
         keepAlive: true,
         minVersion: "TLSv1.2",
         timeout: 1234,
      });
   });

   it("is the copy Malloy's connector loads", () => {
      const connector = createRequire(
         createRequire(import.meta.url).resolve("@malloydata/db-databricks"),
      )("@databricks/sql") as typeof databricksDriver;
      expect(connector.DBSQLClient).toBe(databricksDriver.DBSQLClient);
   });

   it("is set wherever a connection is built", () => {
      // This spec loads the driver itself, so only the source shows it.
      const connection = fs.readFileSync(
         path.join(import.meta.dir, "connection.ts"),
         "utf8",
      );
      expect(connection).toContain('import "./databricks_driver";');
   });

   type Driver = typeof databricksDriver;

   it.each([
      ["no agent", undefined],
      ["an agent of another kind", new http.Agent()],
   ])("refuses %s for an HTTPS connection without a proxy", async (_, made) => {
      class Changed {
         constructor(readonly options: { https: boolean; proxy?: object }) {}
         async getAgent() {
            return made;
         }
      }
      checkServerCertificates(
         { connections: { HttpConnection: Changed } } as unknown as Driver,
         class {},
      );
      await expect(new Changed({ https: true }).getAgent()).rejects.toThrow(
         "made no https.Agent",
      );
      expect(await new Changed({ https: false }).getAgent()).toBe(made);
      expect(await new Changed({ https: true, proxy: {} }).getAgent()).toBe(
         made,
      );
   });

   it.each([
      ["no connections", {}],
      ["no HttpConnection", { connections: {} }],
      [
         "no getAgent",
         { connections: { HttpConnection: class HttpConnection {} } },
      ],
   ])("refuses to connect with a driver that has %s", async (_, shape) => {
      class DBSQLClient {
         async connect() {
            return "connected";
         }
      }
      checkServerCertificates(
         { DBSQLClient, ...shape } as unknown as Driver,
         class {},
      );
      await expect(new DBSQLClient().connect()).rejects.toThrow(
         "the installed @databricks/sql driver",
      );
   });

   it("does not throw for a driver that has no client either", () => {
      expect(() =>
         checkServerCertificates({} as unknown as Driver, class {}),
      ).not.toThrow();
   });

   it("refuses both paths to a workspace when the driver has no getAgent, sending nothing", async () => {
      let reached = 0;
      const listener = net.createServer((socket) => {
         reached++;
         socket.destroy();
      });
      await new Promise<void>((done) =>
         listener.listen(0, "127.0.0.1", () => done()),
      );
      const { port } = listener.address() as net.AddressInfo;
      // The driver appends its own port, which the `?` keeps out of the way.
      const config = {
         host: `127.0.0.1:${port}?`,
         path: "/sql/1.0/warehouses/w",
         token: "made-up-token",
      };
      const { HttpConnection } = databricksDriver.connections;
      const { getAgent } = HttpConnection.prototype;
      const { connect } = databricksDriver.DBSQLClient.prototype;
      try {
         HttpConnection.prototype.getAgent = undefined as never;
         // Without the connector's own refusal, `connect`'s still holds.
         checkServerCertificates(databricksDriver, class {});
         await expect(
            new DatabricksConnection("dbx", config).runSQL("SELECT 1"),
         ).rejects.toThrow("@databricks/sql");
         await expect(
            streamDatabricksRows(config, "SELECT 1").next(),
         ).rejects.toThrow("@databricks/sql");
         expect(reached).toBe(0);

         // The same connection does reach the listener with the driver as it is.
         HttpConnection.prototype.getAgent = getAgent;
         databricksDriver.DBSQLClient.prototype.connect = connect;
         await expect(
            streamDatabricksRows(config, "SELECT 1").next(),
         ).rejects.toThrow();
         expect(reached).toBeGreaterThan(0);
      } finally {
         HttpConnection.prototype.getAgent = getAgent;
         databricksDriver.DBSQLClient.prototype.connect = connect;
         await new Promise((done) => listener.close(done));
      }
   });
});

describe("the driver's `proxy` option", () => {
   it("is passed by neither path to a workspace", () => {
      const entry = DATABRICKS.coreEntry(
         {
            name: "dbx",
            type: "databricks",
            databricksConnection: {
               host: "h",
               path: "/p",
               token: "t",
               oauthClientId: "i",
               oauthClientSecret: "s",
               defaultCatalog: "c",
               defaultSchema: "d",
               setupSQL: "SELECT 1",
               proxy: { host: "p", port: 1 },
            },
         } as never,
         "",
      );
      expect(Object.keys(entry).sort()).toEqual([
         "defaultCatalog",
         "defaultSchema",
         "host",
         "is",
         "oauthClientId",
         "oauthClientSecret",
         "path",
         "setupSQL",
         "token",
      ]);
      // The build session names each option that it passes to `connect`.
      const session = fs.readFileSync(
         path.join(
            import.meta.dir,
            "../materialization/run/databricks_build_session.ts",
         ),
         "utf8",
      );
      expect(session).toContain("await client.connect({");
      expect(session).not.toMatch(/proxy/i);
   });
});
