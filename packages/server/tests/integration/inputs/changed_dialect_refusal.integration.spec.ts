// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version whose connection is now another kind of database is
 * refused until the connection is set back or the version is published again,
 * also where breaks are only reported (docs/inputs.md, §2). Through a real
 * server: a query over REST and MCP, a report's tile, the SQL that a compile
 * shows, and after a restart. What reads another connection answers. A package with
 * no version is refused the same, by the settings as they come, until it is set back.
 *
 * Nothing listens where the changed connection leads: what is refused is
 * refused by the settings alone.
 */

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import {
   getFreePort,
   type SpawnedServer,
   spawnServer,
   tempDir,
   writeSourcePackage,
} from "../../harness/spawn_server";

setDefaultTimeout(120_000);

const ENV = "e";
const VERSIONED = "shop";
const UNVERSIONED = "folder";
const FILES = {
   "shop.malloy": `source: orders is warehouse.table('orders') extend {
   measure: n is count()
}
source: by_sql is warehouse.sql("SELECT id FROM orders") extend {
   measure: n is count()
}
source: other is elsewhere.table('orders') extend {
   measure: n is count()
}
`,
   "report.malloy": `## artifact { layout=grid tiles=["of_orders", "of_other"] }
import "shop.malloy"
query: of_orders is orders -> { aggregate: n }
query: of_other is other -> { aggregate: n }
`,
};
const duckdb = {
   type: "duckdb",
   duckdbConnection: {
      setupSQL: "CREATE TABLE IF NOT EXISTS orders AS SELECT 1 AS id;",
   },
};
const ANSWERS = { status: 200, body: { result: '[{"n":1}]' } };
const refusedWith = (repair: string) => ({
   status: 409,
   body: {
      reason: "SOURCE_REFUSED",
      message: expect.stringContaining(repair),
      finding: { code: "load-table-unreadable", cause: "connection" },
   },
});

describe.each([
   ["refuseOnDrift is off", VERSIONED, { PUBLISHER_REFUSE_ON_DRIFT: "false" }],
   ["inputs.policy is host", VERSIONED, { PUBLISHER_INPUTS_POLICY: "host" }],
   ["the package has no version", UNVERSIONED, {}],
])("a connection of another kind, where %s", (_name, PKG, policy) => {
   const isVersion = PKG === VERSIONED;
   const REFUSED = refusedWith(
      isVersion
         ? "Set the connection back to the kind of database that the version was published on, and the version answers again with no reload. Or publish a new version"
         : "Set the connection back to the kind of database that the package was loaded on, and the package answers again with no reload. Or change its files to fit the new database, and reload the package",
   );
   const root = tempDir("changed-dialect-");
   const source = writeSourcePackage(VERSIONED, FILES);
   let postgres: object;
   let server: SpawnedServer;

   const boot = async (warehouse: object) => {
      server = await spawnServer({
         serverRoot: root.dir,
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true", ...policy },
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: [{ name: VERSIONED, location: source.dir }],
                  connections: [
                     { name: "warehouse", ...warehouse },
                     { name: "elsewhere", ...duckdb },
                  ],
               },
            ],
         },
      });
      await server.waitUntilServing(90_000);
   };
   const ask = async (path: string, body?: object, method = "POST") => {
      const res = await fetch(`${server.baseUrl}${path}`, {
         ...(body && {
            method,
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
         }),
      });
      return {
         status: res.status,
         body: (await res.json()) as Record<string, unknown>,
      };
   };
   const model = (file: string) =>
      `/api/v0/environments/${ENV}/packages/${PKG}/models/${file}`;
   const query = (text: string, file = "shop.malloy") =>
      ask(`${model(file)}/query`, { query: text, compactJson: true });
   const shownSql = async () => {
      const { body } = await ask(`${model("shop.malloy")}/compile`, {
         source: "run: orders -> { select: id }",
         includeSql: true,
      });
      return body.sql;
   };
   const overMcp = async () => {
      const client = new Client({ name: "spec", version: "1.0.0" });
      await client.connect(
         new StreamableHTTPClientTransport(
            new URL(`http://127.0.0.1:${server.mcpPort}/mcp`),
         ),
      );
      try {
         const { isError = false, content } = await client.callTool({
            name: "execute_query",
            arguments: {
               environmentName: ENV,
               packageName: PKG,
               modelPath: "shop.malloy",
               query: "run: orders -> { aggregate: n }",
            },
         });
         return { isError, text: JSON.stringify(content) };
      } finally {
         await client.close();
      }
   };
   const change = async (to: object) => {
      const path = `/api/v0/environments/${ENV}/connections/warehouse`;
      expect(await ask(path, to, "PATCH")).toMatchObject({ status: 200 });
   };
   const refusedSources = async () => {
      const { body } = await ask("/api/v0/status");
      expect(body.loadErrors ?? []).toEqual([]);
      const degraded = (body.degraded ?? []) as {
         refused: { source: string }[];
      }[];
      return degraded.flatMap(({ refused }) => refused.map((r) => r.source));
   };

   const expectAnswers = async () => {
      for (const source of ["orders", "by_sql", "other"]) {
         expect(
            await query(`run: ${source} -> { aggregate: n }`),
         ).toMatchObject(ANSWERS);
      }
      expect(await query("run: of_orders", "report.malloy")).toMatchObject(
         ANSWERS,
      );
      expect(await overMcp()).toMatchObject({ isError: false });
      expect(await shownSql()).toContain("SELECT");
      expect(await refusedSources()).toEqual([]);
   };
   const expectRefused = async () => {
      for (const source of ["orders", "by_sql"]) {
         expect(
            await query(`run: ${source} -> { aggregate: n }`),
         ).toMatchObject(REFUSED);
      }
      expect(await query("run: of_orders", "report.malloy")).toMatchObject(
         REFUSED,
      );
      expect(await overMcp()).toEqual({
         isError: true,
         text: expect.stringContaining("Set the connection back"),
      });
      expect(await shownSql()).toBeUndefined();
      // The rest of the same files.
      expect(await query("run: other -> { aggregate: n }")).toMatchObject(
         ANSWERS,
      );
      expect(await query("run: of_other", "report.malloy")).toMatchObject(
         ANSWERS,
      );
      if (isVersion) {
         expect(await refusedSources()).toEqual(
            expect.arrayContaining(["by_sql", "orders"]),
         );
      }
      // A package with no version is listed under `loadErrors`, as one that is stale.
      expect(await ask("/health/readiness?strict=true")).toMatchObject({
         status: isVersion ? 200 : 503,
      });
      expect(await ask("/health/readiness")).toMatchObject({ status: 200 });
   };

   beforeAll(async () => {
      postgres = {
         type: "postgres",
         postgresConnection: {
            host: "127.0.0.1",
            port: await getFreePort(),
            databaseName: "d",
            userName: "u",
            password: "p",
         },
      };
      await boot(duckdb);
      if (isVersion) return;
      const folder = path.join(root.dir, "publisher_data", ENV, PKG);
      fs.mkdirSync(folder, { recursive: true });
      for (const [file, text] of Object.entries({
         ...FILES,
         "publisher.json": JSON.stringify({ name: PKG }),
      })) {
         fs.writeFileSync(path.join(folder, file), text);
      }
      const packages = `/api/v0/environments/${ENV}/packages`;
      expect(await ask(packages, { name: PKG })).toMatchObject({ status: 200 });
   });
   afterAll(async () => {
      await server?.stop();
      root.cleanup();
      source.cleanup();
   });

   it("refuses what reads it, a version also after a restart, and answers once it is set back", async () => {
      await expectAnswers();
      await change(postgres);
      await expectRefused();
      if (isVersion) {
         await server.stop();
         await boot(postgres);
         await expectRefused();
      }
      await change(duckdb);
      await expectAnswers();
   });
});
