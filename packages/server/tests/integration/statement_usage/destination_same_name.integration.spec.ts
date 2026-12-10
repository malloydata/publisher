// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";

/**
 * A connection and a storage destination may share a name; they are two
 * namespaces. A statement on a connection is metered only when that
 * connection is `managed`: a destination that merely shares its name changes
 * nothing about it, and its catalog is never the record's.
 */

setDefaultTimeout(300_000);

type UsageRecord = Record<string, unknown>;

/** Every statement_usage record the server has logged, in order. */
function usageRecords(server: SpawnedServer): UsageRecord[] {
   const out: UsageRecord[] = [];
   for (const line of server.output().split("\n")) {
      // eslint-disable-next-line no-control-regex
      const clean = line.replace(/\x1b\[[0-9;]*m/g, "");
      const at = clean.indexOf("statement_usage {");
      if (at < 0) continue;
      out.push(JSON.parse(clean.slice(at + "statement_usage ".length)));
   }
   return out;
}

/** The records logged while `act` ran, once the log has caught up. */
async function recordsDuring(
   server: SpawnedServer,
   act: () => Promise<void>,
): Promise<UsageRecord[]> {
   const before = usageRecords(server).length;
   await act();
   await new Promise((resolve) => setTimeout(resolve, 300));
   return usageRecords(server).slice(before);
}

/** The rows a model query answers. */
async function query(server: SpawnedServer, malloy: string): Promise<unknown> {
   const res = await fetch(
      `${server.baseUrl}/api/v0/environments/e1/packages/pa/models/model.malloy/query`,
      {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query: malloy, compactJson: true }),
      },
   );
   const body = (await res.json()) as { result?: string; message?: string };
   if (!body.result)
      throw new Error(`${malloy}: ${res.status} ${body.message}`);
   return JSON.parse(body.result);
}

/**
 * A destination named `name` whose catalog is unreachable: nothing here reads
 * it, and a lookup by name needs only its config.
 */
function unreachableDestination(name: string) {
   return {
      name,
      type: "ducklake",
      ducklakeConnection: {
         catalog: {
            postgresConnection: {
               host: "catalog.invalid",
               port: 5432,
               databaseName: "lake",
               userName: "u",
               password: "p",
            },
            metadataSchema: "operator_catalog",
         },
         storage: { bucketUrl: "/tmp/never-used-lake" },
      },
   };
}

describe("statement_usage: an unmanaged connection named like a storage destination", () => {
   const pkg = writeSourcePackage("pa", {
      "model.malloy": 'source: s is lake.sql("SELECT 1 AS x")\n',
   });
   let server: SpawnedServer;

   beforeAll(async () => {
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: "e1",
                  packages: [{ name: "pa", location: pkg.dir }],
                  // A tenant's own DuckDB connection, not managed.
                  connections: [
                     {
                        name: "lake",
                        type: "duckdb",
                        duckdbConnection: {
                           setupSQL: "CREATE TABLE t AS SELECT 1 AS x",
                        },
                     },
                  ],
                  storageDestinations: [unreachableDestination("lake")],
               },
            ],
         },
         env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
      });
      await server.waitUntilServing(60_000);
   });

   afterAll(async () => {
      await server?.stop();
      pkg.cleanup();
   });

   it("a live query through the connection records nothing", async () => {
      const records = await recordsDuring(server, async () => {
         expect(await query(server, "run: s -> { select: x }")).toEqual([
            { x: 1 },
         ]);
      });
      expect(records).toEqual([]);
   });

   it("raw SQL on the connection records nothing", async () => {
      const records = await recordsDuring(server, async () => {
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/e1/connections/lake/sqlQuery`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ sqlStatement: "SELECT 1 AS x" }),
            },
         );
         expect(res.status).toBe(200);
      });
      expect(records).toEqual([]);
   });
});

/**
 * The hosted shape: a managed DuckLake connection view and a storage
 * destination share a name by design, and the connection is a billed path.
 * Its live statements are metered once each, with its own catalog.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */
const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!url)(
   "statement_usage: a managed connection named like a storage destination",
   () => {
      const catalog = `samename_${Math.random().toString(36).slice(2, 8)}`;
      const pkg = writeSourcePackage("pa", {
         "model.malloy": 'source: s is credible.sql("SELECT 1 AS x")\n',
      });
      const lake = tempDir("samename-lake-");
      let admin: PostgresConnection;
      let server: SpawnedServer;

      beforeAll(async () => {
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         await admin.runSQL(`CREATE DATABASE ${catalog}`);
         const parsed = new URL(url!);
         server = await spawnServer({
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: "e1",
                     packages: [{ name: "pa", location: pkg.dir }],
                     connections: [
                        {
                           name: "credible",
                           type: "ducklake",
                           managed: true,
                           ducklakeConnection: {
                              catalog: {
                                 postgresConnection: {
                                    host: parsed.hostname,
                                    port: Number(parsed.port || 5432),
                                    userName: decodeURIComponent(
                                       parsed.username,
                                    ),
                                    password: decodeURIComponent(
                                       parsed.password,
                                    ),
                                    databaseName: catalog,
                                 },
                                 metadataSchema: "view_catalog",
                              },
                              storage: { bucketUrl: lake.dir },
                              readOnly: false,
                           },
                        },
                     ],
                     storageDestinations: [unreachableDestination("credible")],
                  },
               ],
            },
            env: {},
         });
         await server.waitUntilServing(120_000);
      });

      afterAll(async () => {
         await server?.stop();
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${catalog} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close().catch(() => undefined);
         pkg.cleanup();
         lake.cleanup();
      });

      it("meters a live query through the connection once, with the connection's catalog", async () => {
         const records = await recordsDuring(server, async () => {
            expect(await query(server, "run: s -> { select: x }")).toEqual([
               { x: 1 },
            ]);
         });
         expect(records).toHaveLength(1);
         expect(records[0]).toMatchObject({
            surface: "serve",
            connection: "credible",
            catalog: "view_catalog",
            status: "ok",
         });
      });
   },
);
