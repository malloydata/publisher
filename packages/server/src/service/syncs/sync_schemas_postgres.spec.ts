// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// An environment creates the schema of each of its syncs in a real DuckLake
// catalog in Postgres, before the managed connection that reads it attaches:
// that connection scopes its storage credential to the schemas the catalog
// holds when it attaches.
//
// Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres the test may create
// and drop schemas in.
import { DuckDBInstance } from "@duckdb/node-api";
import type { DuckDBConnection as MalloyDuckDBConnection } from "@malloydata/db-duckdb";
import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { mkdirSync, mkdtempSync, rmSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../../api";
import { ConnectionController } from "../../controller/connection.controller";
import { logger } from "../../logger";
import { installSettings } from "../../test_helpers/settings_env";
import { startedStore } from "../../test_helpers/started_store";
import { Environment } from "../environment/environment";
import { EnvironmentStore } from "../server_root/environment_store";

type ApiConnection = components["schemas"]["Connection"];

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;

describe.skipIf(!PG_URL)(
   "an environment's sync schemas in a real catalog",
   () => {
      const root = mkdtempSync(join(tmpdir(), "sync-schemas-"));
      let pg: Client;
      let pgConn: {
         host: string;
         port: number;
         databaseName: string;
         userName: string;
         password: string;
      };
      let round = 0;
      let metadata: string;
      let dataPath: string;
      const open: Environment[] = [];

      beforeAll(async () => {
         const u = new URL(PG_URL!);
         pgConn = {
            host: u.hostname,
            port: Number(u.port || 5432),
            databaseName: u.pathname.slice(1),
            userName: decodeURIComponent(u.username),
            password: decodeURIComponent(u.password),
         };
         pg = new Client({ connectionString: PG_URL });
         await pg.connect();
      });

      afterEach(async () => {
         for (const env of open.splice(0)) await env.closeAllConnections();
         await pg.query(`DROP SCHEMA IF EXISTS "${metadata}" CASCADE`);
      });

      afterAll(async () => {
         await pg?.end();
         rmSync(root, { recursive: true, force: true });
      });

      /** A catalog of its own, which a writer outside the environment creates, as a host's would. */
      async function freshCatalog() {
         metadata = `sync_schemas_${process.pid}_${round++}`;
         dataPath = join(root, `data-${round}`) + "/";
         mkdirSync(dataPath, { recursive: true });
         await pg.query(`CREATE SCHEMA "${metadata}"`);
         const { w, close } = await openWriter();
         await w.run("CREATE TABLE c.main.seed AS SELECT 1 AS n");
         // The destination's own schema, which the managed connection reads beside main.
         await w.run("CREATE SCHEMA c.materialized");
         close();
      }

      async function openWriter() {
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pgConn.host} port=${pgConn.port} dbname=${pgConn.databaseName} user=${pgConn.userName} password=${pgConn.password}' AS c (DATA_PATH '${dataPath}', METADATA_SCHEMA '${metadata}')`,
         );
         return {
            w,
            close: () => {
               w.closeSync();
               instance.closeSync();
            },
         };
      }

      async function write(sql: string) {
         const { w, close } = await openWriter();
         try {
            await w.run(sql);
         } finally {
            close();
         }
      }

      const ducklake = () => ({
         catalog: { postgresConnection: pgConn, metadataSchema: metadata },
         storage: { bucketUrl: dataPath },
      });

      /** A managed connection reading the listed schemas, and the destination that writes the same catalog. */
      async function environment(
         readableSchemas: string[],
      ): Promise<Environment> {
         const path = mkdtempSync(join(root, "env-"));
         const env = await Environment.create(
            "sync_env",
            path,
            [
               {
                  name: "lake",
                  type: "ducklake",
                  managed: true,
                  ducklakeConnection: { ...ducklake(), readableSchemas },
               } as ApiConnection,
            ],
            [
               {
                  name: "dest",
                  type: "ducklake",
                  ducklakeConnection: {
                     ...ducklake(),
                     destinationSchema: "materialized",
                  },
               } as ApiConnection,
            ],
         );
         open.push(env);
         return env;
      }

      /** The schemas the catalog holds now besides the two it starts with, from its own metadata. */
      async function schemas(): Promise<string[]> {
         const rows = await pg.query(
            `SELECT schema_name FROM "${metadata}".ducklake_schema WHERE end_snapshot IS NULL AND schema_name NOT IN ('main', 'materialized') ORDER BY 1`,
         );
         return rows.rows.map((r) => r.schema_name as string);
      }

      async function lastSnapshot(): Promise<number> {
         const rows = await pg.query(
            `SELECT max(snapshot_id) AS id FROM "${metadata}".ducklake_snapshot`,
         );
         return Number(rows.rows[0].id);
      }

      /** Rows of a table, read through the environment's managed connection. */
      async function count(env: Environment, table: string): Promise<number> {
         const lake = (await env.getMalloyConnection(
            "lake",
         )) as MalloyDuckDBConnection;
         const result = await lake.runSQL(
            `SELECT count(*) AS n FROM lake.${table}`,
         );
         return Number(result.rows[0]?.n);
      }

      it("creates a sync's schema before its landing connection attaches, and the connection reads a table made in it", async () => {
         await freshCatalog();
         const env = await environment(["shop"]);
         expect(await schemas()).toEqual([]);

         await env.landSyncs(["shop"]);

         // Nothing has looked the connection up yet: the schema is there before any attach.
         expect(await schemas()).toEqual(["shop"]);
         await write(
            "CREATE TABLE c.shop.orders AS SELECT i AS id FROM range(7) t(i)",
         );
         expect(await count(env, "shop.orders")).toBe(7);
      });

      it("creates the schema of a sync a push adds to a live environment, and re-opens the connections to read it", async () => {
         await freshCatalog();
         const env = await environment(["shop", "late"]);
         await env.landSyncs(["shop"]);
         await write("CREATE TABLE c.shop.orders AS SELECT 1 AS id");
         expect(await count(env, "shop.orders")).toBe(1);
         const attached = env.getEnvironmentMalloyConfig();

         // The same push again changes nothing.
         await env.landSyncs(["shop"]);
         expect(env.getEnvironmentMalloyConfig()).toBe(attached);
         expect(await schemas()).toEqual(["shop"]);

         await env.landSyncs(["shop", "late"]);
         expect(await schemas()).toEqual(["late", "shop"]);
         expect(env.getEnvironmentMalloyConfig()).not.toBe(attached);
         await write(
            "CREATE TABLE c.late.events AS SELECT i FROM range(3) t(i)",
         );
         expect(await count(env, "late.events")).toBe(3);
         expect(await count(env, "shop.orders")).toBe(1);

         // And a repeat of the new list is a no-op too.
         const reopened = env.getEnvironmentMalloyConfig();
         await env.landSyncs(["shop", "late"]);
         expect(env.getEnvironmentMalloyConfig()).toBe(reopened);
      });

      it("leaves a schema that exists as it is", async () => {
         await freshCatalog();
         await write(
            "CREATE SCHEMA c.shop; CREATE TABLE c.shop.orders AS SELECT i AS id FROM range(5) t(i)",
         );
         const before = await pg.query(
            `SELECT schema_id, schema_uuid, begin_snapshot, path FROM "${metadata}".ducklake_schema WHERE schema_name = 'shop'`,
         );
         const snapshot = await lastSnapshot();
         const env = await environment(["shop"]);

         await env.landSyncs(["shop"]);

         expect(
            (
               await pg.query(
                  `SELECT schema_id, schema_uuid, begin_snapshot, path FROM "${metadata}".ducklake_schema WHERE schema_name = 'shop' AND end_snapshot IS NULL`,
               )
            ).rows,
         ).toEqual(before.rows);
         expect(await lastSnapshot()).toBe(snapshot);
         expect(await count(env, "shop.orders")).toBe(5);
      });

      it("counts a concurrent create by another replica as made, and both attach and read", async () => {
         await freshCatalog();
         const warn = spyOn(logger, "warn");
         try {
            const names = Array.from({ length: 6 }, (_, i) => `sync_${i}`);
            const [a, b] = await Promise.all([
               environment(names),
               environment(names),
            ]);
            await Promise.all([a.landSyncs(names), b.landSyncs(names)]);

            expect(
               warn.mock.calls.filter((args) =>
                  String(args[0]).includes("could not be created"),
               ),
            ).toEqual([]);
            // One schema each, whoever won.
            expect(await schemas()).toEqual([...names].sort());
            await write(
               names
                  .map((n) => `CREATE TABLE c.${n}.t AS SELECT 1 AS id`)
                  .join("; "),
            );
            for (const env of [a, b]) {
               for (const name of names) {
                  expect(await count(env, `${name}.t`)).toBe(1);
               }
            }
         } finally {
            warn.mockRestore();
         }
      });

      describe("through the store", () => {
         const ENV = "sync_store_env";
         let serverRoot: string;
         let store: EnvironmentStore | undefined;
         let restoreSettings: (() => void) | undefined;

         async function openStore(): Promise<EnvironmentStore> {
            restoreSettings?.();
            restoreSettings = installSettings({ cwd: serverRoot }).restore;
            store = startedStore(new EnvironmentStore(serverRoot));
            await store.finishedInitialization;
            return store;
         }

         async function closeStore() {
            if (!store) return;
            const current = store;
            store = undefined;
            for (const env of current.getLoadedEnvironments()) {
               await env.closeAllConnections();
            }
            await (
               current as unknown as {
                  storageManager: { close(): Promise<void> };
               }
            ).storageManager.close();
         }

         afterEach(async () => {
            await closeStore();
            restoreSettings?.();
            restoreSettings = undefined;
         });

         const body = (syncs: string[]) => ({
            name: ENV,
            connections: [
               {
                  name: "lake",
                  type: "ducklake",
                  managed: true,
                  ducklakeConnection: {
                     ...ducklake(),
                     readableSchemas: ["shop", "late"],
                  },
               },
            ],
            storageDestinations: [
               {
                  name: "dest",
                  type: "ducklake",
                  ducklakeConnection: {
                     ...ducklake(),
                     destinationSchema: "materialized",
                  },
               },
            ],
            syncs: syncs.map((name) => ({
               name,
               source: "builtin:url",
               package: "shop",
            })),
         });

         it("makes the schema when an environment loads with a sync, when a push adds one, and again after a restart", async () => {
            await freshCatalog();
            serverRoot = mkdtempSync(join(root, "server-"));
            const current = await openStore();

            await current.addEnvironment(body(["shop"]) as never);
            expect(await schemas()).toEqual(["shop"]);

            await current.updateEnvironment(ENV, {
               name: ENV,
               syncs: [
                  { name: "shop", source: "builtin:url", package: "shop" },
                  { name: "late", source: "builtin:url", package: "shop" },
               ],
            } as never);
            expect(await schemas()).toEqual(["late", "shop"]);

            // A schema lost while the server was down is made again by the restore.
            await closeStore();
            await write("DROP SCHEMA c.late CASCADE");
            expect(await schemas()).toEqual(["shop"]);
            await openStore();
            expect(await schemas()).toEqual(["late", "shop"]);
         });

         it("accepts removing a sync, which deletes its secrets and leaves the tables it landed", async () => {
            await freshCatalog();
            serverRoot = mkdtempSync(join(root, "server-"));
            const current = await openStore();
            await current.addEnvironment({
               ...body(["shop"]),
               syncs: [
                  {
                     name: "shop",
                     source: "builtin:url",
                     package: "shop",
                     secrets: { token: "SECRET-TOKEN-1" },
                  },
               ],
            } as never);
            await write(
               "CREATE TABLE c.shop.orders AS SELECT i AS id FROM range(4) t(i)",
            );

            await current.updateEnvironment(ENV, {
               name: ENV,
               syncs: [],
            } as never);

            expect(await current.syncs.list(ENV)).toEqual([]);
            const rows = await current.storageManager
               .getDuckDbConnection()
               .all<{ n: number }>("SELECT count(*) AS n FROM syncs");
            expect(Number(rows[0].n)).toBe(0);
            const tables = await pg.query(
               `SELECT table_name FROM "${metadata}".ducklake_table WHERE end_snapshot IS NULL AND table_name = 'orders'`,
            );
            expect(tables.rows).toHaveLength(1);
            expect(await schemas()).toEqual(["shop"]);
         });

         it("makes the schema when a connection write brings the first connection that lists it", async () => {
            await freshCatalog();
            serverRoot = mkdtempSync(join(root, "server-"));
            const current = await openStore();
            const { connections, ...withoutConnection } = body(["shop"]);
            await current.addEnvironment(withoutConnection as never);
            expect(await schemas()).toEqual([]);

            const controller = new ConnectionController(current);
            await controller.addConnection(ENV, "lake", {
               ...connections[0],
               ducklakeConnection: {
                  ...connections[0].ducklakeConnection,
                  readableSchemas: ["shop"],
               },
            } as never);
            expect(await schemas()).toEqual(["shop"]);

            // An edit that lists another sync's schema makes it too.
            await current.updateEnvironment(ENV, {
               name: ENV,
               syncs: [
                  { name: "shop", source: "builtin:url", package: "shop" },
                  { name: "late", source: "builtin:url", package: "shop" },
               ],
            } as never);
            expect(await schemas()).toEqual(["shop"]);
            await controller.updateConnection(ENV, "lake", {
               ducklakeConnection: {
                  ...ducklake(),
                  readableSchemas: ["shop", "late"],
               },
            } as never);
            expect(await schemas()).toEqual(["late", "shop"]);
         });
      });
   },
);
