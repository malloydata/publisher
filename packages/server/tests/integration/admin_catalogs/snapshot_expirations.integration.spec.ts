// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A snapshot expiration from the admin route down to a real DuckLake catalog,
 * sparing what this server holds, in process and on a booted server.
 *
 *   PUBLISHER_TEST_ADMIN_SUPERUSER="host=127.0.0.1 port=5432 user=postgres password=…"
 *
 * Skipped without it.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdirSync, mkdtempSync, readdirSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join } from "path";
import request from "supertest";
import type { components } from "../../../src/api";
import { createAdminApp } from "../../../src/routes/admin";
import { CatalogAdmin } from "../../../src/service/admin/catalog_admin";
import { buildEnvironmentMalloyConfig } from "../../../src/service/connections/connection";
import { Environment } from "../../../src/service/environment/environment";
import { Reclaimer } from "../../../src/service/materialization/run/reclaimer";
import {
   disposeTempStorage,
   openTempStorage,
   type TempStorage,
} from "../../../src/test_helpers/temp_storage";
import {
   getFreePort,
   spawnServer,
   writeSourcePackage,
} from "../../harness/spawn_server";
import { superuser, SUPERUSER } from "./superuser";

const DB = `admin_expiry_it_${process.pid}`;
const CATALOG = "ds_expiry";
const EXPIRATIONS = `/api/v0/catalogs/${CATALOG}/snapshot-expirations`;
const SNAPSHOTS = `/api/v0/catalogs/${CATALOG}/snapshots`;

describe.skipIf(!SUPERUSER)(
   "snapshot expirations against a real catalog",
   () => {
      const root = mkdtempSync(join(tmpdir(), "admin-expiry-"));
      let storage: TempStorage;
      let env: Environment;
      let admin: CatalogAdmin;
      let app: ReturnType<typeof createAdminApp>;
      let bound: number[] = [];

      beforeAll(async () => {
         await superuser(`DROP DATABASE IF EXISTS ${DB}`);
         await superuser(`CREATE DATABASE ${DB}`);
         const catalogDatabase = `${SUPERUSER} dbname=${DB}`;
         storage = await openTempStorage("admin-expiry-storage-", {
            id: "env-1",
            name: "e",
         });
         env = new Environment(
            "e",
            storage.envPath,
            buildEnvironmentMalloyConfig([], storage.envPath),
            [],
            [
               {
                  name: "lake",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog: {
                        postgresConnection: {
                           connectionString: catalogDatabase,
                        },
                        metadataSchema: CATALOG,
                     },
                  },
               } as components["schemas"]["Connection"],
            ],
         );
         (env as unknown as { packages: Map<string, unknown> }).packages.set(
            "sales",
            {
               getPackageName: () => "sales",
               getVersionId: () => undefined,
               getReadableManifestLocation: () => null,
               releaseConnections: async () => {},
               boundTables: () => ({
                  boundExtractEntries: () =>
                     bound.map((snapshot) => ({
                        sourceEntityId: "x",
                        physicalTableName: "materialized.orders__x__g2",
                        storageDestinationName: "lake",
                        extract: { generation: 2, snapshot },
                     })),
               }),
            },
         );
         const reclaimer = new Reclaimer({
            repository: () => storage.repo,
            host: { getLoadedEnvironments: () => [env] } as never,
            lifecycle: {} as never,
            dropManifestEntries: {} as never,
         });
         admin = new CatalogAdmin({ catalogDatabase }, undefined, (lake, fn) =>
            reclaimer.withSnapshotHolds(lake, fn),
         );
         app = createAdminApp(admin, null);
         mkdirSync(join(root, "data"));
         writeFileSync(join(root, "data", "rows.csv"), "id\n1\n2\n3\n");
         await admin.createCatalog({
            name: CATALOG,
            dataPath: join(root, "data"),
            schemas: ["materialized"],
            encrypted: false,
            dataInliningRowLimit: 0,
            fileDeletionGrace: "0 seconds",
         });
      });

      afterAll(async () => {
         await env?.closeAllConnections();
         if (storage) await disposeTempStorage(storage);
         rmSync(root, { recursive: true, force: true });
         await superuser(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
      });

      const put = (table: string) =>
         admin.putTable(
            CATALOG,
            "materialized",
            table,
            {
               source: { uri: join(root, "data", "rows.csv"), format: "csv" },
            },
            true,
         );
      const ids = async (limit = 1000): Promise<number[]> =>
         (await request(app).get(`${SNAPSHOTS}?limit=${limit}`)).body.map(
            (s: { id: number }) => s.id,
         );
      const files = (table: string): string[] =>
         (readdirSync(join(root, "data"), { recursive: true }) as string[])
            .filter((f) => f.includes(table) && f.endsWith(".parquet"))
            .sort();

      it("expires the listed snapshots the server holds none of, and a dropped generation's files with them", async () => {
         await put("orders__x__g1");
         await admin.deleteTable(CATALOG, "materialized", "orders__x__g1");
         await put("orders__x__g2");
         const [second] = await ids();
         bound = [second];
         await put("other");
         const listed = await ids();
         const [head] = listed;
         const live = files("orders__x__g2");
         expect(files("orders__x__g1")).not.toEqual([]);

         const done = await request(app)
            .post(EXPIRATIONS)
            .send({ snapshotIds: listed });

         expect([done.status, done.body.kept]).toEqual([
            200,
            [
               { snapshotId: head, reason: "latest" },
               { snapshotId: second, reason: "bound" },
            ],
         ]);
         // Ascending, where the listing is newest first.
         expect(done.body.expired).toEqual(
            listed.filter((id) => id !== head && id !== second).reverse(),
         );
         expect(await ids()).toEqual([head, second]);
         // Files this call retired go on a later one, past their grace.
         const again = await request(app)
            .post(EXPIRATIONS)
            .send({ snapshotIds: [second] });
         expect(again.body.filesDeleted).toBeGreaterThan(0);
         expect(files("orders__x__g1")).toEqual([]);
         expect(files("orders__x__g2")).toEqual(live);
      });

      it("reaches the oldest snapshot by listing again, unless a whole page has to stay", async () => {
         for (const table of ["p1", "p2", "p3", "p4"]) await put(table);
         const [head, newestHeld, ...older] = await ids();
         bound = [newestHeld];
         expect(older.length).toBeGreaterThan(3);
         const expirePage = async (limit: number): Promise<number[]> => {
            const done = await request(app)
               .post(EXPIRATIONS)
               .send({ snapshotIds: await ids(limit) });
            expect(done.status).toBe(200);
            return done.body.expired;
         };

         // Both on a page of two stay, so it never shows an older one.
         expect(await expirePage(2)).toEqual([]);
         expect(await ids(2)).toEqual([head, newestHeld]);
         for (const next of older) expect(await expirePage(3)).toEqual([next]);

         expect(await ids()).toEqual([head, newestHeld]);
      });

      it("expires nothing by id while a holder cannot be read, and still expires by cutoff", async () => {
         await put("later");
         const listed = await ids();
         env.hasAuthoritativeStorageDestinations = () => false;

         const refused = await request(app)
            .post(EXPIRATIONS)
            .send({ snapshotIds: listed });

         expect([refused.status, refused.body.reason]).toEqual([
            409,
            "SNAPSHOT_HOLDERS_UNREADABLE",
         ]);
         expect(refused.body.message).toContain("environment 'e'");
         expect(await ids()).toEqual(listed);
         const cutoff = await request(app).delete(
            `${SNAPSHOTS}?olderThan=${new Date().toISOString()}`,
         );
         expect(cutoff.status).toBe(200);
         expect(await ids()).toEqual([listed[0]]);
      });

      it("keeps, on a booted server, what a registered manifest names", async () => {
         const name = "ds_wired";
         await admin.createCatalog({
            name,
            dataPath: join(root, "wired"),
            schemas: ["materialized"],
            encrypted: false,
         });
         mkdirSync(join(root, "wired"), { recursive: true });
         const rows = join(root, "wired", "rows.csv");
         writeFileSync(rows, "id\n1\n");
         const manifest = join(root, "wired.json");
         writeFileSync(manifest, JSON.stringify({ entries: {} }));
         const source = writeSourcePackage("sales");
         const adminPort = await getFreePort();
         const server = await spawnServer({
            env: {
               PUBLISHER_ADMIN_PORT: String(adminPort),
               PUBLISHER_ADMIN_CATALOG_DATABASE: `${SUPERUSER} dbname=${DB}`,
            },
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: "e",
                     packages: [{ name: "sales", location: source.dir }],
                     connections: [],
                     storageDestinations: [
                        {
                           name: "lake",
                           type: "ducklake",
                           ducklakeConnection: {
                              catalog: {
                                 postgresConnection: {
                                    connectionString: `${SUPERUSER} dbname=${DB}`,
                                 },
                                 metadataSchema: name,
                              },
                              storage: { bucketUrl: join(root, "wired") },
                           },
                        },
                     ],
                  },
               ],
            },
         });
         try {
            await server.waitUntilServing();
            const bind = await fetch(
               `${server.baseUrl}/api/v0/environments/e/packages/sales`,
               {
                  method: "PATCH",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                     name: "sales",
                     manifestLocation: manifest,
                  }),
               },
            );
            expect(bind.status).toBe(200);
            const api = `http://127.0.0.1:${adminPort}/api/v0/catalogs/${name}`;
            const send = async (path: string, body?: unknown) => {
               const response = await fetch(`${api}${path}`, {
                  method: body ? "POST" : "PUT",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify(
                     body ?? {
                        source: { uri: rows, format: "csv" },
                     },
                  ),
               });
               expect(response.status).toBeLessThan(300);
               return response.json();
            };
            await send("/schemas/materialized/tables/orders__x__g1");
            const [second] = (await (
               await fetch(`${api}/snapshots`)
            ).json()) as { id: number }[];
            await send("/schemas/materialized/tables/other");
            writeFileSync(
               manifest,
               JSON.stringify({
                  entries: {
                     x: {
                        sourceEntityId: "x",
                        physicalTableName: "materialized.orders__x__g1",
                        storageDestinationName: "lake",
                        extract: { generation: 1, snapshot: second.id },
                     },
                  },
               }),
            );

            const done = (await send("/snapshot-expirations", {
               snapshotIds: [second.id],
            })) as { kept: unknown };

            expect(done.kept).toEqual([
               { snapshotId: second.id, reason: "stored" },
            ]);
         } finally {
            await server.stop();
            source.cleanup();
         }
      });
   },
);
