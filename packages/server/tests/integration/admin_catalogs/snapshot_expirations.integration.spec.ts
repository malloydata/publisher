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
import { createAdminApp } from "../../../src/routes/admin";
import { CatalogAdmin } from "../../../src/service/admin/catalog_admin";
import { attachDuckLakeReadWrite } from "../../../src/service/connections/connection";
import { tagCommitSql } from "../../../src/service/materialization/domain/extract_snapshots";
import { createIsolatedBuildSession } from "../../../src/service/materialization/run/materialization_build_session";
import {
   getFreePort,
   spawnServer,
   writeSourcePackage,
} from "../../harness/spawn_server";
import { superuser, SUPERUSER } from "./superuser";

const DB = "admin_expiry_int";
const CATALOG = "ds_expiry";
const SNAPSHOTS = `/api/v0/catalogs/${CATALOG}/snapshots`;
const EXPIRATIONS = `/api/v0/catalogs/${CATALOG}/snapshot-expirations`;
const ADDRESS = "orders__x0123456789abcdef";

describe.skipIf(!SUPERUSER)(
   "snapshot expirations against a real catalog",
   () => {
      const root = mkdtempSync(join(tmpdir(), "admin-expiry-"));
      const catalogDatabase = `${SUPERUSER} dbname=${DB}`;
      let admin: CatalogAdmin;
      let serving: ReturnType<typeof createAdminApp>;
      let adminOnly: ReturnType<typeof createAdminApp>;

      beforeAll(async () => {
         await superuser(`DROP DATABASE IF EXISTS ${DB}`);
         await superuser(`CREATE DATABASE ${DB}`);
         admin = new CatalogAdmin({ catalogDatabase }, "serving");
         serving = createAdminApp(admin, null);
         adminOnly = createAdminApp(
            new CatalogAdmin({ catalogDatabase }, "admin-only"),
            null,
         );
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
         rmSync(root, { recursive: true, force: true });
         await superuser(`DROP DATABASE IF EXISTS ${DB} WITH (FORCE)`);
      });

      /** Run `sql` on `catalog` as generation `generation`'s commit, as a build does. */
      async function commit(
         catalog: string,
         generation: number,
         sql: string,
      ): Promise<void> {
         const { session, dispose } = createIsolatedBuildSession("expiry_spec");
         try {
            await attachDuckLakeReadWrite(session, catalog, {
               catalog: {
                  postgresConnection: { connectionString: catalogDatabase },
                  metadataSchema: catalog,
               },
            } as Parameters<typeof attachDuckLakeReadWrite>[2]);
            for (const statement of [
               "BEGIN TRANSACTION",
               sql,
               tagCommitSql(catalog, ADDRESS, generation),
               "COMMIT",
            ]) {
               await session.runSQL(statement);
            }
         } finally {
            await dispose();
         }
      }

      const table = (catalog: string, n: number) =>
         `${catalog}.materialized.${ADDRESS}__g${n}`;
      const ids = async (): Promise<number[]> =>
         (await request(serving).get(`${SNAPSHOTS}?limit=1000`)).body.map(
            (s: { id: number }) => s.id,
         );
      const expire = async (
         app: ReturnType<typeof createAdminApp>,
         snapshotIds: number[],
      ) => {
         const done = await request(app)
            .post(EXPIRATIONS)
            .send({ snapshotIds });
         expect(done.status).toBe(200);
         return done.body;
      };
      const files = (name: string): string[] =>
         (readdirSync(join(root, "data"), { recursive: true }) as string[])
            .filter((f) => f.includes(name) && f.endsWith(".parquet"))
            .sort();

      it("keeps every generation's snapshot on a serving listener, and on an admin-only one each live table's newest", async () => {
         await commit(
            CATALOG,
            1,
            `CREATE TABLE ${table(CATALOG, 1)} AS SELECT 1::BIGINT AS id`,
         );
         const [dropped] = await ids();
         await admin.deleteTable(CATALOG, "materialized", `${ADDRESS}__g1`);
         await commit(
            CATALOG,
            2,
            `CREATE TABLE ${table(CATALOG, 2)} AS SELECT 2::BIGINT AS id`,
         );
         const [superseded] = await ids();
         await commit(
            CATALOG,
            3,
            `INSERT INTO ${table(CATALOG, 2)} VALUES (3)`,
         );
         const [newest] = await ids();
         await admin.putTable(
            CATALOG,
            "materialized",
            "other",
            {
               source: { uri: join(root, "data", "rows.csv"), format: "csv" },
            },
            true,
         );
         const listed = await ids();
         const [head] = listed;
         const live = files(`${ADDRESS}__g2`);
         expect(files(`${ADDRESS}__g1`)).not.toEqual([]);
         const tagged = [newest, superseded, dropped];
         const kept = (snapshotId: number) => ({
            snapshotId,
            reason: "EXTRACT_GENERATION",
         });

         const first = await expire(serving, [...listed, head + 100]);

         expect(first.kept).toEqual([
            { snapshotId: head, reason: "LATEST" },
            ...tagged.map(kept),
         ]);
         expect(first.notFound).toEqual([head + 100]);
         // Ascending, where the listing is newest first.
         expect(first.expired).toEqual(
            listed
               .filter((id) => id !== head && !tagged.includes(id))
               .reverse(),
         );
         expect(await ids()).toEqual([head, ...tagged]);
         expect(files(`${ADDRESS}__g1`)).not.toEqual([]);

         const second = await expire(adminOnly, await ids());

         expect(second.expired).toEqual([dropped, superseded]);
         expect(second.kept).toEqual([
            { snapshotId: head, reason: "LATEST" },
            kept(newest),
         ]);
         // Files this call retired go on a later one, past their grace.
         const again = await expire(adminOnly, [newest]);
         expect(again.filesDeleted).toBeGreaterThan(0);
         expect(files(`${ADDRESS}__g1`)).toEqual([]);
         expect(files(`${ADDRESS}__g2`)).toEqual(live);
      });

      it("keeps, on a booted server, what a version published during the expiry binds", async () => {
         const name = "ds_wired";
         const data = join(root, "wired");
         mkdirSync(data);
         await admin.createCatalog({
            name,
            dataPath: data,
            schemas: ["materialized"],
            encrypted: false,
         });
         const source = writeSourcePackage("sales");
         const next = writeSourcePackage("sales", {
            "publisher.json": JSON.stringify({
               name: "sales",
               version: "2.0.0",
            }),
            "first.malloy":
               'source: first_source is duckdb.sql("SELECT 2 as n")\n',
         });
         const adminPort = await getFreePort();
         const server = await spawnServer({
            env: {
               PUBLISHER_ADMIN_PORT: String(adminPort),
               PUBLISHER_ADMIN_CATALOG_DATABASE: catalogDatabase,
            },
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: "e",
                     packages: [{ name: "sales", location: source.dir }],
                     connections: [],
                  },
               ],
            },
         });
         try {
            await server.waitUntilServing();
            const api = `http://127.0.0.1:${adminPort}/api/v0/catalogs/${name}`;
            const listed = async () =>
               (
                  (await (await fetch(`${api}/snapshots`)).json()) as {
                     id: number;
                  }[]
               ).map((s) => s.id);
            await commit(
               name,
               1,
               `CREATE TABLE ${table(name, 1)} AS SELECT 1::BIGINT AS id`,
            );
            const [bound] = await listed();
            await commit(name, 2, `INSERT INTO ${table(name, 1)} VALUES (2)`);
            await commit(name, 3, `INSERT INTO ${table(name, 1)} VALUES (3)`);
            const manifest = join(root, "wired.json");
            writeFileSync(
               manifest,
               JSON.stringify({
                  entries: {
                     x: {
                        sourceEntityId: "x",
                        physicalTableName: `materialized.${ADDRESS}__g1`,
                        storageDestinationName: "lake",
                        extract: { generation: 1, snapshot: bound },
                     },
                  },
               }),
            );
            const all = await listed();

            const [published, expired] = await Promise.all([
               fetch(`${server.baseUrl}/api/v0/environments/e/packages`, {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                     name: "sales",
                     location: next.dir,
                     manifestLocation: manifest,
                  }),
               }),
               fetch(`${api}/snapshot-expirations`, {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({ snapshotIds: all }),
               }),
            ]);

            expect([published.status, expired.status]).toEqual([200, 200]);
            expect(await listed()).toContain(bound);
            expect(
               ((await expired.json()) as { kept: unknown[] }).kept,
            ).toContainEqual({
               snapshotId: bound,
               reason: "EXTRACT_GENERATION",
            });
         } finally {
            await server.stop();
            source.cleanup();
            next.cleanup();
         }
      });
   },
);
