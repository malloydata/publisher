// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A published version whose managed database's storage destination is lost
 * (docs/package-versions.md, "Refused parts"), end to end: a server serves
 * two versions that extract into a managed DuckLake connection, restarts on
 * the same root with the destination gone from its config, and loads them
 * tolerantly. Only the extract's readers are refused; a version every source
 * of which reads it stays loaded as degraded, serving nothing; a strict
 * reload fails; a strict publish fails without the destination, and one
 * with strict=false (a placement) loads as a reload does.
 * Skipped unless PUBLISHER_TEST_POSTGRES_URL names a server this test may
 * create databases on.
 */
import { DuckDBInstance } from "@duckdb/node-api";
import { PostgresConnection } from "@malloydata/db-postgres";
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
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";

const EXTRACT = [
   '#(extract) into="credible.orders"',
   "query: orders_extract is pg.table('public.orders') -> { select: id, amount }",
   "",
].join("\n");

/** Readers of the extract beside a source that does not read it. */
const MIXED = [
   EXTRACT,
   "source: copy is credible.table('orders') extend { measure: n is count() }",
   "source: plain is pg.table('public.orders') extend { measure: n is count() }",
   "",
].join("\n");

/** Every source reads the extract. */
const ONLY_READERS = [
   EXTRACT,
   "source: copy is credible.table('orders') extend { measure: n is count() }",
   "",
].join("\n");

interface Finding {
   code: string;
   cause: string;
   location?: { sourceName?: string; queryName?: string };
   detail?: { table?: string; connection?: string };
}

describe.skipIf(!url)(
   "a published version whose managed destination is lost",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const catalogDb = `lost_destination_catalog_${token}`;
      const originDb = `lost_destination_origin_${token}`;
      let admin: PostgresConnection;
      let pg: {
         host: string;
         port: number;
         userName: string;
         password: string;
      };
      const cleanups: (() => void)[] = [];
      const dirs: Record<string, string> = {};
      let server: SpawnedServer;
      let root: string;
      let connections: unknown[];
      let destinations: unknown[];

      const api = (pkg: string) =>
         `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

      const config = (withDestination: boolean) => ({
         frozenConfig: false,
         environments: [
            {
               name: ENV,
               packages: Object.entries(dirs).map(([name, location]) => ({
                  name,
                  location,
               })),
               connections,
               ...(withDestination
                  ? { storageDestinations: destinations }
                  : {}),
            },
         ],
      });

      async function boot(withDestination: boolean): Promise<void> {
         server = await spawnServer({
            serverRoot: root,
            config: config(withDestination),
         });
         await server.waitUntilServing(150_000);
      }

      async function query(pkg: string, malloy: string) {
         const res = await fetch(`${api(pkg)}/models/${pkg}.malloy/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query: malloy, compactJson: true }),
         });
         return {
            status: res.status,
            body: (await res.json()) as Record<string, unknown>,
         };
      }

      async function reload(pkg: string, strict: boolean) {
         const res = await fetch(`${api(pkg)}?reload=true&strict=${strict}`);
         return {
            status: res.status,
            body: (await res.json()) as {
               reason?: string;
               findings?: Finding[];
            },
         };
      }

      beforeAll(async () => {
         const parsed = new URL(url!);
         pg = {
            host: parsed.hostname,
            port: Number(parsed.port || 5432),
            userName: decodeURIComponent(parsed.username),
            password: decodeURIComponent(parsed.password),
         };
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
         await admin.runSQL(`CREATE DATABASE ${originDb}`);
         const origin = new PostgresConnection({
            name: "seed",
            connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
         });
         await origin.runSQL(
            "CREATE TABLE public.orders AS SELECT g AS id, g * 2 AS amount FROM generate_series(1, 3) g",
         );
         await origin.close();
         const data = tempDir("lost-destination-data-");
         cleanups.push(data.cleanup);
         const dataPath = data.dir + "/";
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`,
         );
         await w.run("CREATE SCHEMA lake.extracts");
         w.closeSync();
         instance.closeSync();
         for (const [name, text] of [
            ["mixed", MIXED],
            ["only_readers", ONLY_READERS],
         ] as const) {
            const dir = tempDir(`lost-destination-${name}-`);
            cleanups.push(dir.cleanup);
            fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
            fs.writeFileSync(
               path.join(dir.dir, "publisher.json"),
               JSON.stringify({ name, version: "1.0.0" }),
            );
            dirs[name] = dir.dir;
         }
         const catalog = {
            postgresConnection: { ...pg, databaseName: catalogDb },
         };
         connections = [
            {
               name: "pg",
               type: "postgres",
               postgresConnection: { ...pg, databaseName: originDb },
            },
            {
               name: "credible",
               type: "ducklake",
               managed: true,
               ducklakeConnection: {
                  catalog,
                  storage: { bucketUrl: dataPath },
               },
            },
         ];
         destinations = [
            {
               name: "lake",
               type: "ducklake",
               ducklakeConnection: {
                  catalog,
                  storage: { bucketUrl: dataPath },
                  destinationSchema: "extracts",
               },
            },
         ];
         const rootDir = tempDir("lost-destination-root-");
         cleanups.push(rootDir.cleanup);
         root = rootDir.dir;

         // Published while the destination is there: the publish accepts both.
         await boot(true);
         expect(
            (await query("mixed", "run: plain -> { aggregate: n }")).status,
         ).toBe(200);
         // The destination is lost: removed from the environment (the store
         // keeps destinations across restarts) and from the config, and the
         // server restarts on the same root.
         const cleared = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV}`,
            {
               method: "PATCH",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ storageDestinations: [] }),
            },
         );
         expect(cleared.status).toBe(200);
         await server.stop();
         await boot(false);
      });

      afterAll(async () => {
         await server?.stop();
         for (const db of [catalogDb, originDb]) {
            await admin
               ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
               .catch(() => undefined);
         }
         await admin?.close();
         for (const cleanup of cleanups) cleanup();
      });

      it("refuses only the extract's readers (load-connection-unavailable); the rest serves", async () => {
         const reloaded = await reload("mixed", false);
         expect(reloaded.status).toBe(200);
         expect(
            (reloaded.body.findings ?? []).map((f) => [
               f.code,
               f.cause,
               f.location?.sourceName ?? f.location?.queryName,
            ]),
         ).toEqual([
            ["load-connection-unavailable", "connection", "orders_extract"],
            ["load-connection-unavailable", "connection", "copy"],
         ]);
         expect(reloaded.body.findings?.[1].detail).toMatchObject({
            connection: "credible",
            table: "orders",
         });
         expect(
            (await query("mixed", "run: plain -> { aggregate: n }")).status,
         ).toBe(200);
         const refused = await query("mixed", "run: copy -> { aggregate: n }");
         expect([refused.status, refused.body.reason]).toEqual([
            409,
            "SOURCE_REFUSED",
         ]);
      });

      it("keeps a version every source of which reads it loaded as degraded, serving nothing", async () => {
         const reloaded = await reload("only_readers", false);
         expect(reloaded.status).toBe(200);
         expect(reloaded.body.findings?.[0].code).toBe("load-nothing-servable");
         const refused = await query(
            "only_readers",
            "run: copy -> { aggregate: n }",
         );
         expect(refused.status).toBe(409);
         const status = (await (
            await fetch(`${server.baseUrl}/api/v0/status`)
         ).json()) as { degraded?: { package: string }[] };
         expect((status.degraded ?? []).map((d) => d.package).sort()).toEqual([
            "mixed",
            "only_readers",
         ]);
      });

      it("fails a strict reload (the destination is a declaration it cannot bind), and keeps serving the degraded copy", async () => {
         const strict = await reload("mixed", true);
         expect(strict.status).toBe(400);
         expect(
            (await query("mixed", "run: plain -> { aggregate: n }")).status,
         ).toBe(200);
      });

      async function publishVersion(
         name: string,
         text: string,
         version: string,
         strict: boolean,
      ) {
         const next = tempDir(`lost-destination-${name}-${version}-`);
         cleanups.push(next.cleanup);
         fs.writeFileSync(path.join(next.dir, `${name}.malloy`), text);
         fs.writeFileSync(
            path.join(next.dir, "publisher.json"),
            JSON.stringify({ name, version }),
         );
         const res = await fetch(
            `${server.baseUrl}/api/v0/environments/${ENV}/packages?strict=${strict}`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ name, location: next.dir }),
            },
         );
         return {
            status: res.status,
            body: (await res.json()) as {
               message?: string;
               findings?: Finding[];
            },
         };
      }

      it("fails a strict publish without the destination (400 extract-destination-unconfigured)", async () => {
         const res = await publishVersion("mixed", MIXED, "2.0.0", true);
         expect(res.status).toBe(400);
         expect(res.body.message).toContain("extract-destination-unconfigured");
      });

      it("places a version with strict=false and no record through POST as a reload loads it: its file, with nothing to answer the destination from, is refused whole (200, degraded)", async () => {
         const res = await publishVersion("mixed", MIXED, "2.0.0", false);
         expect(res.status).toBe(200);
         expect(
            (res.body.findings ?? [])
               .filter((f) => f.code !== "baseline-from-first-load")
               .map((f) => [
                  f.code,
                  f.cause,
                  f.location?.sourceName ?? f.location?.queryName,
               ]),
         ).toEqual([
            ["load-nothing-servable", "origin", undefined],
            ["load-compile-failed", "origin", undefined],
         ]);
         const plain = await fetch(
            `${api("mixed")}/models/mixed.malloy/query`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({
                  query: "run: plain -> { aggregate: n }",
                  versionId: "2.0.0",
                  compactJson: true,
               }),
            },
         );
         // Refused whole, nothing compiled decides a gate: the healthy
         // denial's shape, fail closed.
         expect(plain.status).toBe(403);
      });

      it("places a version every part of which is refused with strict=false as degraded (200, load-nothing-servable)", async () => {
         const res = await publishVersion(
            "only_readers",
            ONLY_READERS,
            "2.0.0",
            false,
         );
         expect(res.status).toBe(200);
         expect((res.body.findings ?? []).map((f) => f.code)).toContain(
            "load-nothing-servable",
         );
      });
   },
);
