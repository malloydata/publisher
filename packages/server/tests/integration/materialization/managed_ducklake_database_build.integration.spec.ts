// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A `#(materialize)` named query and a `#(materialize)` source on a managed
 * DuckLake connection (catalog in Postgres), on a real server: each is
 * planned as a database-tier table in its own connection (no extract, no
 * destination); a run builds it with no `destination` in its instructions,
 * into the catalog's `main` (an instruction that names one is accepted and
 * ignored for one release: managed_build_credentials.integration.spec.ts);
 * once bound, its readers answer from the stored table, not live, and keep doing
 * so across a restart.
 *
 * The catalog is format 1.0, as every one a DuckDB 1.5 server made is, and
 * `blanks` selects untyped NULLs, a type of its own in DuckDB 2.0 which that
 * format refuses: it builds with the INTEGER columns DuckDB 1.5 gave it.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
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
   pollUntil,
   spawnServer,
   tempDir,
   type SpawnedServer,
} from "../../harness/spawn_server";

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e";
const PKG = "lakehouse";
// The persisted named query is planned as its generated build source.
const QUERY = "order_rows__query";
const BUILT = [QUERY, "amounts", "blanks"];

const MODEL = `#(materialize)
query: order_rows is credible.table('orders') -> { select: id, amount; order_by: id }

#(materialize)
source: amounts is credible.table('amounts') -> { select: id, amount } extend {
  measure: n is count()
}

#(materialize)
source: blanks is credible.sql("""SELECT id, NULL AS note, [] AS tags, {'x': NULL} AS rec FROM orders""")

source: live_orders is credible.table('orders') extend { measure: n is count() }
source: live_amounts is credible.table('amounts') extend { measure: n is count() }
`;

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: { entries?: Record<string, Record<string, unknown>> };
}

type PlanEntry = Record<string, unknown> & {
   name: string;
   sourceEntityId: string;
};

describe.skipIf(!url)(
   "managed DuckLake database-tier builds, end to end",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const catalogDb = `managed_build_catalog_${token}`;
      let admin: PostgresConnection;
      let pg: {
         host: string;
         port: number;
         userName: string;
         password: string;
      };
      const cleanups: (() => void)[] = [];
      let dataPath: string;
      let pkgDir: string;
      let server: SpawnedServer;
      let spawnOptions: Parameters<typeof spawnServer>[0];

      const api = () =>
         `${server.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}`;

      /** A read-write session on the catalog, as an outside writer to the origin tables. */
      async function withLake<T>(
         fn: (w: DuckDBConnection) => Promise<T>,
      ): Promise<T> {
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         try {
            await w.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            );
            await w.run(
               `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}', DUCKLAKE_VERSION '1.0')`,
            );
            return await fn(w);
         } finally {
            w.closeSync();
            instance.closeSync();
         }
      }

      async function createRun(body: unknown) {
         const res = await fetch(`${api()}/materializations`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify(body),
         });
         return {
            status: res.status,
            body: (await res.json()) as Record<string, unknown>,
         };
      }

      async function run(body: unknown): Promise<Run> {
         const created = await createRun(body);
         expect([created.status, created.body.message ?? null]).toEqual([
            201,
            null,
         ]);
         let settled: Run | undefined;
         const done = await pollUntil(async () => {
            settled = (await (
               await fetch(
                  `${api()}/materializations/${String(created.body.id)}`,
               )
            ).json()) as Run;
            return [
               "MANIFEST_FILE_READY",
               "FAILED",
               "CANCELLED",
               "MANIFEST_FAILED",
            ].includes(settled.status);
         }, 120_000);
         if (!done) throw new Error("the run did not settle");
         return settled!;
      }

      async function query(malloy: string) {
         const res = await fetch(`${api()}/models/${PKG}.malloy/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query: malloy, compactJson: true }),
         });
         const body = (await res.json()) as Record<string, unknown> & {
            path?: { servedBy?: { kind?: string; tier?: string } };
         };
         return {
            status: res.status,
            message: body.message ?? null,
            servedBy: body.path?.servedBy?.kind ?? null,
            rows:
               res.status === 200
                  ? (JSON.parse(String(body.result)) as Record<
                       string,
                       unknown
                    >[])
                  : [],
         };
      }

      /**
       * What each reader answers: the persisted query called as written
       * (which its table answers), the materialized source, and the live
       * sources over the same origin tables.
       */
      async function answers() {
         return {
            persistedQuery: await query("run: order_rows"),
            materialized: await query("run: amounts -> { aggregate: n }"),
            liveOrders: await query("run: live_orders -> { aggregate: n }"),
            liveAmounts: await query("run: live_amounts -> { aggregate: n }"),
         };
      }

      const answeringFromTables = (live: number) => ({
         persistedQuery: {
            status: 200,
            message: null,
            servedBy: "query",
            rows: [
               { id: 1, amount: 1.1 },
               { id: 2, amount: 2.2 },
            ],
         },
         materialized: {
            status: 200,
            message: null,
            servedBy: "materialized",
            rows: [{ n: 2 }],
         },
         liveOrders: {
            status: 200,
            message: null,
            servedBy: "live",
            rows: [{ n: live }],
         },
         liveAmounts: {
            status: 200,
            message: null,
            servedBy: "live",
            rows: [{ n: live }],
         },
      });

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
         const data = tempDir("managed-build-data-");
         cleanups.push(data.cleanup);
         dataPath = data.dir + "/";
         await withLake(async (w) => {
            await w.run(
               "CREATE TABLE lake.main.orders (id BIGINT, amount DECIMAL(12,2))",
            );
            await w.run(
               "INSERT INTO lake.main.orders VALUES (1, 1.10), (2, 2.20)",
            );
            await w.run(
               "CREATE TABLE lake.main.amounts AS SELECT * FROM lake.main.orders",
            );
         });
         const dir = tempDir("managed-build-pkg-");
         cleanups.push(dir.cleanup);
         pkgDir = dir.dir;
         fs.writeFileSync(path.join(pkgDir, `${PKG}.malloy`), MODEL);
         fs.writeFileSync(
            path.join(pkgDir, "publisher.json"),
            JSON.stringify({ name: PKG, version: "0.0.1" }),
         );
         // Its own root, so a restart finds the version and binding it left.
         const root = tempDir("managed-build-root-");
         cleanups.push(root.cleanup);
         spawnOptions = {
            serverRoot: root.dir,
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: ENV,
                     packages: [{ name: PKG, location: pkgDir }],
                     connections: [
                        {
                           name: "credible",
                           type: "ducklake",
                           managed: true,
                           ducklakeConnection: {
                              catalog: {
                                 postgresConnection: {
                                    ...pg,
                                    databaseName: catalogDb,
                                 },
                              },
                              storage: { bucketUrl: dataPath },
                           },
                        },
                     ],
                  },
               ],
            },
         };
         server = await spawnServer(spawnOptions);
         await server.waitUntilServing(150_000);
      });

      afterAll(async () => {
         await server?.stop();
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${catalogDb} WITH (FORCE)`)
            .catch(() => undefined);
         await admin?.close();
         for (const cleanup of cleanups) cleanup();
      });

      const planned: Record<string, PlanEntry> = {};
      const tables: Record<string, string> = {};
      let entries: Record<string, Record<string, unknown>> = {};

      it("plans both as database-tier tables in their own connection", async () => {
         const status = (await (
            await fetch(`${server.baseUrl}/api/v0/status`)
         ).json()) as { loadErrors?: unknown[] };
         expect(status.loadErrors ?? []).toEqual([]);
         const plan = (await (await fetch(`${api()}/build-plan`)).json()) as {
            sources: Record<string, PlanEntry>;
            refusedSources?: Record<string, unknown>;
         };
         expect(plan.refusedSources ?? {}).toEqual({});
         for (const entry of Object.values(plan.sources)) {
            planned[entry.name] = entry;
         }
         expect(Object.keys(planned).sort()).toEqual(
            expect.arrayContaining(BUILT),
         );
         for (const name of BUILT) {
            const entry = planned[name];
            expect(entry).toMatchObject({ connectionName: "credible" });
            expect(entry.extract).toBeUndefined();
            expect(entry.neverLive ?? false).toBe(false);
            expect(
               (entry.annotationFields as Record<string, unknown> | undefined)
                  ?.storage,
            ).toBeUndefined();
            expect(JSON.stringify(entry)).not.toContain("destination");
         }
         expect(planned[QUERY].origin).toBe("query");
         expect(planned.amounts.origin).toBe("materialize");
         expect(planned.blanks.origin).toBe("materialize");
      });

      it("builds both into the catalog's main with no destination", async () => {
         for (const name of BUILT) {
            tables[name] = `${name}_built_${token}`;
         }
         const built = await run({
            buildInstructions: {
               sources: BUILT.map((name) => ({
                  sourceEntityId: planned[name].sourceEntityId,
                  materializedTableId: `${name}_t1`,
                  generation: 1,
                  physicalTableName: tables[name],
               })),
            },
         });
         expect([built.status, built.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         entries = built.manifest!.entries!;
         for (const name of BUILT) {
            const entry = entries[planned[name].sourceEntityId];
            expect(entry).toMatchObject({ physicalTableName: tables[name] });
            expect(entry.storageDestinationName).toBeUndefined();
            expect(entry.extract).toBeUndefined();
         }
         const counts = await withLake(async (w) =>
            Promise.all(
               BUILT.map(async (name) => {
                  const reader = await w.runAndReadAll(
                     `SELECT count(*)::INTEGER AS n FROM lake.main.${tables[name]}`,
                  );
                  return reader.getRowObjects()[0].n;
               }),
            ),
         );
         expect(counts).toEqual([2, 2, 2]);
         const blanks = await withLake(async (w) =>
            (
               await w.runAndReadAll(`DESCRIBE lake.main.${tables.blanks}`)
            ).getRowObjects(),
         );
         expect(blanks.map((c) => [c.column_name, c.column_type])).toEqual([
            ["id", "BIGINT"],
            ["note", "INTEGER"],
            ["tags", "INTEGER[]"],
            ["rec", "STRUCT(x INTEGER)"],
         ]);
      });

      it("answers from the stored tables once bound, not live", async () => {
         const file = path.join(pkgDir, "manifest.json");
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries,
            }),
         );
         const bound = await fetch(api(), {
            method: "PATCH",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: PKG, manifestLocation: file }),
         });
         expect(bound.status).toBe(200);
         await withLake(async (w) => {
            await w.run("INSERT INTO lake.main.orders VALUES (3, 3.30)");
            await w.run("INSERT INTO lake.main.amounts VALUES (3, 3.30)");
         });
         // The live sources over the same origin tables see the new row,
         // so the stored readers not seeing it is their tables answering.
         expect(await answers()).toEqual(answeringFromTables(3));
      });

      it("keeps answering from the stored tables across a restart", async () => {
         await server.stop();
         server = await spawnServer(spawnOptions);
         await server.waitUntilServing(150_000);
         const status = (await (
            await fetch(`${server.baseUrl}/api/v0/status`)
         ).json()) as { loadErrors?: unknown[] };
         expect(status.loadErrors ?? []).toEqual([]);
         expect(await answers()).toEqual(answeringFromTables(3));
      });
   },
);
