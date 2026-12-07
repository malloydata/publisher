// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What follows a build on a managed DuckLake connection (catalog in
 * Postgres), on a real server: the serve connection attaches the catalog
 * read-only, so each write after the build runs, as the build does, on a
 * session that holds it read-write. Every built table carries the package's
 * ownership mark; the gated source serves from its table, which the
 * connection's raw SQL, table listing and table reads, and another
 * package's `.table()`, never reach; a caller's drop of a table a newer run
 * replaced drops it; and archiving a `scope: "version"` version drops its
 * auto-run's tables.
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
const PKG = "lakedrop";

const MODEL = `##! experimental.givens
given: TENANT :: string

#(access_filter) tenant = $TENANT
#(materialize)
source: amounts is credible.table('amounts') -> { select: id, tenant, amount } extend {
  measure: n is count()
}
`;

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: { entries?: Record<string, { physicalTableName: string }> };
}

describe.skipIf(!url)(
   "drops and ownership marks on a managed DuckLake connection, end to end",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const catalogDb = `managed_drop_catalog_${token}`;
      let admin: PostgresConnection;
      let pg: {
         host: string;
         port: number;
         userName: string;
         password: string;
      };
      const cleanups: (() => void)[] = [];
      let dataPath: string;
      let server: SpawnedServer;

      const api = () =>
         `${server.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}`;

      /** A session of its own on the catalog, as an outside reader and writer. */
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
               `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`,
            );
            return await fn(w);
         } finally {
            w.closeSync();
            instance.closeSync();
         }
      }

      /** Each table of the catalog's `main` named in `names`, with its comment. */
      async function tablesIn(
         names: string[],
      ): Promise<Record<string, string | null>> {
         return withLake(async (w) => {
            const reader = await w.runAndReadAll(
               "SELECT table_name, comment FROM duckdb_tables() " +
                  "WHERE database_name = 'lake' AND schema_name = 'main'",
            );
            const found: Record<string, string | null> = {};
            for (const row of reader.getRowObjects()) {
               const name = String(row.table_name);
               if (names.includes(name)) {
                  found[name] =
                     row.comment === null ? null : String(row.comment);
               }
            }
            return found;
         });
      }

      async function call(method: string, target: string, body?: unknown) {
         const res = await fetch(target, {
            method,
            ...(body !== undefined
               ? {
                    headers: { "content-type": "application/json" },
                    body: JSON.stringify(body),
                 }
               : {}),
         });
         const text = await res.text();
         return {
            status: res.status,
            body: (text ? JSON.parse(text) : {}) as Record<string, unknown>,
         };
      }

      async function run(body: unknown): Promise<Run> {
         const created = await call("POST", `${api()}/materializations`, body);
         expect([created.status, created.body.message ?? null]).toEqual([
            201,
            null,
         ]);
         let settled: Run | undefined;
         const done = await pollUntil(async () => {
            settled = (
               await call(
                  "GET",
                  `${api()}/materializations/${String(created.body.id)}`,
               )
            ).body as unknown as Run;
            return [
               "MANIFEST_FILE_READY",
               "FAILED",
               "CANCELLED",
               "MANIFEST_FAILED",
            ].includes(settled.status);
         }, 120_000);
         if (!done) throw new Error("the run did not settle");
         expect([settled!.status, settled!.error ?? null]).toEqual([
            "MANIFEST_FILE_READY",
            null,
         ]);
         return settled!;
      }

      function writePackage(version: string): string {
         const dir = tempDir(`managed-drop-pkg-${version}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${PKG}.malloy`), MODEL);
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({
               name: PKG,
               version,
               materialization: { scope: "version" },
            }),
         );
         return dir.dir;
      }

      const tablesOf = (m: Run) =>
         Object.values(m.manifest?.entries ?? {}).map(
            (e) => e.physicalTableName,
         );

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
         const data = tempDir("managed-drop-data-");
         cleanups.push(data.cleanup);
         dataPath = data.dir + "/";
         await withLake(async (w) => {
            await w.run(
               "CREATE TABLE lake.main.amounts (id BIGINT, tenant VARCHAR, amount DECIMAL(12,2))",
            );
            await w.run(
               "INSERT INTO lake.main.amounts VALUES (1, 'a', 1.10), (2, 'b', 2.20)",
            );
         });
         const root = tempDir("managed-drop-root-");
         cleanups.push(root.cleanup);
         server = await spawnServer({
            serverRoot: root.dir,
            config: {
               frozenConfig: false,
               environments: [
                  {
                     name: ENV,
                     packages: [{ name: PKG, location: writePackage("0.0.1") }],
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
         });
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

      /** What the gated source counts for tenant `a`, and what served it. */
      async function gatedCount() {
         const res = await call("POST", `${api()}/models/${PKG}.malloy/query`, {
            query: "run: amounts -> { aggregate: n }",
            givens: { TENANT: "a" },
            compactJson: true,
         });
         expect([res.status, res.body.message ?? null]).toEqual([200, null]);
         const [row] = JSON.parse(String(res.body.result)) as { n: number }[];
         return {
            servedBy: (res.body.path as { servedBy?: { kind?: string } })
               .servedBy?.kind,
            n: row.n,
         };
      }

      let autoTables: string[] = [];
      const g1 = `amounts_g1_${token}`;
      const g2 = `amounts_g2_${token}`;
      let g1Run: Run;

      it("marks every table a build writes as the package's", async () => {
         const auto = await run({});
         autoTables = tablesOf(auto);
         expect(autoTables.length).toBe(1);
         // The auto-run's table serves the gated source, under its gate.
         expect(await gatedCount()).toEqual({ servedBy: "materialized", n: 1 });

         const plan = (await call("GET", `${api()}/build-plan`))
            .body as unknown as {
            sources: Record<string, { name: string; sourceEntityId: string }>;
         };
         const amounts = Object.values(plan.sources).find(
            (s) => s.name === "amounts",
         )!;
         const instructed = (physicalTableName: string) => ({
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: amounts.sourceEntityId,
                     materializedTableId: physicalTableName,
                     physicalTableName,
                  },
               ],
            },
         });
         g1Run = await run(instructed(g1));
         await run(instructed(g2));

         const found = await tablesIn([...autoTables, g1, g2]);
         expect(Object.keys(found).sort()).toEqual(
            [...autoTables, g1, g2].sort(),
         );
         for (const comment of Object.values(found)) {
            expect(comment).toContain("malloy-publisher:table owner=");
         }
      });

      const conn = () =>
         `${server.baseUrl}/api/v0/environments/${ENV}/connections/credible`;

      it("refuses raw SQL that names a stored table, and runs the rest", async () => {
         for (const table of [...autoTables, g1, g2]) {
            for (const sql of [
               `SELECT count(*) AS n FROM ${table}`,
               `SELECT * FROM credible.main.${table}`,
            ]) {
               for (const route of ["sqlQuery", "sqlSource"]) {
                  const refused = await call("POST", `${conn()}/${route}`, {
                     sqlStatement: sql,
                  });
                  expect([
                     refused.status,
                     String(refused.body.message),
                  ]).toEqual([
                     400,
                     expect.stringContaining(
                        "a table Publisher stores for a model",
                     ),
                  ]);
               }
            }
         }
         const base = await call("POST", `${conn()}/sqlQuery`, {
            sqlStatement: "SELECT count(*)::INTEGER AS n FROM amounts",
         });
         expect([base.status, base.body.message ?? null]).toEqual([200, null]);
      });

      it("leaves stored tables out of the listing, and reads them as absent", async () => {
         const listed = await call("GET", `${conn()}/schemas/main/tables`);
         expect(listed.status).toBe(200);
         const names = (listed.body as unknown as { resource: string }[]).map(
            (t) => t.resource.split(".").pop(),
         );
         expect(names).toContain("amounts");
         for (const table of [...autoTables, g1, g2]) {
            expect(names).not.toContain(table);
            for (const suffix of ["", "/stats"]) {
               const read = await call(
                  "GET",
                  `${conn()}/schemas/main/tables/${table}${suffix}`,
               );
               expect(read.status).toBe(404);
            }
         }
         const own = await call("GET", `${conn()}/schemas/main/tables/amounts`);
         expect(own.status).toBe(200);
      });

      it("refuses another package's .table() read of a stored table", async () => {
         const dir = tempDir("managed-drop-reader-");
         cleanups.push(dir.cleanup);
         fs.writeFileSync(
            path.join(dir.dir, "reader.malloy"),
            `source: copy is credible.table('main.${autoTables[0]}')\n`,
         );
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name: "reader", version: "0.0.1" }),
         );
         const published = await call(
            "POST",
            `${server.baseUrl}/api/v0/environments/${ENV}/packages`,
            { name: "reader", location: dir.dir },
         );
         expect([published.status, String(published.body.message)]).toEqual([
            400,
            expect.stringContaining("a table Publisher stores for a model"),
         ]);
      });

      it("drops a table a newer run replaced at a caller's request", async () => {
         const dropped = await call(
            "DELETE",
            `${server.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}` +
               `/connections/credible/materializedTables/${g1}` +
               `?materializationId=${g1Run.id}`,
         );
         expect([dropped.status, dropped.body.message ?? null]).toEqual([
            204,
            null,
         ]);
         expect(Object.keys(await tablesIn([g1, g2]))).toEqual([g2]);
      });

      it("drops an archived version's auto-run tables", async () => {
         const published = await call(
            "POST",
            `${server.baseUrl}/api/v0/environments/${ENV}/packages`,
            { name: PKG, location: writePackage("0.0.2") },
         );
         expect([published.status, published.body.message ?? null]).toEqual([
            200,
            null,
         ]);
         const archived = await call("PATCH", `${api()}/versions/0.0.1`, {
            archiveStatus: "archive",
         });
         expect([archived.status, archived.body.message ?? null]).toEqual([
            200,
            null,
         ]);
         const gone = await pollUntil(
            async () => Object.keys(await tablesIn(autoTables)).length === 0,
            60_000,
         );
         expect(await tablesIn(autoTables)).toEqual({});
         expect(gone).toBe(true);
      });
   },
);
