// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One model file that declares an extract (`#(extract)`) beside a stored source that
 * builds in its own warehouse (`#(materialize)`, or a keyed or bare
 * `#(materialize)`): one run builds both. The run compiles its plan on the main
 * thread, where every file is read through the extract re-rooting reader;
 * the `#(materialize)` companion is that file's blanked text with build sources
 * appended, served at the file's own URL, and must compile there as the
 * load worker compiles it, never refused as an edit the scan did not read.
 * Bound, the stored source answers from its table through the served copy,
 * whether it shares the declaring file or the declaring file reads it, and
 * the extract's target still answers from its stored copy there, never live.
 * Over a Postgres origin and a DuckDB origin, into a DuckLake destination
 * whose catalog is in Postgres.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
 */

import { type DuckDBConnection, DuckDBInstance } from "@duckdb/node-api";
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

/**
 * Each package: one file, its extract (`a`, destination `lake` or
 * `credible`) and its stored source (`b`), by the plan's source key.
 */
const PACKAGES: Record<
   string,
   {
      text: string;
      extract: string;
      destination: string;
      stored: string;
      /** Other files of the package, by name. */
      files?: Record<string, string>;
   }
> = {
   extract_materialize: {
      text: `#(extract) into="credible.em_a"
query: a is pg.table('public.orders') -> { select: id, amount }

#(materialize)
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   extract_reads_materialize: {
      text: `import "stored.malloy"

#(extract) into="credible.erm_a"
query: a is b -> { select: id, amount }
`,
      files: {
         "stored.malloy": `#(materialize)
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      },
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   extract_keyed: {
      text: `#(extract) into="credible.ek_a"
query: a is pg.table('public.orders') -> { select: id, amount }

#(materialize) name="ek_b"
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   extract_bare: {
      text: `#(extract) into="credible.eb_a"
query: a is pg.table('public.orders') -> { select: id, amount }

#(materialize)
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   duck_extract: {
      text: `#(extract) into="credible.de_a"
query: a is duckdb.table('data/orders.csv') -> { select: id, amount }

#(materialize)
source: b is duckdb.table('data/orders.csv') -> { select: id }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   // Columns whose DuckDB 2.0 types a format 1.0 catalog refuses, stored as
   // DuckDB 1.5 stored them.
   duck_types: {
      text: `#(extract) into="credible.dt_a"
query: a is duckdb.table('data/times.parquet') -> { select: id, at, note is null }

#(materialize)
source: b is duckdb.table('data/orders.csv') -> { select: id }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   duck_json: {
      text: `#(extract) into="credible.dj_a"
query: a is duckdb.table('data/notes.json') -> { select: id, note }

#(materialize)
source: b is duckdb.table('data/orders.csv') -> { select: id }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
};

interface Run {
   id: string;
   status: string;
   error?: string | null;
   manifest?: {
      entries?: Record<string, Record<string, unknown>>;
      failures?: Record<string, { reason?: string; code?: string }>;
   };
}

describe.skipIf(!url)("an extract and a stored source in one file", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `mixed_file_catalog_${token}`;
   const originDb = `mixed_file_origin_${token}`;
   const warehouseDb = `mixed_file_warehouse_${token}`;
   let admin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   const cleanups: (() => void)[] = [];
   const dirs: Record<string, string> = {};
   let server: SpawnedServer;
   let dataPath: string;

   /** A session on the catalog, which its first use makes, in format 1.0. */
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

   const api = (pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   async function run(pkg: string, body: unknown): Promise<Run> {
      const res = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify(body),
      });
      const created = (await res.json()) as Record<string, unknown>;
      expect([res.status, created.message ?? null]).toEqual([201, null]);
      let settled: Run | undefined;
      const done = await pollUntil(async () => {
         settled = (await (
            await fetch(`${api(pkg)}/materializations/${String(created.id)}`)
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

   beforeAll(async () => {
      const parsed = new URL(url!);
      pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      for (const db of [catalogDb, originDb, warehouseDb]) {
         await admin.runSQL(`CREATE DATABASE ${db}`);
      }
      const seed = (db: string) =>
         new PostgresConnection({
            name: "seed",
            connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${db}`,
         });
      const origin = seed(originDb);
      await origin.runSQL(
         "CREATE TABLE public.orders (id bigint primary key, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.orders VALUES (1, 1.10), (2, 2.20)",
      );
      await origin.close();
      const warehouse = seed(warehouseDb);
      await warehouse.runSQL(
         "CREATE TABLE public.amounts (id bigint primary key, amount numeric(12,2))",
      );
      await warehouse.runSQL(
         "INSERT INTO public.amounts VALUES (1, 1.10), (2, 2.20), (3, 3.30)",
      );
      await warehouse.close();
      const data = tempDir("mixed-file-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      const times = path.join(data.dir, "times.parquet");
      await withLake(async (w) => {
         await w.run("CREATE SCHEMA lake.extracts");
         await w.run(
            `COPY (SELECT 1 AS id, '2024-01-02 03:04:05.123456789+00'::TIMESTAMPTZ_NS AS at) TO '${times}'`,
         );
      });
      for (const [name, { text, files }] of Object.entries(PACKAGES)) {
         const dir = tempDir(`mixed-file-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
         for (const [file, fileText] of Object.entries(files ?? {})) {
            fs.writeFileSync(path.join(dir.dir, file), fileText);
         }
         fs.mkdirSync(path.join(dir.dir, "data"));
         fs.writeFileSync(
            path.join(dir.dir, "data", "orders.csv"),
            "id,amount\n1,1.5\n2,2.25\n",
         );
         fs.copyFileSync(times, path.join(dir.dir, "data", "times.parquet"));
         fs.writeFileSync(
            path.join(dir.dir, "data", "notes.json"),
            '{"id": 1, "note": null}\n{"id": 2, "note": null}\n',
         );
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name, version: "0.0.1" }),
         );
         dirs[name] = dir.dir;
      }
      const catalog = {
         postgresConnection: { ...pg, databaseName: catalogDb },
      };
      server = await spawnServer({
         config: {
            frozenConfig: false,
            environments: [
               {
                  name: ENV,
                  packages: Object.entries(dirs).map(([name, location]) => ({
                     name,
                     location,
                  })),
                  connections: [
                     {
                        name: "pg",
                        type: "postgres",
                        postgresConnection: { ...pg, databaseName: originDb },
                     },
                     {
                        name: "pg2",
                        type: "postgres",
                        postgresConnection: {
                           ...pg,
                           databaseName: warehouseDb,
                        },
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
                  ],
                  storageDestinations: [
                     {
                        name: "lake",
                        type: "ducklake",
                        ducklakeConnection: {
                           catalog,
                           storage: { bucketUrl: dataPath },
                           destinationSchema: "extracts",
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
      for (const db of [catalogDb, originDb, warehouseDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   /**
    * One run of `pkg` building its extract and its stored source, as a host
    * instructs it: run once, whichever test asks first.
    */
   const builds = new Map<
      string,
      Promise<{ extractAddress: string; storedAddress: string; settled: Run }>
   >();
   function buildOnce(pkg: string) {
      let pending = builds.get(pkg);
      if (!pending) {
         pending = (async () => {
            const spec = PACKAGES[pkg];
            const plan = (await (
               await fetch(`${api(pkg)}/build-plan`)
            ).json()) as { sources: Record<string, Record<string, unknown>> };
            const extract = plan.sources[`${spec.extract}@${pkg}.malloy`];
            // A stored source is keyed by its file's URL.
            const stored = Object.values(plan.sources).find(
               (s) => s.name === spec.stored && !s.extract,
            )!;
            expect(extract?.extract).toBeDefined();
            expect(stored).toBeDefined();
            expect(stored.extract).toBeUndefined();
            const extractAddress = String(extract.sourceEntityId);
            const storedAddress = String(stored.sourceEntityId);
            const settled = await run(pkg, {
               buildInstructions: {
                  sources: [
                     {
                        sourceEntityId: extractAddress,
                        materializedTableId: "a1",
                        physicalTableName: `${extractAddress}__g1`,
                        destination: spec.destination,
                        generation: 1,
                        extract: {},
                     },
                     {
                        sourceEntityId: storedAddress,
                        materializedTableId: "b1",
                        generation: 1,
                        physicalTableName: `${pkg}_b_t1`,
                     },
                  ],
               },
            });
            return { extractAddress, storedAddress, settled };
         })();
         builds.set(pkg, pending);
      }
      return pending;
   }

   for (const pkg of Object.keys(PACKAGES)) {
      it(`${pkg}: one run builds the extract and the stored source`, async () => {
         const { extractAddress, storedAddress, settled } =
            await buildOnce(pkg);
         expect({
            status: settled.status,
            error: settled.error ?? null,
            failures: settled.manifest?.failures ?? {},
            entries: Object.keys(settled.manifest?.entries ?? {}).sort(),
         }).toEqual({
            status: "MANIFEST_FILE_READY",
            error: null,
            failures: {},
            entries: [extractAddress, storedAddress].sort(),
         });
      });
   }

   it("an extract's untyped NULL and UTC nanoseconds are stored as DuckDB 1.5 stored them", async () => {
      const types = async (pkg: string) => {
         const table = `lake.extracts."${(await buildOnce(pkg)).extractAddress}__g1"`;
         return withLake(async (w) =>
            (await w.runAndReadAll(`DESCRIBE ${table}`))
               .getRowObjects()
               .map((c) => [c.column_name, c.column_type]),
         );
      };
      expect(await types("duck_types")).toEqual([
         ["id", "INTEGER"],
         ["at", "TIMESTAMP WITH TIME ZONE"],
         ["note", "INTEGER"],
      ]);
      expect(await types("duck_json")).toEqual([
         ["id", "BIGINT"],
         ["note", "JSON"],
      ]);
      const table = `lake.extracts."${(await buildOnce("duck_types")).extractAddress}__g1"`;
      const cut = await withLake((w) =>
         w.runAndReadAll(`SELECT epoch_us("at")::VARCHAR AS us FROM ${table}`),
      );
      expect(cut.getRowObjects()).toEqual([{ us: "1704164645123456" }]);
   });

   for (const pkg of ["extract_materialize", "extract_reads_materialize"]) {
      it(`F-56: ${pkg}: bound, the stored source answers from its table, and the extract from its copy`, async () => {
         const file = path.join(dirs[pkg], `manifest-${Date.now()}.json`);
         fs.writeFileSync(
            file,
            JSON.stringify({
               builtAt: new Date().toISOString(),
               strict: false,
               entries: (await buildOnce(pkg)).settled.manifest?.entries ?? {},
            }),
         );
         const bound = await fetch(api(pkg), {
            method: "PATCH",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ name: pkg, manifestLocation: file }),
         });
         expect(bound.status).toBe(200);
         const query = async (q: string) => {
            const res = await fetch(`${api(pkg)}/models/${pkg}.malloy/query`, {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ query: q, compactJson: true }),
            });
            const body = (await res.json()) as {
               result?: string;
               message?: string;
               path?: {
                  servedBy: { kind: string; origin?: string };
                  considered: { outcome: string }[];
               };
            };
            expect([res.status, body.message ?? null]).toEqual([200, null]);
            return { rows: JSON.parse(String(body.result)), path: body.path! };
         };
         // Rows the databases gain after the build: the stored table and the
         // extract's copy hold the build's rows, so the copy reads both from
         // them, never a database live.
         const seed = (db: string) =>
            new PostgresConnection({
               name: "seed",
               connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${db}`,
            });
         for (const [db, table, row] of [
            [warehouseDb, "amounts", "(100, 9.99)"],
            [originDb, "orders", "(3, 3.30)"],
         ]) {
            const conn = seed(db);
            await conn.runSQL(
               `INSERT INTO public.${table} VALUES ${row} ON CONFLICT DO NOTHING`,
            );
            await conn.close();
         }
         const stored = await query("run: b -> { aggregate: n is count() }");
         expect(stored.rows).toEqual([{ n: 3 }]);
         expect(stored.path.servedBy).toMatchObject({
            kind: "materialized",
            origin: "materialize",
         });
         expect(stored.path.considered).toEqual([
            expect.objectContaining({ outcome: "used" }),
         ]);
         const extracted = await query("run: a -> { aggregate: n is count() }");
         expect(extracted.rows).toEqual([
            { n: pkg === "extract_materialize" ? 2 : 3 },
         ]);
      });
   }
});
