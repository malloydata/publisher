// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * One model file that declares an extract (a hand-written `#(extract)`, or a
 * retired `storage=` the load rewrites into one) beside a stored source that
 * builds in its own warehouse (`#(materialize)`, or a keyed or bare
 * `#@ persist`): one run builds both. The run compiles its plan on the main
 * thread, where every file is read through the extract re-rooting reader;
 * the `#@ persist` companion is that file's blanked text with build sources
 * appended, served at the file's own URL, and must compile there as the
 * load worker compiles it, never refused as an edit the scan did not read.
 * Over a Postgres origin and a DuckDB origin, into a DuckLake destination
 * whose catalog is in Postgres.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on.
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
   { text: string; extract: string; destination: string; stored: string }
> = {
   rewritten_persist: {
      text: `#@ persist storage="lake"
source: a is pg.table('public.orders') -> { select: id, amount }

#@ persist
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   rewritten_keyed: {
      text: `#@ persist storage="lake"
source: a is pg.table('public.orders') -> { select: id, amount }

#@ persist name="b_keyed"
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   rewritten_materialize: {
      text: `#(materialize) storage="lake"
source: a is pg.table('public.orders') -> { select: id, amount }

#(materialize)
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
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
   extract_keyed: {
      text: `#(extract) into="credible.ek_a"
query: a is pg.table('public.orders') -> { select: id, amount }

#@ persist name="ek_b"
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   extract_bare: {
      text: `#(extract) into="credible.eb_a"
query: a is pg.table('public.orders') -> { select: id, amount }

#@ persist
source: b is pg2.table('public.amounts') -> { select: id, amount }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   duck_rewritten: {
      text: `#@ persist storage="lake"
source: a is duckdb.table('data/orders.csv') -> { select: id, amount }

#@ persist
source: b is duckdb.table('data/orders.csv') -> { select: id }
`,
      extract: "a",
      destination: "lake",
      stored: "b",
   },
   duck_extract: {
      text: `#(extract) into="credible.de_a"
query: a is duckdb.table('data/orders.csv') -> { select: id, amount }

#@ persist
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
      for (const [name, { text }] of Object.entries(PACKAGES)) {
         const dir = tempDir(`mixed-file-${name}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, `${name}.malloy`), text);
         fs.mkdirSync(path.join(dir.dir, "data"));
         fs.writeFileSync(
            path.join(dir.dir, "data", "orders.csv"),
            "id,amount\n1,1.5\n2,2.25\n",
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

   for (const [pkg, spec] of Object.entries(PACKAGES)) {
      it(`${pkg}: one run builds the extract and the stored source`, async () => {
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
         const built = await run(pkg, {
            buildInstructions: {
               sources: [
                  {
                     sourceEntityId: extractAddress,
                     materializedTableId: "a1",
                     physicalTableName: `${extractAddress}__g1`,
                     destination: spec.destination,
                     extract: { generation: 1 },
                  },
                  {
                     sourceEntityId: storedAddress,
                     materializedTableId: "b1",
                     physicalTableName: `${pkg}_b_t1`,
                  },
               ],
            },
         });
         expect({
            status: built.status,
            error: built.error ?? null,
            failures: built.manifest?.failures ?? {},
            entries: Object.keys(built.manifest?.entries ?? {}).sort(),
         }).toEqual({
            status: "MANIFEST_FILE_READY",
            error: null,
            failures: {},
            entries: [extractAddress, storedAddress].sort(),
         });
      });
   }
});
