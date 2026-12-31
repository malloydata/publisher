// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Watch mode keeps extracts serving across a package reload and an edit to
 * an in-package data file.
 *
 * - An extract over a package's own CSV hashes the file into its address.
 *   The file is hashed once per package load, so a build's commit, which
 *   recompiles the models over its stored tables, computes the address the
 *   build plan computed, and readers never answer EXTRACT_AWAITING_BUILD
 *   after a build. A package reload hashes it again, so the plan and serving
 *   move to the new address together; in the environment watch mode
 *   reloads, an edit to the file is that reload.
 * - A reload with no change keeps a watched (unversioned) package's extract
 *   generations and stored tables bound: it rebinds what the copy it
 *   replaces bound.
 * - A Postgres origin's extract keeps its address across a data change.
 *
 * A real server process over a DuckLake catalog in Postgres (the managed
 * database, a `managed` connection and a storage destination named
 * `credible`) and a Postgres origin. Two watched environments: `e` is the one
 * watch mode reloads on a save, `m` is mounted in place but never reloaded.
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

setDefaultTimeout(600_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
/** Watched and reloaded on a save. */
const WATCHED = "e";
/** Mounted in place, never reloaded on a save. */
const MOUNTED = "m";

const STORED = `
#(materialize)
source: stored is pg.table('public.amounts') extend { measure: total is amount.sum() }
`;
const csvPackage = (into: string, file = "data/orders.csv") =>
   `#(extract) into="credible.${into}"
query: a is duckdb.table('${file}') -> { select: id, amount }
${STORED}`;
const pgPackage = (into: string) =>
   `#(extract) into="credible.${into}"
query: a is pg.table('public.orders') -> { select: id, amount }
${STORED}`;

const INCREMENTAL = `#(extract) into="credible.m_inc" refresh="incremental" watermark="updated_at"
query: a is duckdb.table('data/events.csv') -> { select: id, amount, updated_at }
${STORED}`;
const EVENTS =
   "id,amount,updated_at\n1,1.5,2026-01-01 00:00:00\n2,2.25,2026-01-02 00:00:00\n";
const EVENTS_EDITED = `${EVENTS}3,9.75,2026-01-03 00:00:00\n`;

const CSV_ROWS = "id,amount\n1,1.5\n2,2.25\n";
const CSV_ROWS_EDITED = "id,amount\n1,1.5\n2,2.25\n3,9.75\n";

const PACKAGES: Record<string, Record<string, string>> = {
   [WATCHED]: { csv: csvPackage("w_csv"), pg: pgPackage("w_pg") },
   [MOUNTED]: {
      csv: csvPackage("m_csv"),
      repro: csvPackage("m_repro"),
      glob: csvPackage("m_glob", "data/*.csv"),
      inc: INCREMENTAL,
   },
};

type Answer = { status: number; rows?: unknown[]; code?: string };

describe.skipIf(!url)("watch mode: extracts across reloads", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDbs: Record<string, string> = {
      [WATCHED]: `wxr_catalog_e_${token}`,
      [MOUNTED]: `wxr_catalog_m_${token}`,
   };
   const originDb = `wxr_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   const cleanups: (() => void)[] = [];
   /** Each package's directory, by environment then package. */
   const dirs: Record<string, Record<string, string>> = {};
   let server: SpawnedServer;
   /** Each environment's DuckLake catalog: what a spec reads its tables from. */
   const lakes: Record<string, string> = {};

   const api = (env: string, pkg: string) =>
      `${server.baseUrl}/api/v0/environments/${env}/packages/${pkg}`;

   /**
    * Run a build of every source of the package: its status, the address of
    * each entry by source, and the extract's failure, if it failed.
    */
   async function runBuild(env: string, pkg: string) {
      const res = await fetch(`${api(env, pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({}),
      });
      expect(res.status).toBe(201);
      const { id } = (await res.json()) as { id: string };
      let run: Record<string, unknown> = {};
      await pollUntil(async () => {
         run = (await (
            await fetch(`${api(env, pkg)}/materializations/${id}`)
         ).json()) as Record<string, unknown>;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(String(run.status));
      }, 240_000);
      const manifest = run.manifest as
         | {
              entries?: Record<string, Record<string, string>>;
              failures?: Record<
                 string,
                 { sourceName?: string; reason?: string }
              >;
           }
         | undefined;
      const entries = Object.values(manifest?.entries ?? {});
      const physical = (source: string) =>
         entries.find((e) => e.sourceName === source)?.physicalTableName;
      return {
         status: run.status,
         /** The extract's address: its table's name without the generation. */
         extract: physical("a")?.replace(/__g\d+$/, ""),
         extractTable: physical("a"),
         stored: physical("stored"),
         extractFailure: Object.values(manifest?.failures ?? {}).find(
            (f) => f.sourceName === "a",
         )?.reason,
      };
   }

   /** {@link runBuild}, which must build every source. */
   async function build(env: string, pkg: string) {
      const run = await runBuild(env, pkg);
      expect(run.status).toBe("MANIFEST_FILE_READY");
      expect(run.extractFailure).toBeUndefined();
      return run;
   }

   /**
    * {@link runBuild} after an in-load edit: the extract's build is refused,
    * and writes nothing: `address`'s generations in the destination are
    * still `written`.
    */
   async function refusedBuild(
      env: string,
      pkg: string,
      address: string,
      written: string[],
      pattern = "data/orders.csv",
   ) {
      const run = await runBuild(env, pkg);
      expect(run.extract).toBeUndefined();
      expect(run.extractFailure).toContain(
         `the package file ${pattern} it reads changed since the package loaded`,
      );
      expect(await generationTables(env, address)).toEqual(written);
      return run;
   }

   /** The rows of `table` in `env`'s destination. */
   async function destinationRows(env: string, table: string) {
      const instance = await DuckDBInstance.create(":memory:");
      const c = await instance.connect();
      try {
         await c.run("LOAD ducklake; LOAD postgres;");
         await c.run(`ATTACH ${lakes[env]}`);
         const reader = await c.runAndReadAll(
            `SELECT count(*)::INTEGER AS n FROM lake.extracts."${table}"`,
         );
         return Number(reader.getRowObjects()[0]?.n);
      } finally {
         c.closeSync();
         instance.closeSync();
      }
   }

   /** The generation tables of `address` in `env`'s destination, by name. */
   async function generationTables(env: string, address: string) {
      const instance = await DuckDBInstance.create(":memory:");
      const c = await instance.connect();
      try {
         await c.run("LOAD ducklake; LOAD postgres;");
         await c.run(`ATTACH ${lakes[env]}`);
         const reader = await c.runAndReadAll(
            `SELECT table_name FROM duckdb_tables() WHERE database_name = 'lake' AND schema_name = 'extracts' AND table_name LIKE '${address}__g%' ORDER BY table_name`,
         );
         return reader.getRowObjects().map((r) => String(r.table_name));
      } finally {
         c.closeSync();
         instance.closeSync();
      }
   }

   async function answer(env: string, pkg: string, query: string) {
      const res = await fetch(`${api(env, pkg)}/models/m.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ query, compactJson: true }),
      });
      const body = (await res.json()) as Record<string, unknown>;
      return res.status === 200
         ? { status: 200, rows: JSON.parse(String(body.result)) }
         : { status: res.status, code: String(body.message).split(":")[0] };
   }
   const extractCount = (env: string, pkg: string) =>
      answer(env, pkg, "run: a -> { aggregate: c is count() }");
   const storedTotal = (env: string, pkg: string) =>
      answer(env, pkg, "run: stored -> { aggregate: total }");

   async function reload(env: string, pkg: string) {
      const res = await fetch(`${api(env, pkg)}?reload=true`);
      expect(res.status).toBe(200);
      await res.body?.cancel();
   }

   beforeAll(async () => {
      const parsed = new URL(url!);
      const pg = {
         host: parsed.hostname,
         port: Number(parsed.port || 5432),
         userName: decodeURIComponent(parsed.username),
         password: decodeURIComponent(parsed.password),
      };
      admin = new PostgresConnection({ name: "admin", connectionString: url! });
      for (const db of [...Object.values(catalogDbs), originDb]) {
         await admin.runSQL(`CREATE DATABASE ${db}`);
      }
      origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${pg.userName}:${pg.password}@${pg.host}:${pg.port}/${originDb}`,
      });
      for (const table of ["orders", "amounts"]) {
         await origin.runSQL(
            `CREATE TABLE public.${table} (id bigint primary key, amount numeric(12,2))`,
         );
         await origin.runSQL(
            `INSERT INTO public.${table} VALUES (1, 1.10), (2, 2.20)`,
         );
      }
      const environments = [];
      for (const env of [WATCHED, MOUNTED]) {
         const data = tempDir(`wxr-data-${env}-`);
         cleanups.push(data.cleanup);
         const dataPath = data.dir + "/";
         const catalogDb = catalogDbs[env];
         const instance = await DuckDBInstance.create(":memory:");
         const w = await instance.connect();
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         lakes[env] =
            `'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`;
         await w.run(`ATTACH ${lakes[env]}`);
         await w.run("CREATE SCHEMA lake.extracts");
         w.closeSync();
         instance.closeSync();
         dirs[env] = {};
         for (const [name, text] of Object.entries(PACKAGES[env])) {
            const dir = tempDir(`wxr-${env}-${name}-`);
            cleanups.push(dir.cleanup);
            fs.writeFileSync(path.join(dir.dir, "m.malloy"), text);
            fs.mkdirSync(path.join(dir.dir, "data"));
            fs.writeFileSync(
               path.join(dir.dir, "data", "orders.csv"),
               CSV_ROWS,
            );
            if (name === "inc") {
               fs.writeFileSync(
                  path.join(dir.dir, "data", "events.csv"),
                  EVENTS,
               );
            }
            // A pattern's second file, which a spec removes.
            if (name === "glob") {
               fs.writeFileSync(
                  path.join(dir.dir, "data", "extra.csv"),
                  "id,amount\n5,5.5\n",
               );
            }
            fs.writeFileSync(
               path.join(dir.dir, "publisher.json"),
               JSON.stringify({ name, version: "0.0.1" }),
            );
            dirs[env][name] = dir.dir;
         }
         const catalog = {
            postgresConnection: { ...pg, databaseName: catalogDb },
         };
         environments.push({
            name: env,
            packages: Object.entries(dirs[env]).map(([name, location]) => ({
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
                  name: "credible",
                  type: "ducklake",
                  ducklakeConnection: {
                     catalog,
                     storage: { bucketUrl: dataPath },
                     destinationSchema: "extracts",
                  },
               },
            ],
         });
      }
      server = await spawnServer({
         config: { frozenConfig: false, environments },
         env: { PUBLISHER_WATCH_ENVIRONMENTS: `${WATCHED},${MOUNTED}` },
      });
      await server.waitUntilServing(200_000);
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.close();
      for (const db of [...Object.values(catalogDbs), originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const c of cleanups) c();
   });

   it("a reload with no change keeps the extract's generation and the stored table serving", async () => {
      const first = await build(WATCHED, "pg");
      expect(first.extract).toBeDefined();
      expect(await extractCount(WATCHED, "pg")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });
      expect(await storedTotal(WATCHED, "pg")).toEqual({
         status: 200,
         rows: [{ total: 3.3 }],
      });
      // Rows the built tables do not hold: live, either would answer them.
      await origin.runSQL("INSERT INTO public.orders VALUES (3, 3.30)");
      await origin.runSQL("INSERT INTO public.amounts VALUES (3, 3.30)");

      await reload(WATCHED, "pg");

      // From the generation, never 409 EXTRACT_AWAITING_BUILD.
      expect(await extractCount(WATCHED, "pg")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });
      // From the stored table, never live.
      expect(await storedTotal(WATCHED, "pg")).toEqual({
         status: 200,
         rows: [{ total: 3.3 }],
      });

      // A Postgres origin's address is its query's and connection's, never
      // its data's: a build after the change writes the same address.
      const second = await build(WATCHED, "pg");
      expect(second.extract).toBe(first.extract);
      expect(await extractCount(WATCHED, "pg")).toEqual({
         status: 200,
         rows: [{ c: 3 }],
      });
   });

   it("an edited package file moves the build plan and serving together, at a reload", async () => {
      const first = await build(MOUNTED, "csv");
      expect(first.stored).toBeDefined();
      expect(await extractCount(MOUNTED, "csv")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });

      fs.writeFileSync(
         path.join(dirs[MOUNTED].csv, "data", "orders.csv"),
         CSV_ROWS_EDITED,
      );
      // This environment is never reloaded on a save: the load's hash of
      // the file holds until a reload, for the plan and serving alike, so
      // a build that read the edit is refused rather than written under an
      // address that names the old bytes. The run still commits its stored
      // table; the extract, failed in it as any failed target is, awaits a
      // build, and never answers from rows its address does not name.
      for (let i = 0; i < 2; i++) {
         const next = await refusedBuild(MOUNTED, "csv", first.extract!, [
            first.extractTable!,
         ]);
         expect(next.stored).toBeDefined();
         expect(await extractCount(MOUNTED, "csv")).toMatchObject({
            status: 409,
            code: "EXTRACT_AWAITING_BUILD",
         });
      }

      // A reload hashes the file again: the old generation is not this
      // address's, so readers wait for a build, which writes the new one.
      await reload(MOUNTED, "csv");
      expect(await extractCount(MOUNTED, "csv")).toMatchObject({
         status: 409,
         code: "EXTRACT_AWAITING_BUILD",
      });
      const moved = await build(MOUNTED, "csv");
      expect(moved.extract).toBeDefined();
      expect(moved.extract).not.toBe(first.extract);
      expect(await extractCount(MOUNTED, "csv")).toEqual({
         status: 200,
         rows: [{ c: 3 }],
      });
      // And the next build's commit keeps it.
      expect((await build(MOUNTED, "csv")).extract).toBe(moved.extract);
      expect(await extractCount(MOUNTED, "csv")).toEqual({
         status: 200,
         rows: [{ c: 3 }],
      });
   });

   it("never serves a build of an edit that was undone before a reload", async () => {
      // An edit, a build, the edit undone, a reload: the address the reload
      // computes names the original bytes, so a generation built from the
      // edit must never be what it serves.
      const built = await build(MOUNTED, "repro");
      expect(await extractCount(MOUNTED, "repro")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });
      const csv = path.join(dirs[MOUNTED].repro, "data", "orders.csv");
      fs.writeFileSync(csv, CSV_ROWS_EDITED);
      await refusedBuild(MOUNTED, "repro", built.extract!, [
         built.extractTable!,
      ]);
      fs.writeFileSync(csv, CSV_ROWS);
      await reload(MOUNTED, "repro");
      // Never the edit's three rows: the refused build committed nothing.
      expect(await extractCount(MOUNTED, "repro")).toMatchObject({
         status: 409,
         code: "EXTRACT_AWAITING_BUILD",
      });
      await build(MOUNTED, "repro");
      expect(await extractCount(MOUNTED, "repro")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });
   });

   it("refuses a build after a file is added under its pattern, or a file it read is removed", async () => {
      const first = await build(MOUNTED, "glob");
      const written = [first.extractTable!];
      const data = path.join(dirs[MOUNTED].glob, "data");
      fs.writeFileSync(path.join(data, "more.csv"), "id,amount\n7,7.5\n");
      await refusedBuild(
         MOUNTED,
         "glob",
         first.extract!,
         written,
         "data/*.csv",
      );
      // A file the load read, removed: the pattern still matches orders.csv.
      fs.rmSync(path.join(data, "more.csv"));
      fs.rmSync(path.join(data, "extra.csv"));
      await refusedBuild(
         MOUNTED,
         "glob",
         first.extract!,
         written,
         "data/*.csv",
      );
   });

   it("refuses an incremental build's delta after an in-load edit, and leaves its table as it was", async () => {
      const first = await build(MOUNTED, "inc");
      expect(await extractCount(MOUNTED, "inc")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });
      fs.writeFileSync(
         path.join(dirs[MOUNTED].inc, "data", "events.csv"),
         EVENTS_EDITED,
      );
      // The next build is a delta into the generation's own table: its
      // transaction rolls back, so the table holds the rows it held.
      await refusedBuild(
         MOUNTED,
         "inc",
         first.extract!,
         [first.extractTable!],
         "data/events.csv",
      );
      expect(await destinationRows(MOUNTED, first.extractTable!)).toBe(2);
   });

   it("watch mode reloads a package when a data file its extract hashes is saved", async () => {
      const first = await build(WATCHED, "csv");
      expect(await extractCount(WATCHED, "csv")).toEqual({
         status: 200,
         rows: [{ c: 2 }],
      });

      fs.writeFileSync(
         path.join(dirs[WATCHED].csv, "data", "orders.csv"),
         CSV_ROWS_EDITED,
      );
      // The save reloads the package: the address moves, so its readers
      // wait for a build.
      let last: Answer | undefined;
      await pollUntil(async () => {
         last = await extractCount(WATCHED, "csv");
         return last.status === 409;
      }, 60_000);
      expect(last).toMatchObject({
         status: 409,
         code: "EXTRACT_AWAITING_BUILD",
      });

      const moved = await build(WATCHED, "csv");
      expect(moved.extract).not.toBe(first.extract);
      expect(await extractCount(WATCHED, "csv")).toEqual({
         status: 200,
         rows: [{ c: 3 }],
      });
      // A reload with nothing changed keeps it.
      await reload(WATCHED, "csv");
      expect(await extractCount(WATCHED, "csv")).toEqual({
         status: 200,
         rows: [{ c: 3 }],
      });
   });
});
