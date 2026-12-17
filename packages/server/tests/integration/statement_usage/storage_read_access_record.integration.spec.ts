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
import { DuckDBInstance } from "@duckdb/node-api";
import { statSync } from "node:fs";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

/**
 * A query an extract answers carries `storageRead` in its access record,
 * through the real server: the extract's statements run on sessions of its
 * storage destination, whose DuckDB turns its read log on before it is
 * locked; the query's session reads its own rows back, and the record says
 * what the query read. The extract's build event carries its table's files
 * and bytes, setting or no setting.
 *
 * The destination's storage is a local directory, so the read makes no HTTP
 * request: `httpRequests` and `bytesFetched` are 0, and the row groups and
 * files are the extract table's own, which the files on disk give.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

type LogRecord = Record<string, unknown>;

/** Every record the server logged under `message`, in order. */
function logged(server: SpawnedServer, message: string): LogRecord[] {
   const out: LogRecord[] = [];
   for (const line of server.output().split("\n")) {
      // eslint-disable-next-line no-control-regex
      const clean = line.replace(/\x1b\[[0-9;]*m/g, "");
      const at = clean.indexOf(`${message} {`);
      if (at < 0) continue;
      out.push(JSON.parse(clean.slice(at + message.length + 1)));
   }
   return out;
}

const MODEL = `#(extract) into="lake.stored_totals" freshness.window="1h"
query: stored_totals_extract is pg.table('public.orders') -> {
  group_by: g
  aggregate: total is amount.sum()
}

source: stored_totals is lake.table('stored_totals')

source: orders is pg.table('public.orders')
`;

/**
 * The live data files of the extract's table, as DuckLake's own catalog
 * lists them. The data path also holds files no table reads any more, and
 * the lake can hold other tables, so neither the directory nor every table
 * is the answer. Fails, naming every table, when the extract's is not the
 * one live generation table named after it.
 */
async function liveDataFiles(attach: string): Promise<string[]> {
   const instance = await DuckDBInstance.create(":memory:");
   const c = await instance.connect();
   try {
      await c.run("LOAD ducklake; LOAD postgres;");
      await c.run(attach);
      const tables = (
         await c.runAndReadAll(
            "SELECT schema_name, table_name FROM duckdb_tables() WHERE database_name = 'lake'",
         )
      ).getRowObjects() as { schema_name: string; table_name: string }[];
      const byTable = new Map<string, string[]>();
      for (const t of tables) {
         const rows = (
            await c.runAndReadAll(
               `SELECT data_file FROM ducklake_list_files('lake', '${t.table_name}', schema => '${t.schema_name}')`,
            )
         ).getRowObjects() as { data_file: string }[];
         byTable.set(
            `${t.schema_name}.${t.table_name}`,
            rows.map((r) => r.data_file),
         );
      }
      // The extract's rows are in its generation tables; its `__head` is a
      // one-row table naming the current generation, which a read of the
      // extract does not scan.
      const ours = [...byTable].filter(
         ([name, files]) =>
            name.includes("stored_totals") &&
            !name.endsWith("__head") &&
            files.length > 0,
      );
      if (ours.length !== 1) {
         throw new Error(
            `expected one live stored_totals generation table, got: ${JSON.stringify(Object.fromEntries(byTable))}`,
         );
      }
      return ours[0][1];
   } finally {
      c.closeSync();
      instance.closeSync();
   }
}

describe.skipIf(!url)("storageRead in the access record", () => {
   for (const enabled of [true, false]) {
      describe(`duckdb.storageReadStats ${enabled ? "on" : "off"}`, () => {
         const token = Math.random().toString(36).slice(2, 8);
         const warehouse = `sr_wh_${token}`;
         const catalogDb = `sr_cat_${token}`;
         const pkg = writeSourcePackage("pa", { "model.malloy": MODEL });
         const lake = tempDir("sr-lake-");
         let admin: PostgresConnection;
         let attach = "";
         let server: SpawnedServer;
         const api = () =>
            `${server.baseUrl}/api/v0/environments/e1/packages/pa`;

         beforeAll(async () => {
            admin = new PostgresConnection({
               name: "admin",
               connectionString: url!,
            });
            await admin.runSQL(
               `CREATE DATABASE ${warehouse} LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
            );
            await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
            const parsed = new URL(url!);
            const pg = {
               host: parsed.hostname,
               port: Number(parsed.port || 5432),
               userName: decodeURIComponent(parsed.username),
               password: decodeURIComponent(parsed.password),
            };
            const wh = new PostgresConnection({
               name: "wh",
               connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouse}`,
            });
            await wh.runSQL(`CREATE TABLE orders (id int, g text, amount int)`);
            await wh.runSQL(
               `INSERT INTO orders VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30)`,
            );
            await wh.close();
            // The catalog and the destination schema exist before the
            // server starts, as a host provisions them: the build writes into
            // the schema and creates neither.
            const dataPath = lake.dir + "/";
            const instance = await DuckDBInstance.create(":memory:");
            const w = await instance.connect();
            await w.run(
               "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
            );
            attach = `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS lake (DATA_PATH '${dataPath}')`;
            await w.run(attach);
            await w.run("CREATE SCHEMA lake.extracts");
            w.closeSync();
            instance.closeSync();
            const catalogOf = (p: typeof pg) => ({
               postgresConnection: { ...p, databaseName: catalogDb },
            });
            server = await spawnServer({
               config: {
                  frozenConfig: false,
                  environments: [
                     {
                        name: "e1",
                        packages: [{ name: "pa", location: pkg.dir }],
                        connections: [
                           {
                              name: "pg",
                              type: "postgres",
                              postgresConnection: {
                                 ...pg,
                                 databaseName: warehouse,
                              },
                           },
                           {
                              name: "lake",
                              type: "ducklake",
                              managed: true,
                              ducklakeConnection: {
                                 catalog: catalogOf(pg),
                                 storage: { bucketUrl: dataPath },
                              },
                           },
                        ],
                        storageDestinations: [
                           {
                              name: "lake",
                              type: "ducklake",
                              ducklakeConnection: {
                                 catalog: catalogOf(pg),
                                 storage: { bucketUrl: dataPath },
                                 destinationSchema: "extracts",
                              },
                           },
                        ],
                     },
                  ],
               },
               env: { PUBLISHER_DUCKDB_STORAGE_READ_STATS: String(enabled) },
            });
            await server.waitUntilServing(120_000);
            const posted = await fetch(`${api()}/materializations`, {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: "{}",
            });
            const created = (await posted.json()) as { id: string };
            // A refused build has no id to poll: say why, not "did not settle".
            if (posted.status !== 201) {
               throw new Error(
                  `build refused ${posted.status}: ${JSON.stringify(created)}`,
               );
            }
            const run = await pollFor(
               async () =>
                  (await (
                     await fetch(`${api()}/materializations/${created.id}`)
                  ).json()) as { status: string; error?: string },
               (m) => TERMINAL_STATUSES.includes(m.status),
               "the build did not settle",
               180_000,
            );
            if (run.status !== "MANIFEST_FILE_READY") {
               throw new Error(`build ${run.status}: ${run.error}`);
            }
         });

         afterAll(async () => {
            await server?.stop();
            for (const db of [warehouse, catalogDb]) {
               await admin
                  ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
                  .catch(() => undefined);
            }
            await admin?.close().catch(() => undefined);
            pkg.cleanup();
            lake.cleanup();
         });

         /** Run `query` and return its access record. */
         async function accessRecordOf(query: string): Promise<LogRecord> {
            const before = logged(server, "Access record").length;
            const res = await fetch(`${api()}/models/model.malloy/query`, {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({ query, compactJson: true }),
            });
            const json = (await res.json()) as { result?: string };
            expect(JSON.parse(json.result!)).toEqual([
               { g: "a", total: 40 },
               { g: "b", total: 20 },
            ]);
            await new Promise((resolve) => setTimeout(resolve, 300));
            const records = logged(server, "Access record").slice(before);
            expect(records).toHaveLength(1);
            return records[0];
         }

         if (enabled) {
            it("an extract read carries what it read, and the build what it wrote", async () => {
               const record = await accessRecordOf(
                  "run: stored_totals -> { select: g, total; order_by: g }",
               );
               expect(record.servedFrom).toBe("extract");
               const files = await liveDataFiles(attach);
               expect(files).toHaveLength(1);
               expect(record.storageRead).toEqual({
                  httpRequests: 0,
                  bytesFetched: 0,
                  rowGroupsRead: 1,
                  filesRead: 1,
               });
               const builds = logged(server, "materialization.build.finished");
               expect(builds).toHaveLength(1);
               expect(builds[0].storedTable).toEqual({
                  files: 1,
                  bytes: statSync(files[0]).size,
               });
            });

            it("a live read carries no storageRead", async () => {
               const before = logged(server, "Access record").length;
               const res = await fetch(`${api()}/models/model.malloy/query`, {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                     query: "run: orders -> { aggregate: n is count() }",
                  }),
               });
               // An error record carries no storageRead either, so the query
               // must have answered, and from the warehouse.
               expect(res.status).toBe(200);
               await new Promise((resolve) => setTimeout(resolve, 300));
               const records = logged(server, "Access record").slice(before);
               expect(records).toHaveLength(1);
               expect(records[0]).toMatchObject({ outcome: "ok", status: 200 });
               // A live answer records servedFrom as null: no extract, no table.
               expect(records[0].servedFrom ?? null).toBeNull();
               expect(records[0].storageRead).toBeUndefined();
               expect(records[0].storageReadUnavailable).toBeUndefined();
            });

            it("a second extract read is measured as well, not lost to the log being emptied", async () => {
               const record = await accessRecordOf(
                  "run: stored_totals -> { select: g, total; order_by: g }",
               );
               expect(record.storageRead).toMatchObject({
                  rowGroupsRead: 1,
                  filesRead: 1,
               });
               expect(record.storageReadUnavailable).toBeUndefined();
            });
         } else {
            it("off: no storageRead; the build still says what it wrote", async () => {
               const record = await accessRecordOf(
                  "run: stored_totals -> { select: g, total; order_by: g }",
               );
               expect(record.servedFrom).toBe("extract");
               expect(record.storageRead).toBeUndefined();
               expect(record.storageReadUnavailable).toBeUndefined();
               const builds = logged(server, "materialization.build.finished");
               expect(builds).toHaveLength(1);
               expect(builds[0].storedTable).toMatchObject({ files: 1 });
            });
         }
      });
   }
});
