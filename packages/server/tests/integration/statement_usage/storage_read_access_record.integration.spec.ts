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
import { readdirSync, statSync } from "node:fs";
import * as path from "node:path";
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

/**
 * A query a storage destination answers carries `storageRead` in its access
 * record, through the real server: the destination's DuckDB turns its read
 * log on before it is locked, the query's session reads its own rows back,
 * and the record says what the query read. The build event carries the
 * stored table's files, bytes and row groups.
 *
 * The destination's storage is a local directory, so the read makes no HTTP
 * request: `httpRequests` and `bytesFetched` are 0, and the row groups and
 * files are the stored table's own, which the files on disk give.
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

const MODEL = `##! experimental.persistence
source: orders is pg.table('public.orders')

#@ persist name="stored_totals" storage="credible"
source: stored_totals is orders -> { group_by: g; aggregate: total is amount.sum() }
`;

function parquetFiles(dir: string): string[] {
   return readdirSync(dir, { recursive: true })
      .map(String)
      .filter((f) => f.endsWith(".parquet"))
      .map((f) => path.join(dir, f));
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
                        ],
                        storageDestinations: [
                           {
                              name: "credible",
                              type: "ducklake",
                              ducklakeConnection: {
                                 catalog: {
                                    postgresConnection: {
                                       ...pg,
                                       databaseName: catalogDb,
                                    },
                                 },
                                 storage: { bucketUrl: lake.dir },
                              },
                           },
                        ],
                     },
                  ],
               },
               env: { PUBLISHER_DUCKDB_STORAGE_READ_STATS: String(enabled) },
            });
            await server.waitUntilServing(120_000);
            const created = (await (
               await fetch(`${api()}/materializations`, {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: "{}",
               })
            ).json()) as { id: string };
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
            it("a stored read carries what it read, and the build what it wrote", async () => {
               const record = await accessRecordOf(
                  "run: stored_totals -> { select: g, total; order_by: g }",
               );
               expect(record.servedFrom).toBeTruthy();
               const files = parquetFiles(lake.dir);
               expect(files).toHaveLength(1);
               expect(record.storageRead).toEqual({
                  httpRequests: 0,
                  bytesFetched: 0,
                  cacheBytesMissed: 0,
                  rowGroupsRead: 1,
                  filesRead: 1,
                  instanceSpillBytes: 0,
                  queueWaitMs: expect.any(Number),
                  coldRead: false,
                  notMeasured: [],
               });
               const builds = logged(server, "materialization.build.finished");
               expect(builds).toHaveLength(1);
               expect(builds[0].storedTable).toEqual({
                  files: 1,
                  bytes: statSync(files[0]).size,
                  rowGroups: 1,
               });
            });

            it("a second stored read is measured as well, not lost to the log being emptied", async () => {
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
            it("off: no storageRead, and no storedTable on the build", async () => {
               const record = await accessRecordOf(
                  "run: stored_totals -> { select: g, total; order_by: g }",
               );
               expect(record.servedFrom).toBeTruthy();
               expect(record.storageRead).toBeUndefined();
               expect(record.storageReadUnavailable).toBeUndefined();
               const builds = logged(server, "materialization.build.finished");
               expect(builds).toHaveLength(1);
               expect(builds[0].storedTable).toBeUndefined();
            });
         }
      });
   }
});
