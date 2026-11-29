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
import { PostgresConnection } from "@malloydata/db-postgres";
import {
   spawnServer,
   tempDir,
   writeSourcePackage,
   type SpawnedServer,
} from "../../harness/spawn_server";
import { pollFor, TERMINAL_STATUSES } from "../materialization/polling";

/**
 * A read served from a storage destination is metered: one statement_usage
 * record per statement, naming the destination by its configured name (never
 * the served copy's internal alias), with the catalog the destination attaches
 * and surface `serve`.
 *
 * The hosted shape: a storage destination `credible` and a managed DuckLake
 * connection `credible` share the name, on different catalogs (as before a
 * cutover, when the destination still points at a legacy one). Each storage
 * leg (the served copy, a stored rollup, a persisted view, a persisted query)
 * is recorded once, under the destination; a live query through the managed
 * connection once, under the connection; a database-tier table on an
 * unmanaged warehouse, as before, not at all.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

setDefaultTimeout(300_000);

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;

type UsageRecord = Record<string, unknown>;

/** Every statement_usage record the server has logged, in order. */
function usageRecords(server: SpawnedServer): UsageRecord[] {
   const out: UsageRecord[] = [];
   for (const line of server.output().split("\n")) {
      // eslint-disable-next-line no-control-regex
      const clean = line.replace(/\x1b\[[0-9;]*m/g, "");
      const at = clean.indexOf("statement_usage {");
      if (at < 0) continue;
      out.push(JSON.parse(clean.slice(at + "statement_usage ".length)));
   }
   return out;
}

/** The records logged while `act` ran, once the log has caught up. */
async function recordsDuring<T>(
   server: SpawnedServer,
   act: () => Promise<T>,
): Promise<{ records: UsageRecord[]; result: T }> {
   const before = usageRecords(server).length;
   const result = await act();
   await new Promise((resolve) => setTimeout(resolve, 300));
   return { records: usageRecords(server).slice(before), result };
}

const MODEL = `##! experimental.persistence
source: orders is pg.table('public.orders')

#@ persist name="stored_totals" storage="credible"
source: stored_totals is orders -> { group_by: g; aggregate: total is amount.sum() }

source: rolled is orders extend {
  #(rollup) grain=[g] storage="credible"
  measure: total is amount.sum()
}

source: viewed is orders extend {
  measure: total is amount.sum()
  #@ persist storage="credible"
  view: by_g is { group_by: g; aggregate: total }
}

#@ persist storage="credible"
query: stored_query is orders -> { group_by: g; aggregate: total is amount.sum() }

#@ persist name="db_totals"
source: db_totals is orders -> { group_by: g; aggregate: total is amount.sum() }
`;

const EXPECTED = [
   { g: "a", total: 40 },
   { g: "b", total: 20 },
];

describe.skipIf(!url)(
   "statement_usage: reads served from a storage destination",
   () => {
      const token = Math.random().toString(36).slice(2, 8);
      const warehouse = `served_wh_${token}`;
      const catalogDb = `served_cat_${token}`;
      const pkg = writeSourcePackage("pa", {
         "model.malloy": MODEL,
         "live.malloy": 'source: lake_live is credible.sql("SELECT 1 AS x")\n',
      });
      const lake = tempDir("served-lake-");
      const view = tempDir("served-view-");
      let admin: PostgresConnection;
      let server: SpawnedServer;
      const api = () => `${server.baseUrl}/api/v0/environments/e1/packages/pa`;

      async function query(
         body: Record<string, unknown>,
         model = "model.malloy",
      ): Promise<{ rows: unknown; servedBy?: string }> {
         const res = await fetch(`${api()}/models/${model}/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ ...body, compactJson: true }),
         });
         const json = (await res.json()) as {
            result?: string;
            message?: string;
            path?: { servedBy?: { kind?: string } };
         };
         if (!json.result) {
            throw new Error(`${JSON.stringify(body)}: ${json.message}`);
         }
         return {
            rows: JSON.parse(json.result),
            servedBy: json.path?.servedBy?.kind,
         };
      }

      beforeAll(async () => {
         admin = new PostgresConnection({
            name: "admin",
            connectionString: url!,
         });
         // A binary collation, so a stored string order serves.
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
                        // The tenant's own warehouse: not managed.
                        {
                           name: "pg",
                           type: "postgres",
                           postgresConnection: {
                              ...pg,
                              databaseName: warehouse,
                           },
                        },
                        // The managed connection view the host bills.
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
                                 metadataSchema: "view_catalog",
                              },
                              storage: { bucketUrl: view.dir },
                              readOnly: false,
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
                                 metadataSchema: "legacy_catalog",
                              },
                              storage: { bucketUrl: lake.dir },
                           },
                        },
                     ],
                  },
               ],
            },
            env: {},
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
         view.cleanup();
      });

      /** One served read: its rows, the leg that answered, its records. */
      async function served(body: Record<string, unknown>) {
         const { records, result } = await recordsDuring(server, () =>
            query(body),
         );
         return { records, ...result };
      }

      /** The one record a storage-served read logs. */
      function expectOneDestinationRecord(records: UsageRecord[]): void {
         expect(records).toHaveLength(1);
         expect(records[0]).toMatchObject({
            event: "statement_usage",
            environment: "e1",
            connection: "credible",
            catalog: "legacy_catalog",
            surface: "serve",
            package: "pa",
            status: "ok",
         });
         expect(typeof records[0].statement_id).toBe("string");
         expect(JSON.stringify(records)).not.toContain("__publisher_storage_");
      }

      it("the served copy: one record, under the destination", async () => {
         const r = await served({
            query: "run: stored_totals -> { select: g, total; order_by: g }",
         });
         expect(r.servedBy).toBe("materialized");
         expect(r.rows).toEqual(EXPECTED);
         expectOneDestinationRecord(r.records);
      });

      it("a stored rollup: one record, under the destination", async () => {
         const r = await served({
            query: "run: rolled -> { group_by: g; aggregate: total; order_by: g }",
         });
         expect(r.servedBy).toBe("rollup");
         expect(r.rows).toEqual(EXPECTED);
         expectOneDestinationRecord(r.records);
      });

      it("a persisted view: one record, under the destination", async () => {
         const r = await served({ query: "run: viewed -> by_g" });
         expect(r.servedBy).toBe("view");
         expectOneDestinationRecord(r.records);
      });

      it("a persisted query: one record, under the destination", async () => {
         const r = await served({ queryName: "stored_query" });
         expect(r.servedBy).toBe("query");
         expectOneDestinationRecord(r.records);
      });

      it("each served read gets a statement_id of its own", async () => {
         const first = await served({
            query: "run: stored_totals -> { select: g, total; order_by: g }",
         });
         const second = await served({
            query: "run: stored_totals -> { select: g, total; order_by: g }",
         });
         expect(first.records[0].statement_id).not.toBe(
            second.records[0].statement_id,
         );
      });

      it("a database-tier table on the unmanaged warehouse: no record, as before", async () => {
         const r = await served({
            query: "run: db_totals -> { select: g, total; order_by: g }",
         });
         expect(r.servedBy).toBe("materialized");
         expect(r.rows).toEqual(EXPECTED);
         expect(r.records).toEqual([]);
      });

      it("a live query through the managed connection: one record, under the connection's own catalog", async () => {
         const { records, result } = await recordsDuring(server, () =>
            query({ query: "run: lake_live -> { select: x }" }, "live.malloy"),
         );
         expect(result.rows).toEqual([{ x: 1 }]);
         expect(records).toHaveLength(1);
         expect(records[0]).toMatchObject({
            connection: "credible",
            catalog: "view_catalog",
            surface: "serve",
            status: "ok",
         });
      });

      it("the alias appears in no record the server logged", () => {
         const all = usageRecords(server);
         expect(all.length).toBeGreaterThan(0);
         expect(JSON.stringify(all)).not.toContain("__publisher_storage_");
         // Builds are recorded as they were (surface `build`), never as `serve`.
         for (const record of all.filter((r) => r.surface === "build")) {
            expect(record.connection).toBe("credible");
         }
      });
   },
);
