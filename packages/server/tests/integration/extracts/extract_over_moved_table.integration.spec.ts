// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over a stored table that moves to a new address, on a real
 * server, in UTC and in another time zone. A column of the origin is retyped,
 * which moves the stored table; the extract that reads it, addressed by its
 * text, stays where it is. The extract keeps the rows it copied from the old
 * table until its next build, which copies the new table's: the live query's
 * rows. The stored table here reads the origin itself, not another stored
 * table.
 *
 * The old table's days are changed before the extract copies them, so that
 * its rows and the live query's differ.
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
const ENV = "e";

/** Each package's zone, and the day order 1 (midnight UTC) falls in there. */
const ZONES = {
   moved_utc: { zone: "UTC", firstDay: "2026-01-01T00:00:00.000Z" },
   moved_paris: { zone: "Europe/Paris", firstDay: "2025-12-31T23:00:00.000Z" },
} as const;
type Pkg = keyof typeof ZONES;
const PACKAGES = Object.keys(ZONES) as Pkg[];

/** A stored source of days, its extract, and the same days read live. */
function model(pkg: Pkg): string {
   const tz = `timezone: '${ZONES[pkg].zone}'`;
   return `##! experimental.persistence
source: live is pg.table('public.${pkg}') -> { ${tz}; group_by: id, order_day is updated_at.day }

#(materialize)
source: t is pg.table('public.${pkg}') -> { ${tz}; group_by: id, qty, order_day is updated_at.day }

#(extract) into="credible.e_${pkg}" freshness.window="1h"
query: e_extract is t -> { ${tz}; group_by: id, order_day }

source: e is credible.table('e_${pkg}') extend { measure: n is count() }
`;
}

type Entry = {
   sourceEntityId?: string;
   sourceName?: string;
   physicalTableName?: string;
   extract?: {
      upstreams?: { sourceEntityId?: string; physicalTableName?: string }[];
   };
};
type Run = {
   status?: string;
   manifest?: {
      entries?: Record<string, Entry>;
      failures?: Record<string, { reason?: string }>;
   };
};
type Row = { id: number; order_day: string };

describe.skipIf(!url)("an extract over a stored table that moves", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `xmt_catalog_${token}`;
   const originDb = `xmt_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   const cleanups: (() => void)[] = [];
   let server: SpawnedServer;

   const api = (pkg: Pkg) =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${pkg}`;

   /** Build the package, and answer the run's entries once it settled. */
   async function build(pkg: Pkg): Promise<Entry[]> {
      const res = await fetch(`${api(pkg)}/materializations`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: "{}",
      });
      expect(res.status).toBe(201);
      const created = (await res.json()) as { id: string };
      let settled: Run = {};
      await pollUntil(async () => {
         settled = (await (
            await fetch(`${api(pkg)}/materializations/${created.id}`)
         ).json()) as Run;
         return [
            "MANIFEST_FILE_READY",
            "FAILED",
            "CANCELLED",
            "MANIFEST_FAILED",
         ].includes(String(settled.status));
      }, 240_000);
      expect([settled.status, settled.manifest?.failures ?? {}]).toEqual([
         "MANIFEST_FILE_READY",
         {},
      ]);
      return Object.values(settled.manifest?.entries ?? {});
   }

   /** The rows of `source`, by id; a query that fails answers its status and body. */
   async function rowsOf(pkg: Pkg, source: string): Promise<Row[] | unknown> {
      const res = await fetch(`${api(pkg)}/models/m.malloy/query`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            // An extract's days were cut by its build: its reader sets no zone.
            query: `run: ${source} -> { ${source === "e" ? "" : `timezone: '${ZONES[pkg].zone}'; `}group_by: id, order_day; order_by: id }`,
            compactJson: true,
         }),
      });
      const body = (await res.json()) as { result?: string };
      if (res.status !== 200) return { status: res.status, body };
      return (JSON.parse(String(body.result)) as Row[]).map((r) => ({
         id: Number(r.id),
         order_day: r.order_day,
      }));
   }

   /** Poll `source` until it answers `rows`, then assert that it does. */
   async function settlesOn(pkg: Pkg, source: string, rows: Row[]) {
      let answer: unknown;
      await pollUntil(async () => {
         answer = await rowsOf(pkg, source);
         return Bun.deepEquals(answer, rows);
      }, 60_000).catch(() => undefined);
      expect([pkg, source, answer]).toEqual([pkg, source, rows]);
   }

   /** The planned addresses: the stored source `t`'s and the extract's. */
   async function addresses(pkg: Pkg) {
      const plan = (await (await fetch(`${api(pkg)}/build-plan`)).json()) as {
         sources?: Record<
            string,
            { name?: string; sourceEntityId: string; extract?: unknown }
         >;
      };
      const planned = Object.values(plan.sources ?? {});
      const stored = planned.find((s) => s.name === "t")?.sourceEntityId;
      const extract = planned.find((s) => s.extract)?.sourceEntityId;
      expect(stored).toBeDefined();
      expect(extract).toBeDefined();
      return { stored: stored!, extract: extract! };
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
      await admin.runSQL(`CREATE DATABASE ${catalogDb}`);
      await admin.runSQL(`CREATE DATABASE ${originDb}`);
      origin = new PostgresConnection({
         name: "seed",
         connectionString: `postgres://${encodeURIComponent(pg.userName)}:${encodeURIComponent(pg.password)}@${pg.host}:${pg.port}/${originDb}`,
      });
      const data = tempDir("xmt-data-");
      cleanups.push(data.cleanup);
      const dataPath = data.dir + "/";
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      await w.run(
         "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
      );
      await w.run(
         `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
      );
      await w.run("CREATE SCHEMA credible.extracts");
      w.closeSync();
      instance.closeSync();
      const packages: { name: string; location: string }[] = [];
      for (const pkg of PACKAGES) {
         await origin.runSQL(
            `CREATE TABLE public.${pkg} (id bigint primary key, qty integer, updated_at timestamp)`,
         );
         await origin.runSQL(
            `INSERT INTO public.${pkg} VALUES (1, 1, '2026-01-01'), (2, 2, '2026-01-02 12:00')`,
         );
         const dir = tempDir(`xmt-${pkg}-`);
         cleanups.push(dir.cleanup);
         fs.writeFileSync(path.join(dir.dir, "m.malloy"), model(pkg));
         fs.writeFileSync(
            path.join(dir.dir, "publisher.json"),
            JSON.stringify({ name: pkg, version: "0.0.1" }),
         );
         packages.push({ name: pkg, location: dir.dir });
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
                  packages,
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
               },
            ],
         },
         // A watched package is served from its folder, so a reload reads the
         // origin's columns again; a published version would be unchanged.
         env: { PUBLISHER_WATCH_ENVIRONMENTS: ENV },
      });
      await server.waitUntilServing(150_000);
   });

   afterAll(async () => {
      await server?.stop();
      await origin?.close();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
   });

   it.each(PACKAGES)(
      "keeps its rows until its next build, then holds the live query's (%s)",
      async (pkg) => {
         const live = (await rowsOf(pkg, "live")) as Row[];
         expect(live).toHaveLength(2);
         expect(live[0]).toEqual({
            id: 1,
            order_day: ZONES[pkg].firstDay,
         });

         // The extract copies the stored table's rows, whose days are then
         // made to differ from the live query's.
         const first = await build(pkg);
         const oldTable = first.find((e) => e.sourceName === "t")!;
         await settlesOn(pkg, "e", live);
         await origin.runSQL(
            `UPDATE ${oldTable.physicalTableName} SET order_day = order_day - interval '1 day'`,
         );
         const old = live.map((r) => ({
            id: r.id,
            order_day: new Date(
               Date.parse(r.order_day) - 86_400_000,
            ).toISOString(),
         }));
         await build(pkg);
         await settlesOn(pkg, "e", old);

         // The table moves; the extract does not.
         const before = await addresses(pkg);
         expect(before.stored).toBe(oldTable.sourceEntityId!);
         await origin.runSQL(
            `ALTER TABLE public.${pkg} ALTER COLUMN qty TYPE bigint`,
         );
         const reloaded = await fetch(`${api(pkg)}?reload=true`);
         expect(reloaded.status).toBe(200);
         await reloaded.body?.cancel();
         const after = await addresses(pkg);
         expect(after.stored).not.toBe(before.stored);
         expect(after.extract).toBe(before.extract);

         // Until the next build, the moved source answers live and the
         // extract keeps what it copied.
         expect(await rowsOf(pkg, "t")).toEqual(live);
         expect(await rowsOf(pkg, "e")).toEqual(old);

         // The next build stores the table anew and copies it.
         const next = await build(pkg);
         const newTable = next.find((e) => e.sourceName === "t")!;
         expect(newTable.sourceEntityId).toBe(after.stored);
         expect(next.find((e) => e.extract)?.extract?.upstreams).toEqual([
            expect.objectContaining({
               sourceEntityId: after.stored,
               physicalTableName: newTable.physicalTableName,
            }),
         ]);
         await settlesOn(pkg, "e", live);
         expect(await rowsOf(pkg, "t")).toEqual(live);
      },
   );
});
