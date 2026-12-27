// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An incremental `#(materialize)` source with a `merge_key=` whose delta reads
 * the same key on two rows of the source, its table in a Postgres warehouse
 * or a DuckDB connection.
 *
 * A delta is the source's own rows in a range, so a key it repeats is one the
 * source repeats, and live returns both rows. A merge cannot store both:
 * Postgres refuses the delta ("MERGE command cannot affect row a second
 * time"). The delta fails its key guard, rolls back, and the source is rebuilt in full, which stores live's
 * rows as they are: reason `merge_key_not_unique`, a package warning naming
 * the source, cleared once a delta of it commits.
 *
 * DuckDB raises nothing on such a merge: it updates the stored row from either
 * delta row, or inserts both when the key is new. So on DuckDB the guard in
 * the merge's own statement is the only thing between a repeated key and a
 * table that differs from live, and a caller-scoped source's match scope the
 * only thing between one caller's refresh and another caller's rows. The
 * DuckDB describe runs everywhere.
 *
 * The Postgres describe is opt-in: set PUBLISHER_TEST_POSTGRES_URL to a server the test may create
 * and drop databases on, e.g. `postgresql://postgres:pw@127.0.0.1:5432/postgres`.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import {
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
   setDefaultTimeout,
   spyOn,
} from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import { Environment } from "../../src/service/environment/environment";
import { parsePackageName } from "../../src/service/core/identity";
import { splitManifestEntries } from "../../src/service/materialization/run/manifest_loader";
import type { MaterializationService } from "../../src/service/materialization/run/materialization_service";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import type {
   Materialization,
   ResourceRepository,
} from "../../src/storage/DatabaseInterface";
import type { DuckDBConnection } from "../../src/storage/duckdb/DuckDBConnection";
import { freshLoadPool } from "../../src/test_helpers/conformance/package_runner";
import { serviceOverEnvironment } from "../../src/test_helpers/materialization_service_harness";
import { installSettings } from "../../src/test_helpers/settings_env";
import { writePackageFiles } from "../../src/test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../src/test_helpers/temp_storage";
import { bindTables, heldModel } from "../../src/test_helpers/spec_environment";

const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const ENV = "e1";
const ENV_ID = "env-1";
const PKG = "pkg";
const WARNING = "incremental-merge-key-not-unique";

setDefaultTimeout(600_000);

type Entry = {
   sourceName: string;
   refresh?: string;
   mergeKeyNotUnique?: { mergeKeys: string[] };
};

/** Rows `ago` minutes before now, in the session's zone (UTC). */
const stamped = (rows: [number | null, number, number][]) =>
   rows
      .map(
         ([id, ago, amt]) =>
            `(${id ?? "NULL"}, LOCALTIMESTAMP(0) - INTERVAL '${ago} minutes', ${amt})`,
      )
      .join(", ");

/** `events`' stored table, as a build's manifest names it. */
function physicalTableOf(m: Materialization): string {
   return Object.values(
      (
         m.manifest as {
            entries: Record<
               string,
               { sourceName?: string; physicalTableName: string }
            >;
         }
      ).entries,
   ).find((e) => e.sourceName === "events")!.physicalTableName;
}

describe.skipIf(!POSTGRES_URL)(
   "an incremental merge whose delta repeats a key",
   () => {
      describe("[database]", () => {
         let token = "";
         let warehouse = "";
         /** The first build, a full one, before each case. */
         let seeded: Materialization;
         let admin: PostgresConnection;
         let wh: PostgresConnection;
         let root: string;
         let db: DuckDBConnection;
         let repo: ResourceRepository;
         let env: Environment | undefined;
         let service: MaterializationService;
         let restore = () => {};

         const model = () => `##! experimental.persistence
source: ev is pg.table('public.ev')

#(materialize) name="events" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }

source: live_events is ev -> { select: id, loaded_at, amt }

source: evj is pg.table('public.evj')

#(materialize) name="events_json" refresh="incremental" watermark="loaded_at" merge_key="payload"
source: events_json is evj -> { select: payload, loaded_at, amt }
`;

         async function build(
            options: { reseed?: boolean; failing?: boolean } = {},
         ): Promise<Materialization> {
            const { failing, ...runOptions } = options;
            const created = await service.createMaterialization(
               ENV,
               PKG,
               runOptions as never,
            );
            const running = (
               service as unknown as {
                  runningAbortControllers: Map<string, unknown>;
               }
            ).runningAbortControllers;
            const deadline = Date.now() + 300_000;
            for (;;) {
               const m = await repo.getMaterializationById(created.id);
               if (
                  m &&
                  ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
                     m.status,
                  )
               ) {
                  while (running.has(created.id)) {
                     await new Promise((resolve) => setTimeout(resolve, 10));
                  }
                  const settled = (await repo.getMaterializationById(
                     created.id,
                  ))!;
                  if (failing) return settled;
                  expect([settled.status, settled.error]).toEqual([
                     "MANIFEST_FILE_READY",
                     null,
                  ]);
                  const manifest = settled.manifest as {
                     failures?: unknown;
                  };
                  expect(manifest.failures ?? {}).toEqual({});
                  return settled;
               }
               if (Date.now() > deadline) throw new Error("run never settled");
               await new Promise((resolve) => setTimeout(resolve, 50));
            }
         }

         const refreshOf = (
            m: Materialization,
            source = "events",
         ): string | undefined =>
            Object.values(
               (m.manifest as { entries: Record<string, Entry> }).entries,
            ).find((e) => e.sourceName === source)?.refresh;

         /** Every row, served from the table and live, and what served it. */
         async function servedAndLive(): Promise<{
            served: string;
            live: string;
            servedFrom: string | null;
         }> {
            const pkg = await env!.getPackage(parsePackageName(PKG), false);
            const ask = async (source: string) =>
               (await heldModel(pkg, "m.malloy"))!.runQuery(
                  unrecordedAudit(),
                  {
                     query:
                        `run: ${source} -> { select: id, amt, ` +
                        `t is loaded_at::string; order_by: id, t, amt }`,
                  } as never,
                  QueryPrivileges.of({
                     includeHiddenFilesAndSources: true,
                  }),
               );
            const served = await ask("events");
            const live = await ask("live_events");
            return {
               served: JSON.stringify(served.compactResult),
               live: JSON.stringify(live.compactResult),
               servedFrom: served.servedFrom ?? null,
            };
         }

         async function warned(
            code = WARNING,
         ): Promise<{ code?: string; subject?: string; message: string }[]> {
            const pkg = await env!.getPackage(parsePackageName(PKG), false);
            return (
               ((await pkg.getPackageMetadata()).warnings ?? []) as {
                  code?: string;
                  subject?: string;
                  message: string;
               }[]
            ).filter((w) => w.code === code);
         }

         /** Insert rows, then let the clock pass a whole second. */
         async function insert(
            rows: [number | null, number, number][],
         ): Promise<void> {
            await wh.runSQL(`INSERT INTO ev VALUES ${stamped(rows)}`);
            await new Promise((resolve) => setTimeout(resolve, 1100));
         }

         /** The rows the stored table holds, read from the table itself. */
         async function storedRows(): Promise<string> {
            const table = physicalTableOf(seeded);
            return JSON.stringify(
               (
                  await wh.runSQL(
                     `SELECT id, amt FROM ${table} ORDER BY id, amt`,
                  )
               ).rows,
            );
         }

         async function expectEqualsLive(): Promise<void> {
            const { served, live, servedFrom } = await servedAndLive();
            expect(servedFrom).toBe("database");
            expect(served).toBe(live);
         }

         beforeEach(async () => {
            token = Math.random().toString(36).slice(2, 8);
            warehouse = `mkg_wh_${token}`;
            restore = installSettings({
               env: {},
            }).restore;
            await freshLoadPool();
            ({ root, db, repo } = await openTempStorage("merge-guard-", {
               id: ENV_ID,
               name: ENV,
            }));
            admin = new PostgresConnection({
               name: "admin",
               connectionString: POSTGRES_URL!,
            });
            await admin.runSQL(
               `CREATE DATABASE ${warehouse} LOCALE 'C' ENCODING 'UTF8' TEMPLATE template0`,
            );
            const parsed = new URL(POSTGRES_URL!);
            const pg = {
               host: parsed.hostname,
               port: Number(parsed.port || 5432),
               userName: decodeURIComponent(parsed.username),
               password: decodeURIComponent(parsed.password),
            };
            wh = new PostgresConnection({
               name: "wh",
               connectionString: `${parsed.protocol}//${parsed.username}:${parsed.password}@${parsed.host}/${warehouse}`,
            });
            await wh.runSQL(
               `CREATE TABLE ev (id integer, loaded_at timestamp, amt integer)`,
            );
            // A json merge key: Postgres has no equality for json, so the
            // repeated-key check after a rebuild cannot run there.
            await wh.runSQL(
               `CREATE TABLE evj (payload json, loaded_at timestamp, amt integer)`,
            );
            await wh.runSQL(
               `INSERT INTO evj VALUES ('{"a":1}', LOCALTIMESTAMP(0) - INTERVAL '90 minutes', 1)`,
            );
            await wh.runSQL(
               `INSERT INTO ev VALUES ${stamped([
                  [1, 180, 10],
                  [2, 170, 20],
               ])}`,
            );

            const envPath = path.join(root, "env");
            writePackageFiles(
               path.join(envPath, PKG),
               { "m.malloy": model() },
               { manifest: { name: PKG, description: "merge guard" } },
            );
            env = await Environment.create(ENV, envPath, [
               {
                  name: "pg",
                  type: "postgres",
                  postgresConnection: { ...pg, databaseName: warehouse },
               } as never,
            ]);
            await env.addPackage(PKG);
            service = serviceOverEnvironment(
               () => repo,
               () => env!,
            );
            seeded = await build();
            expect(refreshOf(seeded)).toBe("full");
         });

         afterEach(async () => {
            await env?.closeAllConnections().catch(() => undefined);
            await wh?.close().catch(() => undefined);
            if (db) await disposeTempStorage({ db, root });
            await admin
               ?.runSQL(`DROP DATABASE IF EXISTS ${warehouse} WITH (FORCE)`)
               .catch(() => undefined);
            await admin?.close().catch(() => undefined);
            restore();
            await freshLoadPool();
         });

         it("rebuilds while the source repeats a key, equal to live, and deltas again once it does not", async () => {
            // Key 3, new, at two watermarks; key 1, stored, restated twice.
            await insert([
               [3, 60, 30],
               [3, 30, 31],
               [1, 50, 11],
               [1, 40, 12],
            ]);
            expect(refreshOf(await build())).toBe("full");
            await expectEqualsLive();
            const [w, ...rest] = await warned();
            expect(rest).toEqual([]);
            expect(w.subject).toBe("events");
            expect(w.message).toContain('merge_key=["id"] is not unique');

            // The table now holds key 3 twice, as live does. A delta
            // reading it once would rewrite both stored rows as that one,
            // so no boundary was recorded: the next run rebuilds again.
            await insert([[4, 10, 40]]);
            expect(refreshOf(await build())).toBe("full");
            await expectEqualsLive();
            expect((await warned()).length).toBe(1);

            // The repeats removed upstream: the rebuild finds the key
            // unique, records its boundary, and the warning clears.
            await wh.runSQL(
               `DELETE FROM ev WHERE (id, amt) IN ((3, 30), (1, 10), (1, 11))`,
            );
            expect(refreshOf(await build())).toBe("full");
            await expectEqualsLive();
            expect(await warned()).toEqual([]);

            await insert([[7, 5, 70]]);
            expect(refreshOf(await build())).toBe("delta");
            await expectEqualsLive();
            expect(await warned()).toEqual([]);
         });

         it("rebuilds a first seed that repeats a key on every run, equal to live", async () => {
            // Repeated from the start: the seed itself records no boundary.
            await wh.runSQL(`INSERT INTO ev VALUES ${stamped([[2, 160, 21]])}`);
            expect(refreshOf(await build({ reseed: true }))).toBe("full");
            expect((await warned()).length).toBe(1);
            await insert([[2, 10, 22]]);
            expect(refreshOf(await build())).toBe("full");
            await expectEqualsLive();
         });

         it("warns, naming the source and the failure, when the repeated-key check cannot run", async () => {
            const failed = (await warned("incremental-check-failed")).filter(
               (w) => w.subject === "events_json",
            );
            expect(failed.length).toBe(1);
            expect(failed[0].message).toContain("42883");
            // No boundary was recorded: every refresh rebuilds, still warned.
            expect(refreshOf(await build(), "events_json")).toBe("full");
            expect((await warned("incremental-check-failed")).length).toBe(1);
         });

         it("rebuilds a delta that repeats a key at one watermark (a tie), equal to live", async () => {
            await insert([
               [5, 20, 50],
               [5, 20, 51],
            ]);
            expect(refreshOf(await build())).toBe("full");
            await expectEqualsLive();
            expect((await warned()).length).toBe(1);
         });

         it.each([
            [
               "alone",
               [
                  [null, 25, 60],
                  [null, 15, 61],
               ],
            ],
            [
               "beside a distinct key",
               [
                  [null, 25, 60],
                  [6, 15, 61],
               ],
            ],
         ] as [string, [number | null, number, number][]][])(
            "fails a delta that holds a NULL key %s, and writes nothing to the table",
            async (_label, rows) => {
               const before = await storedRows();
               await insert(rows);
               const failed = await build({ failing: true });
               const failures = Object.values(
                  (
                     failed.manifest as {
                        failures?: Record<string, { code?: string }>;
                     }
                  ).failures ?? {},
               );
               expect(failures.map((f) => f.code)).toEqual([
                  "incremental_merge_key_null",
               ]);
               expect(await storedRows()).toEqual(before);
            },
         );
      });
   },
);

describe("an incremental merge on a DuckDB connection whose delta repeats a key", () => {
   let root: string;
   let envPath: string;
   /** The first build, a full one, before each case. */
   let seeded: Materialization;
   let db: DuckDBConnection;
   let repo: ResourceRepository;
   let env: Environment;
   let service: MaterializationService;
   let restore = () => {};

   type Row = Record<string, unknown>;

   const MODEL = `##! experimental.persistence
##! experimental.givens
source: ev is duckdb.table('ev')

#(materialize) name="events" refresh="incremental" watermark="loaded_at" merge_key="id"
source: events is ev -> { select: id, loaded_at, amt }

source: live_events is ev -> { select: id, loaded_at, amt }

given: ORG_ID :: number is 1

source: orders is duckdb.table('xt_orders')

#(materialize) name="xt_rows" refresh="incremental" watermark="batch" merge_key="order_id"
source: order_rows is orders -> {
  group_by: order_id, org_id, batch
  aggregate: amount_total is amount.sum()
} extend {
  where: org_id = $ORG_ID
}
`;

   /** Rows `ago` minutes before now, to the second. */
   const stampedDuck = (rows: [number | null, number, number][]) =>
      rows
         .map(
            ([id, ago, amt]) =>
               `(${id ?? "NULL"}, date_trunc('second', LOCALTIMESTAMP - INTERVAL ${ago} MINUTE)::TIMESTAMP, ${amt})`,
         )
         .join(", ");

   async function sql(text: string): Promise<Row[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      return (await connection.runSQL(text)).rows as Row[];
   }

   async function build(
      options: { reseed?: boolean; failing?: boolean } = {},
   ): Promise<Materialization> {
      const { failing, ...runOptions } = options;
      const created = await service.createMaterialization(
         ENV,
         PKG,
         runOptions as never,
      );
      const running = (
         service as unknown as {
            runningAbortControllers: Map<string, unknown>;
         }
      ).runningAbortControllers;
      const deadline = Date.now() + 60_000;
      for (;;) {
         const m = await repo.getMaterializationById(created.id);
         if (
            m &&
            ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(m.status)
         ) {
            while (running.has(created.id)) {
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
            const settled = (await repo.getMaterializationById(created.id))!;
            if (failing) return settled;
            expect([settled.status, settled.error]).toEqual([
               "MANIFEST_FILE_READY",
               null,
            ]);
            expect(
               (settled.manifest as { failures?: unknown }).failures ?? {},
            ).toEqual({});
            return settled;
         }
         if (Date.now() > deadline) throw new Error("run never settled");
         await new Promise((resolve) => setTimeout(resolve, 20));
      }
   }

   const refreshOf = (
      m: Materialization,
      source = "events",
   ): string | undefined =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).find((e) => e.sourceName === source)?.refresh;

   /** What the run's manifest entry for `events` says of its merge key. */
   const notUniqueOf = (m: Materialization) =>
      Object.values(
         (m.manifest as { entries: Record<string, Entry> }).entries,
      ).find((e) => e.sourceName === "events")?.mergeKeyNotUnique;

   async function run(
      query: string,
      givens?: Record<string, unknown>,
   ): Promise<{ rows: string; servedFrom: string | null }> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const result = await (await heldModel(pkg, "m.malloy"))!.runQuery(
         unrecordedAudit(),
         { query, ...(givens ? { givens } : {}) } as never,
         QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
      );
      return {
         rows: JSON.stringify(result.compactResult),
         servedFrom: result.servedFrom ?? null,
      };
   }

   /** The rows the stored table holds, read from the table itself. */
   async function storedRows(): Promise<string> {
      return JSON.stringify(
         await sql(
            `SELECT id, amt FROM ${physicalTableOf(seeded)} ORDER BY id, amt`,
         ),
      );
   }

   async function expectEqualsLive(): Promise<void> {
      const ask = async (source: string) =>
         run(
            `run: ${source} -> { select: id, amt, ` +
               `t is loaded_at::string; order_by: id, t, amt }`,
         );
      const served = await ask("events");
      const live = await ask("live_events");
      expect(served.servedFrom).toBe("database");
      expect(served.rows).toBe(live.rows);
   }

   async function warned(
      code = WARNING,
   ): Promise<{ code?: string; subject?: string; message: string }[]> {
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      return (
         ((await pkg.getPackageMetadata()).warnings ?? []) as {
            code?: string;
            subject?: string;
            message: string;
         }[]
      ).filter((w) => w.code === code && w.subject !== "order_rows");
   }

   /** Insert rows, then let the clock pass a whole second. */
   async function insert(
      rows: [number | null, number, number][],
   ): Promise<void> {
      await sql(`INSERT INTO ev VALUES ${stampedDuck(rows)}`);
      await new Promise((resolve) => setTimeout(resolve, 1100));
   }

   beforeEach(async () => {
      restore = installSettings({ env: {} }).restore;
      await freshLoadPool();
      ({ root, envPath, db, repo } = await openTempStorage(
         "merge-guard-duck-",
         { id: ENV_ID, name: ENV },
      ));
      // The package's own DuckDB holds the source tables, so the package
      // loads first with a model that reads none, then with the real one.
      writePackageFiles(
         path.join(envPath, PKG),
         { "m.malloy": `source: none is duckdb.sql("SELECT 1 AS a")\n` },
         { manifest: { name: PKG, description: "merge guard" } },
      );
      env = await Environment.create(ENV, envPath, []);
      await env.addPackage(PKG);
      await sql(
         `CREATE TABLE ev (id INTEGER, loaded_at TIMESTAMP, amt INTEGER)`,
      );
      await sql(
         `INSERT INTO ev VALUES ${stampedDuck([
            [1, 180, 10],
            [2, 170, 20],
         ])}`,
      );
      // incremental-mz/08's data: order 1 belongs to org 1 AND to org 2.
      await sql(
         `CREATE TABLE xt_orders AS SELECT * FROM (VALUES ` +
            `(1, 1, 1, 100.0::DOUBLE), (1, 2, 1, 900.0), (2, 1, 1, 50.0)` +
            `) AS t(order_id, org_id, batch, amount)`,
      );
      fs.writeFileSync(path.join(envPath, PKG, "m.malloy"), MODEL);
      await env.getPackage(parsePackageName(PKG), true);
      service = serviceOverEnvironment(
         () => repo,
         () => env,
      );
      seeded = await build();
      expect(refreshOf(seeded)).toBe("full");
   });

   afterEach(async () => {
      await env?.closeAllConnections().catch(() => undefined);
      if (db) await disposeTempStorage({ db, root });
      restore();
      await freshLoadPool();
   });

   it("rebuilds while the source repeats a key, equal to live, and deltas again once it does not", async () => {
      // Key 3, new, at two watermarks; key 1, stored, restated twice.
      await insert([
         [3, 60, 30],
         [3, 30, 31],
         [1, 50, 11],
         [1, 40, 12],
      ]);
      const repeated = await build();
      expect(refreshOf(repeated)).toBe("full");
      await expectEqualsLive();
      const [w, ...rest] = await warned();
      expect(rest).toEqual([]);
      expect(w.subject).toBe("events");
      expect(w.message).toContain('merge_key=["id"] is not unique');
      // The run's manifest entry carries the finding, for a host to read.
      expect(notUniqueOf(repeated)).toEqual({ mergeKeys: ["id"] });

      // The table holds key 3 twice, as live does: no boundary was recorded.
      await insert([[4, 10, 40]]);
      const again = await build();
      expect(refreshOf(again)).toBe("full");
      await expectEqualsLive();
      expect((await warned()).length).toBe(1);
      expect(notUniqueOf(again)).toEqual({ mergeKeys: ["id"] });

      await sql(
         `DELETE FROM ev WHERE (id, amt) IN ((3, 30), (1, 10), (1, 11))`,
      );
      const unique = await build();
      expect(refreshOf(unique)).toBe("full");
      await expectEqualsLive();
      expect(await warned()).toEqual([]);
      expect(notUniqueOf(unique)).toBeUndefined();

      await insert([[7, 5, 70]]);
      const delta = await build();
      expect(refreshOf(delta)).toBe("delta");
      await expectEqualsLive();
      expect(await warned()).toEqual([]);
      expect(notUniqueOf(delta)).toBeUndefined();
   });

   it("warns of a repeated key on a replica that did not build it and after a restart, until a rebuild's check passes", async () => {
      await insert([
         [3, 60, 30],
         [3, 30, 31],
      ]);
      const repeated = await build();
      expect(notUniqueOf(repeated)).toEqual({ mergeKeys: ["id"] });
      const [built] = await warned();
      expect(built.subject).toBe("events");

      // Another replica, or this one after a restart: a server that ran no
      // build, with none of this one's memory, binding each run's manifest
      // as a restart or a host's manifest binds it.
      const replica = await Environment.create(ENV, envPath, []);
      try {
         const other = await replica.getPackage(parsePackageName(PKG), false);
         const bindRun = (m: Materialization) =>
            bindTables(
               other,
               splitManifestEntries(
                  (m.manifest as { entries: Record<string, never> }).entries,
                  "the run's manifest",
               ).tableNameManifest,
            );
         const seen = async () =>
            ((await other.getPackageMetadata()).warnings ?? []).filter(
               (w) => w.code === WARNING && w.subject === "events",
            );
         // It warns of the same key, in the same words.
         await bindRun(repeated);
         expect(await seen()).toEqual([built]);

         // The rebuild that finds the key held clears it, there and here.
         await sql(`DELETE FROM ev WHERE (id, amt) IN ((3, 30))`);
         const unique = await build();
         expect(notUniqueOf(unique)).toBeUndefined();
         expect(await warned()).toEqual([]);
         await bindRun(unique);
         expect(await seen()).toEqual([]);
      } finally {
         await replica.closeAllConnections().catch(() => undefined);
      }
   });

   it("rebuilds a first seed that repeats a key on every run, equal to live", async () => {
      await sql(`INSERT INTO ev VALUES ${stampedDuck([[2, 160, 21]])}`);
      expect(refreshOf(await build({ reseed: true }))).toBe("full");
      expect((await warned()).length).toBe(1);
      await insert([[2, 10, 22]]);
      expect(refreshOf(await build())).toBe("full");
      await expectEqualsLive();
   });

   it("rebuilds a delta that repeats a key at one watermark (a tie), equal to live", async () => {
      await insert([
         [5, 20, 50],
         [5, 20, 51],
      ]);
      expect(refreshOf(await build())).toBe("full");
      await expectEqualsLive();
      expect((await warned()).length).toBe(1);
   });

   it.each([
      [
         "alone",
         [
            [null, 25, 60],
            [null, 15, 61],
         ],
      ],
      [
         "beside a distinct key",
         [
            [null, 25, 60],
            [6, 15, 61],
         ],
      ],
   ] as [string, [number | null, number, number][]][])(
      "fails a delta that holds a NULL key %s, and writes nothing to the table",
      async (_label, rows) => {
         const before = await storedRows();
         await insert(rows);
         const failed = await build({ failing: true });
         const failures = Object.values(
            (
               failed.manifest as {
                  failures?: Record<string, { code?: string }>;
               }
            ).failures ?? {},
         );
         expect(failures.map((f) => f.code)).toEqual([
            "incremental_merge_key_null",
         ]);
         expect(await storedRows()).toEqual(before);
      },
   );

   it("warns, naming the source and the failure, and records no boundary when the repeated-key check cannot run", async () => {
      // DuckDB groups every type it has, so no column makes the check fail by
      // itself; the check's own statement is made to fail instead.
      const pkg = await env.getPackage(parsePackageName(PKG), false);
      const connection = await pkg.getMalloyConnection("duckdb");
      const original = connection.runSQL.bind(connection);
      const spy = spyOn(connection, "runSQL").mockImplementation(((
         text: string,
         ...rest: unknown[]
      ) => {
         if (/GROUP BY .* HAVING COUNT\(\*\) > 1 LIMIT 1/.test(text)) {
            return Promise.reject(
               Object.assign(new Error("probe refused"), { code: "XX000" }),
            );
         }
         return (original as (...a: unknown[]) => unknown)(text, ...rest);
      }) as never);
      try {
         expect(refreshOf(await build({ reseed: true }))).toBe("full");
         const failed = (await warned("incremental-check-failed")).filter(
            (w) => w.subject === "events",
         );
         expect(failed.length).toBe(1);
         // No boundary was recorded: the next refresh rebuilds, still warned.
         await insert([[8, 5, 80]]);
         expect(refreshOf(await build())).toBe("full");
         await expectEqualsLive();
      } finally {
         spy.mockRestore();
      }
      await insert([[9, 4, 90]]);
      expect(refreshOf(await build())).toBe("full");
      await insert([[10, 3, 100]]);
      expect(refreshOf(await build())).toBe("delta");
      await expectEqualsLive();
   });

   // incremental-mz/08 on DuckDB, which has no engine guard of its own.
   it("a caller-scoped merge_key matches only the refreshing caller's rows", async () => {
      const ownedBy = (org: number) =>
         run(
            "run: order_rows -> { select: order_id, amount_total; order_by: order_id asc }",
            { ORG_ID: org },
         );
      const org2Before = await ownedBy(2);
      expect(org2Before.servedFrom).toBe("database");
      expect(JSON.parse(org2Before.rows)).toEqual([
         { order_id: 1, amount_total: 900 },
      ]);

      // Org 1 restates ITS order 1 and adds order 9 at batch 3, the newest
      // watermark, which the delta reads through; nothing about org 2 changes.
      await sql(
         `UPDATE xt_orders SET batch = 2, amount = 111 WHERE order_id = 1 AND org_id = 1`,
      );
      await sql(`INSERT INTO xt_orders VALUES (9, 1, 3, 1.0)`);
      const refreshed = await build();
      expect(refreshOf(refreshed, "order_rows")).toBe("delta");

      const org2 = await ownedBy(2);
      expect(org2.servedFrom).toBe("database");
      expect(JSON.parse(org2.rows)).toEqual([
         { order_id: 1, amount_total: 900 },
      ]);
      const org1 = await ownedBy(1);
      expect(org1.servedFrom).toBe("database");
      expect(JSON.parse(org1.rows)).toEqual([
         { order_id: 1, amount_total: 111 },
         { order_id: 2, amount_total: 50 },
         { order_id: 9, amount_total: 1 },
      ]);
      // And the stored table holds every tenant's row once, org 2's untouched.
      const table = Object.values(
         (
            refreshed.manifest as {
               entries: Record<string, Entry & { physicalTableName: string }>;
            }
         ).entries,
      ).find((e) => e.sourceName === "order_rows")!.physicalTableName;
      expect(
         await sql(
            `SELECT order_id, org_id, amount_total::DOUBLE AS amount_total ` +
               `FROM ${table} ORDER BY order_id, org_id`,
         ),
      ).toEqual([
         { order_id: 1, org_id: 1, amount_total: 111 },
         { order_id: 1, org_id: 2, amount_total: 900 },
         { order_id: 2, org_id: 1, amount_total: 50 },
         { order_id: 9, org_id: 1, amount_total: 1 },
      ]);
   });
});
