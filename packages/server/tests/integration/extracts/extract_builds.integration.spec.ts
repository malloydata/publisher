// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract's builds, over a real DuckLake catalog in Postgres and a
 * Postgres origin (docs/extracts.md, "Building a generation", "Incremental
 * extracts"): a full generation written once, an incremental one committed
 * onto its base's table at its own snapshot, the head check that makes a
 * rollback reseed and lets only one of two concurrent builds commit, a
 * high-water mark derived from the data whatever the host echoes, and a
 * chained extract built from its upstream's generation.
 *
 * Also the DuckLake behaviour the builds stand on, pinned so an upgrade that
 * changes it fails here: two transactions that append to one table from one
 * head both commit; two that also update one address's head table
 * (`<address>__head`, the per-address conflict object) commit once, the
 * loser failing extract-build-conflict; and builds of two addresses, each
 * updating its own head table, both commit.
 *
 * Opt-in: set PUBLISHER_TEST_POSTGRES_URL to a Postgres server the test may
 * create and drop databases on; the SQL Server origin's builds also need
 * SQLSERVER_TEST_HOST (and SQLSERVER_TEST_PORT, SQLSERVER_TEST_USER,
 * SQLSERVER_TEST_PASSWORD).
 */

import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { spyOnDuckDB } from "../../../src/test_helpers/duckdb_prototype_spy";
import { DatabricksConnection } from "@malloydata/db-databricks";
import { PostgresConnection } from "@malloydata/db-postgres";
import type { Connection } from "@malloydata/malloy";
import { SQLServerConnection } from "@malloydata/db-sqlserver";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import type { components } from "../../../src/api";
import type { PlannedExtract } from "../../../src/service/materialization/domain/extract_generation";
import { checkExtractInstructions } from "../../../src/service/materialization/domain/extract_instructions";
import {
   claimHeadSql,
   headTableName,
   headTableSql,
} from "../../../src/service/materialization/run/extract_catalog";
import { isBuildConflict } from "../../../src/service/materialization/run/extract_build_errors";
import type { ManifestEntry } from "../../../src/service/materialization/domain/types";
import { type ExtractBuildContext } from "../../../src/service/materialization/run/extract_build";
import { buildExtracts } from "../../../src/test_helpers/extract_builds";
import { issuePassthroughRead } from "../../../src/service/materialization/run/materialization_build_session";
import {
   connectionConfigOf,
   recordConnectionType,
} from "../../../src/service/connections/connection_type";
import { ORIGIN_STREAMS } from "../../../src/service/materialization/run/staged_origin_read";
import { databricksExactSelect } from "../../../src/service/materialization/run/databricks_origin_read";
import { describeExtractColumns } from "../../../src/service/extracts/describe_extract";
import { tempDir } from "../../harness/spawn_server";
import { installSettings } from "../../../src/test_helpers/settings_env";

setDefaultTimeout(180_000);

type ApiConnection = components["schemas"]["Connection"];

const url = process.env.PUBLISHER_TEST_POSTGRES_URL;
/** A SQL Server the SQL Server origin's builds may create a database on (SQLSERVER_TEST_*). */
const sqlserverHost = process.env.SQLSERVER_TEST_HOST;

describe.skipIf(!url)("extract builds", () => {
   const token = Math.random().toString(36).slice(2, 8);
   const catalogDb = `extract_builds_catalog_${token}`;
   const originDb = `extract_builds_origin_${token}`;
   let admin: PostgresConnection;
   let origin: PostgresConnection;
   let pg: { host: string; port: number; userName: string; password: string };
   let dataPath: string;
   const cleanups: (() => void)[] = [];
   let context: ExtractBuildContext;

   /** The catalog, as a host's own writer sees it: the last statement's rows. */
   async function lake(
      statements: readonly string[],
   ): Promise<Record<string, unknown>[]> {
      const instance = await DuckDBInstance.create(":memory:");
      const w = await instance.connect();
      try {
         await w.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await w.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
         );
         let rows: Record<string, unknown>[] = [];
         for (const sql of statements) {
            rows = (await (await w.run(sql)).getRowObjectsJson()) as Record<
               string,
               unknown
            >[];
         }
         return rows;
      } finally {
         w.closeSync();
         instance.closeSync();
      }
   }

   /** Two sessions on the catalog, for a race the spec steps by hand. */
   async function sessions(): Promise<{
      a: (sql: string) => Promise<unknown>;
      b: (sql: string) => Promise<unknown>;
      close: () => void;
   }> {
      const open = async () => {
         const instance = await DuckDBInstance.create(":memory:");
         const c = await instance.connect();
         await c.run(
            "INSTALL ducklake; LOAD ducklake; INSTALL postgres; LOAD postgres;",
         );
         await c.run(
            `ATTACH 'ducklake:postgres:host=${pg.host} port=${pg.port} dbname=${catalogDb} user=${pg.userName} password=${pg.password}' AS credible (DATA_PATH '${dataPath}')`,
         );
         await c.run("CALL credible.set_option('data_inlining_row_limit', 0)");
         return {
            run: async (sql: string) => (await c.run(sql)).getRowObjectsJson(),
            close: () => {
               c.closeSync();
               instance.closeSync();
            },
         };
      };
      const [a, b] = [await open(), await open()];
      return {
         a: a.run,
         b: b.run,
         close: () => {
            a.close();
            b.close();
         },
      };
   }

   const pgConfig = (databaseName: string) => ({ ...pg, databaseName });
   const originConfig = (): ApiConnection => ({
      name: "pg",
      type: "postgres",
      postgresConnection: pgConfig(originDb),
   });
   const destinationConfig = (): ApiConnection => ({
      name: "credible",
      type: "ducklake",
      ducklakeConnection: {
         catalog: { postgresConnection: pgConfig(catalogDb) },
         storage: { bucketUrl: dataPath },
         destinationSchema: "extracts",
      },
   });

   /** An extract as its package plans it, read from `public.<table>`. */
   const planned = (
      name: string,
      over: Partial<PlannedExtract> = {},
   ): PlannedExtract => {
      const address = `${name}__x${"0123456789abcdef"}`;
      return {
         sourceEntityId: address,
         sourceID: `${name}_extract@a.malloy`,
         target: `credible.${name}`,
         connection: "credible",
         table: name,
         address,
         queryName: `${name}_extract`,
         modelPath: "a.malloy",
         line: 0,
         destination: { name: "credible", schema: "extracts" },
         originConnection: "pg",
         originDialect: "postgres",
         sql: `SELECT base."id" AS "id", base."updated_at" AS "updated_at", base."amount" AS "amount" FROM "public"."${name}" AS base`,
         columns: [
            { name: "id", type: "number" },
            { name: "updated_at", type: "timestamp" },
            { name: "amount", type: "number" },
         ],
         upstreams: [],
         upstreamAddresses: {},
         exactCompare: [],
         ...over,
      };
   };

   /** Build `generation` of `p`, full or extending `base` (its entry). */
   async function build(
      p: PlannedExtract,
      generation: number,
      base?: ManifestEntry,
      options: {
         upstreams?: ManifestEntry[];
         read?: typeof issuePassthroughRead;
         planned?: PlannedExtract[];
      } = {},
   ) {
      const instruction = {
         sourceEntityId: p.sourceEntityId,
         materializedTableId: `m-${p.address}-${generation}`,
         physicalTableName: base
            ? base.physicalTableName
            : `${p.address}__g${generation}`,
         destination: "credible",
         generation,
         extract: {
            ...(base
               ? {
                    mode: "incremental" as const,
                    base: { generation: base.generation!, entry: base },
                 }
               : {}),
            ...(options.upstreams ? { upstreams: options.upstreams } : {}),
         },
      };
      const checked = checkExtractInstructions(
         [instruction],
         options.planned ?? [p],
      );
      expect(checked.problems).toEqual([]);
      const ctx = options.read
         ? { ...context, deps: { read: options.read } }
         : context;
      const result = await buildExtracts(checked.extracts, ctx);
      return {
         entry: result.entries[p.sourceEntityId],
         failure: result.failures[p.sourceEntityId],
      };
   }

   /** `table`'s ids at `snapshot`, or as it stands. */
   const idsAt = async (table: string, snapshot?: number) =>
      (
         await lake([
            `SELECT list(id::INTEGER ORDER BY id) AS ids FROM credible.extracts.${table}${snapshot !== undefined ? ` AT (VERSION => ${snapshot})` : ""}`,
         ])
      )[0]?.ids;

   /** The catalog's snapshots, newest last. */
   const snapshotCount = async () =>
      Number(
         (await lake(["SELECT count(*) AS n FROM credible.snapshots()"]))[0].n,
      );

   let restoreSettings: (() => void) | undefined;

   beforeAll(async () => {
      // The races below hold two builds of one connection open at once, and
      // each federated build reserves two slots of its source connection's
      // build pool (its attach and its own statement). At the default pool
      // of 2 the second would wait for the first, which waits at the read
      // barrier for the second; at 4 both reach it.
      restoreSettings = installSettings({
         env: { PUBLISHER_SESSIONS_BUILD_POOL_SIZE: "4" },
      }).restore;
      const parsed = new URL(url!);
      pg = {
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
      for (const table of [
         "full",
         "incr",
         "rollback",
         "race",
         "merge",
         "forged",
         "up",
         "pair_a",
         "pair_b",
         "full_race",
         "lost_reply",
         "nonce_race",
         "commented",
      ]) {
         await origin.runSQL(
            `CREATE TABLE public.${table} (id bigint primary key, updated_at timestamp, amount numeric(12,2))`,
         );
         await origin.runSQL(
            `INSERT INTO public.${table} VALUES (1, '2026-01-01 00:00:00', 1.10), (2, '2026-01-02 00:00:00', 2.20)`,
         );
      }
      const data = tempDir("extract-builds-data-");
      cleanups.push(data.cleanup);
      dataPath = data.dir + "/";
      await lake(["CREATE SCHEMA credible.extracts"]);
      const root = tempDir("extract-builds-env-");
      cleanups.push(root.cleanup);
      context = {
         environment: {
            getApiConnection: (name) => {
               if (name === "pg") return originConfig();
               if (name === "credible") {
                  return { ...destinationConfig(), managed: true };
               }
               throw new Error(`no connection ${name}`);
            },
            getStorageDestination: (name) => {
               if (name === "credible") return destinationConfig();
               throw new Error(`no destination ${name}`);
            },
            getEnvironmentPath: () => root.dir,
         },
         managedSchemas: async () => new Set(["main"]),
         owner: "env/pkg",
      };
   });

   afterAll(async () => {
      await origin?.close();
      for (const db of [catalogDb, originDb]) {
         await admin
            ?.runSQL(`DROP DATABASE IF EXISTS ${db} WITH (FORCE)`)
            .catch(() => undefined);
      }
      await admin?.close();
      for (const cleanup of cleanups) cleanup();
      restoreSettings?.();
   });

   describe("DuckLake's commits onto one table, on the pinned engine", () => {
      it("commits both of two appends from one head, both builds of two addresses, and one of two builds of one address", async () => {
         const head = (address: string) =>
            `credible.extracts.${headTableName(address)}`;
         await lake([
            "CREATE TABLE credible.extracts.pin_plain AS SELECT 1 AS i",
            "CREATE TABLE credible.extracts.pin_x AS SELECT 1 AS i",
            "CREATE TABLE credible.extracts.pin_y AS SELECT 1 AS i",
            "CREATE TABLE credible.extracts.pin_range AS SELECT * FROM range(3) r(i)",
            headTableSql(head("pin_x")),
            headTableSql(head("pin_y")),
         ]);
         const { a, b, close } = await sessions();
         const refusals: string[] = [];
         const race = async (
            first: (n: number) => string[],
            second: (n: number) => string[] = first,
         ) => {
            await a("BEGIN TRANSACTION");
            await b("BEGIN TRANSACTION");
            for (const sql of first(2)) await a(sql);
            for (const sql of second(3)) await b(sql);
            const outcome = async (run: typeof a) =>
               run("COMMIT").then(
                  () => "committed",
                  (error: unknown) => {
                     refusals.push(String(error));
                     return "refused";
                  },
               );
            return [await outcome(a), await outcome(b)];
         };
         try {
            expect(
               await race((n) => [
                  `INSERT INTO credible.extracts.pin_plain VALUES (${n})`,
               ]),
            ).toEqual(["committed", "committed"]);
            // Two addresses, each with its own head table: both commit.
            expect(
               await race(
                  (n) => [
                     `INSERT INTO credible.extracts.pin_x VALUES (${n})`,
                     claimHeadSql(head("pin_x"), n),
                  ],
                  (n) => [
                     `INSERT INTO credible.extracts.pin_y VALUES (${n})`,
                     claimHeadSql(head("pin_y"), n),
                  ],
               ),
            ).toEqual(["committed", "committed"]);
            // One address: the second build's commit is refused, as a
            // conflict the build reports as extract-build-conflict.
            expect(
               await race((n) => [
                  `INSERT INTO credible.extracts.pin_x VALUES (${n + 10})`,
                  claimHeadSql(head("pin_x"), n + 10),
               ]),
            ).toEqual(["committed", "refused"]);
            expect(isBuildConflict(refusals.at(-1))).toBe(true);
            // A range replace of the same rows conflicts on its own.
            expect(
               await race((n) => [
                  "DELETE FROM credible.extracts.pin_range WHERE i >= 2",
                  `INSERT INTO credible.extracts.pin_range VALUES (${n + 10})`,
               ]),
            ).toEqual(["committed", "refused"]);
         } finally {
            close();
         }
         expect(
            (
               await lake([
                  "SELECT list(i::INTEGER ORDER BY i) AS l FROM credible.extracts.pin_x",
               ])
            )[0].l,
         ).toEqual([1, 2, 12]);
      });
   });

   it("writes a full generation once, tagged, and refuses to write it again", async () => {
      const p = planned("full");
      const first = await build(p, 1);
      expect(first.failure).toBeUndefined();
      expect(first.entry).toMatchObject({
         sourceEntityId: p.sourceEntityId,
         physicalTableName: `${p.address}__g1`,
         destination: "credible",
         rowCount: 2,
         generation: 1,
         extract: {
            target: "credible.full",
            address: p.address,
         },
      });
      // A full generation names its snapshot too: the tagged commit.
      expect(typeof first.entry.extract?.snapshot).toBe("number");
      expect(Date.parse(first.entry.dataAsOf!)).not.toBeNaN();
      expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2]);
      // Every column, at the snapshot its build tagged, as its readers pin it.
      const tagged = await lake([
         `SELECT snapshot_id FROM credible.snapshots() WHERE commit_extra_info LIKE '%${p.address}%'`,
      ]);
      expect(tagged).toHaveLength(1);
      expect(
         await lake([
            `SELECT list(amount::VARCHAR ORDER BY id) AS a FROM credible.extracts.${p.address}__g1 AT (VERSION => ${Number(tagged[0].snapshot_id)})`,
         ]),
      ).toEqual([{ a: ["1.10", "2.20"] }]);
      await origin.runSQL(
         "INSERT INTO public.full VALUES (3, '2026-01-03', 3.30)",
      );
      const again = await build(p, 1);
      expect(again.entry).toBeUndefined();
      expect(again.failure).toMatchObject({
         retryable: false,
         reason: expect.stringContaining("already written"),
      });
      expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2]);
      // The next generation is a table of its own.
      const second = await build(p, 2);
      expect(second.failure).toBeUndefined();
      expect(await idsAt(`${p.address}__g2`)).toEqual([1, 2, 3]);
      expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2]);
   });

   it("commits an incremental generation onto its base's table, read at its own snapshot, the base's rows unchanged at the base's", async () => {
      const p = planned("incr", {
         incremental: { watermark: "updated_at", mergeKey: "id" },
      });
      const g1 = (await build(p, 1)).entry;
      // A changed row past the mark, and a new one.
      await origin.runSQL(
         "UPDATE public.incr SET amount = 9.99, updated_at = '2026-01-05' WHERE id = 2",
      );
      await origin.runSQL(
         "INSERT INTO public.incr VALUES (3, '2026-01-06', 3.30)",
      );
      const g2 = await build(p, 2, g1);
      expect(g2.failure).toBeUndefined();
      expect(g2.entry).toMatchObject({
         physicalTableName: `${p.address}__g1`,
         generation: 2,
         extract: {
            base: { generation: 1 },
            watermark: expect.stringContaining("2026-01-06"),
         },
         rowCount: 3,
      });
      const snapshot = g2.entry.extract!.snapshot!;
      expect(await idsAt(`${p.address}__g1`, snapshot)).toEqual([1, 2, 3]);
      const amounts = await lake([
         `SELECT list(amount::VARCHAR ORDER BY id) AS a FROM credible.extracts.${p.address}__g1 AT (VERSION => ${snapshot})`,
      ]);
      expect(amounts[0].a).toEqual(["1.10", "9.99", "3.30"]);
      // Generation 1, at the snapshot that created it, is as it was.
      const created = await lake([
         `SELECT snapshot_id FROM credible.snapshots() WHERE json_extract(commit_extra_info, '$.publisherExtract.generation')::INTEGER = 1 AND commit_extra_info LIKE '%${p.address}%'`,
      ]);
      expect(
         await idsAt(`${p.address}__g1`, Number(created[0].snapshot_id)),
      ).toEqual([1, 2]);
      // And it extends again from its own head.
      await origin.runSQL(
         "INSERT INTO public.incr VALUES (4, '2026-01-07', 4.40)",
      );
      const g3 = await build(p, 3, g2.entry);
      expect(g3.failure).toBeUndefined();
      expect(
         await idsAt(`${p.address}__g1`, g3.entry.extract!.snapshot!),
      ).toEqual([1, 2, 3, 4]);
   });

   it("fails an incremental build from a base that is not the table's head (a rollback), changing nothing", async () => {
      const p = planned("rollback", {
         incremental: { watermark: "updated_at" },
      });
      const g1 = (await build(p, 1)).entry;
      await origin.runSQL(
         "INSERT INTO public.rollback VALUES (3, '2026-01-03', 3.30)",
      );
      const g2 = (await build(p, 2, g1)).entry;
      expect(g2).toBeDefined();
      const before = await snapshotCount();
      // The host rolled back to generation 1, and asks for 3 on top of it.
      const stale = await build(p, 3, g1);
      expect(stale.entry).toBeUndefined();
      expect(stale.failure).toMatchObject({
         retryable: false,
         reason: expect.stringContaining("extends the table's head"),
      });
      expect(await snapshotCount()).toBe(before);
      // A reseed writes a full generation.
      const reseeded = await build(p, 4);
      expect(reseeded.failure).toBeUndefined();
      expect(await idsAt(`${p.address}__g4`)).toEqual([1, 2, 3]);
   });

   it("fails a base entry whose snapshot is not on the table, and derives the mark from the data, not the echoed watermark", async () => {
      const p = planned("forged", {
         incremental: { watermark: "updated_at" },
      });
      const g1 = (await build(p, 1)).entry;
      // A snapshot that is not there: a failure, never a 400.
      const missing = await build(p, 2, {
         ...g1,
         physicalTableName: `${p.address}__g1`,
         generation: 1,
         extract: {
            ...g1.extract!,
         },
      });
      expect(missing.failure).toBeUndefined();
      const g2 = missing.entry;
      const forgedSnapshot = await build(p, 3, {
         ...g2,
         extract: { ...g2.extract!, snapshot: 999_999 },
      });
      expect(forgedSnapshot.failure).toMatchObject({
         reason: expect.stringContaining("does not exist"),
      });
      // A forged watermark far ahead would skip every new row: it is read
      // from the data instead, so the new row lands.
      await origin.runSQL(
         "INSERT INTO public.forged VALUES (3, '2026-01-03', 3.30)",
      );
      const g4 = await build(p, 4, {
         ...g2,
         extract: { ...g2.extract!, watermark: "2999-01-01 00:00:00" },
      });
      expect(g4.failure).toBeUndefined();
      expect(
         await idsAt(`${p.address}__g1`, g4.entry.extract!.snapshot!),
      ).toEqual([1, 2, 3]);
   });

   for (const [kind, incremental] of [
      ["range replace", { watermark: "updated_at" }],
      ["merge", { watermark: "updated_at", mergeKey: "id" }],
   ] as const) {
      it(`commits exactly one of two concurrent incremental builds on one base (${kind}), writing nothing of the other`, async () => {
         const table = kind === "merge" ? "merge" : "race";
         const p = planned(table, { incremental });
         const g1 = (await build(p, 1)).entry;
         await origin.runSQL(
            `INSERT INTO public.${table} VALUES (3, '2026-01-03', 3.30)`,
         );
         // Each build holds its transaction open, its head checked, until
         // both have reached their reads.
         let arrived = 0;
         let release!: () => void;
         const both = new Promise<void>((resolve) => {
            release = resolve;
         });
         const read: typeof issuePassthroughRead = async (...args) => {
            arrived += 1;
            if (arrived === 2) release();
            await both;
            return issuePassthroughRead(...args);
         };
         const before = await snapshotCount();
         const [a, b] = await Promise.all([
            build(p, 2, g1, { read }),
            build(p, 3, g1, { read }),
         ]);
         const won = [a, b].filter((r) => r.entry !== undefined);
         const lost = [a, b].filter((r) => r.failure !== undefined);
         expect([won.length, lost.length]).toEqual([1, 1]);
         // The loser lost a race: coded, and safe to try again.
         expect(lost[0].failure).toMatchObject({
            code: "extract_finding",
            extractFinding: { code: "extract-build-conflict" },
            retryable: true,
         });
         // One snapshot landed: the winner's.
         expect(await snapshotCount()).toBe(before + 1);
         expect(
            await idsAt(`${p.address}__g1`, won[0].entry.extract!.snapshot!),
         ).toEqual([1, 2, 3]);
         expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2, 3]);
      });
   }

   it("bounds a delta by finite watermarks only, and carries NaN and infinite rows in every delta", async () => {
      await origin.runSQL(
         "CREATE TABLE public.nonfinite (id bigint primary key, wm double precision, ts timestamp)",
      );
      await origin.runSQL(
         "INSERT INTO public.nonfinite VALUES (1, 1.0, '2026-01-01'), (2, 2.0, '2026-01-02'), (3, 'NaN', 'infinity'), (4, 'Infinity', '-infinity'), (5, '-Infinity', '2026-01-03')",
      );
      const sql = (name: string) =>
         `SELECT base."id" AS "id", base."wm" AS "wm", base."ts" AS "ts" FROM "public"."${name}" AS base`;
      const columns = [
         { name: "id", type: "number" },
         { name: "wm", type: "number" },
         { name: "ts", type: "timestamp" },
      ];
      for (const watermark of ["wm", "ts"]) {
         const p = planned(`nonfinite_${watermark}`, {
            sql: sql("nonfinite"),
            columns,
            incremental: { watermark },
         });
         const g1 = (await build(p, 1)).entry;
         const g2 = await build(p, 2, g1);
         expect(g2.failure).toBeUndefined();
         // Every row once: the non-finite rows were deleted and read again.
         expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2, 3, 4, 5]);
      }
   });

   it("bounds a string watermark bytewise at the origin, as the copy deletes it ('B' and 'b' on PG16)", async () => {
      await origin.runSQL(
         'CREATE TABLE public.collated (id bigint primary key, code text COLLATE "en-US-x-icu")',
      );
      await origin.runSQL(
         "INSERT INTO public.collated VALUES (1, 'B'), (2, 'a')",
      );
      const p = planned("collated", {
         sql: `SELECT base."id" AS "id", base."code" AS "code" FROM "public"."collated" AS base`,
         columns: [
            { name: "id", type: "number" },
            { name: "code", type: "string" },
         ],
         exactCompare: ["code"],
         incremental: { watermark: "code" },
      });
      const g1 = (await build(p, 1)).entry;
      // Under the column's collation 'B' sorts after 'a'; bytewise it sorts
      // before. The copy's mark is 'a', so a collated bound would read 'B'
      // again without the copy deleting it.
      await origin.runSQL("INSERT INTO public.collated VALUES (3, 'b')");
      const g2 = await build(p, 2, g1);
      expect(g2.failure).toBeUndefined();
      expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2, 3]);
   });

   it("commits exactly one of two concurrent full builds of one generation; the other is extract-build-conflict", async () => {
      const p = planned("full_race");
      let arrived = 0;
      let release!: () => void;
      const both = new Promise<void>((resolve) => {
         release = resolve;
      });
      const read: typeof issuePassthroughRead = async (...args) => {
         arrived += 1;
         if (arrived === 2) release();
         await both;
         return issuePassthroughRead(...args);
      };
      const [a, b] = await Promise.all([
         build(p, 1, undefined, { read }),
         build(p, 1, undefined, { read }),
      ]);
      const won = [a, b].filter((r) => r.entry !== undefined);
      const lost = [a, b].filter((r) => r.failure !== undefined);
      expect([won.length, lost.length]).toEqual([1, 1]);
      expect(lost[0].failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-build-conflict" },
         retryable: true,
      });
   });

   it("fails a build whose Postgres numeric holds NaN, as a plain column or as the watermark, writing nothing", async () => {
      await origin.runSQL(
         "CREATE TABLE public.nan_plain (id bigint primary key, updated_at timestamp, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.nan_plain VALUES (1, '2026-01-01', 1.10), (2, '2026-01-02', 'NaN')",
      );
      const plain = planned("nan_plain");
      const failed = await build(plain, 1);
      expect(failed.entry).toBeUndefined();
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
         reason:
            "nan_plain_extract.amount holds NaN on pg, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN",
      });
      expect(failed.failure?.extractFinding?.fix).toEqual([]);
      expect(
         await lake([
            `SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '${plain.address}__g1'`,
         ]),
      ).toEqual([{ n: "0" }]);

      await origin.runSQL(
         "CREATE TABLE public.nan_wm (id bigint primary key, seq numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.nan_wm VALUES (1, 1.00), (2, 2.00)",
      );
      const wm = planned("nan_wm", {
         sql: `SELECT base."id" AS "id", base."seq" AS "seq" FROM "public"."nan_wm" AS base`,
         columns: [
            { name: "id", type: "number" },
            { name: "seq", type: "number" },
         ],
         incremental: { watermark: "seq" },
      });
      const g1 = (await build(wm, 1)).entry;
      await origin.runSQL("INSERT INTO public.nan_wm VALUES (3, 'NaN')");
      const g2 = await build(wm, 2, g1);
      expect(g2.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
      });
      expect(await idsAt(`${wm.address}__g1`)).toEqual([1, 2]);
   });

   it("checks long numeric column names by position, past Postgres's 63-byte identifiers", async () => {
      // 60 bytes, and two that share a 47-byte prefix.
      const long = "a".repeat(60);
      const shared = "p".repeat(47);
      const [x, y] = [`${shared}_x`, `${shared}_y`];
      await origin.runSQL(
         `CREATE TABLE public.longnames (id bigint primary key, "${long}" numeric(12,2), "${x}" numeric(12,2), "${y}" numeric(12,2))`,
      );
      await origin.runSQL(
         "INSERT INTO public.longnames VALUES (1, 1.10, 2.20, 3.30)",
      );
      const columns = [
         { name: "id", type: "number" },
         { name: long, type: "number" },
         { name: x, type: "number" },
         { name: y, type: "number" },
      ];
      const sql = `SELECT ${columns.map((c) => `base."${c.name}" AS "${c.name}"`).join(", ")} FROM "public"."longnames" AS base`;
      const p = planned("longnames", { sql, columns });
      const ok = await build(p, 1);
      expect(ok.failure).toBeUndefined();
      expect(await idsAt(`${p.address}__g1`)).toEqual([1]);
      // A NaN in the second shared-prefix column names that column.
      await origin.runSQL(`UPDATE public.longnames SET "${y}" = 'NaN'`);
      const nan = await build(p, 2);
      expect(nan.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
         reason: `longnames_extract.${y} holds NaN on pg, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN`,
      });
   });

   it("fails a build whose Postgres numeric array holds NaN", async () => {
      await origin.runSQL(
         "CREATE TABLE public.nan_array (id bigint primary key, amounts numeric(12,2)[], ratios double precision[])",
      );
      await origin.runSQL(
         "INSERT INTO public.nan_array VALUES (1, ARRAY[1.10, 2.20], ARRAY['NaN'::float8]), (2, ARRAY[3.30, 'NaN'::numeric], ARRAY[1.0])",
      );
      const p = planned("nan_array", {
         sql: `SELECT base."id" AS "id", base."amounts" AS "amounts", base."ratios" AS "ratios" FROM "public"."nan_array" AS base`,
         columns: [
            { name: "id", type: "number" },
            { name: "amounts", type: "array", elementType: "number" },
            { name: "ratios", type: "array", elementType: "number" },
         ],
      });
      const failed = await build(p, 1);
      expect(failed.failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
         reason:
            "nan_array_extract.amounts holds NaN on pg, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN",
      });
   });

   it("fails a NaN in a domain over numeric, and in an array of that domain", async () => {
      await origin.runSQL("CREATE DOMAIN money2 AS numeric(12,2)");
      await origin.runSQL(
         "CREATE TABLE public.nan_domain (id bigint primary key, amount money2, amounts money2[])",
      );
      await origin.runSQL(
         "INSERT INTO public.nan_domain VALUES (1, 1.10, ARRAY[1.10]::money2[])",
      );
      const sql = `SELECT base."id" AS "id", base."amount" AS "amount", base."amounts" AS "amounts" FROM "public"."nan_domain" AS base`;
      const columns = [
         { name: "id", type: "number" },
         { name: "amount", type: "number" },
         { name: "amounts", type: "array", elementType: "number" },
      ];
      const p = planned("nan_domain", { sql, columns });
      expect((await build(p, 1)).failure).toBeUndefined();
      await origin.runSQL("UPDATE public.nan_domain SET amount = 'NaN'");
      expect((await build(p, 2)).failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
         reason:
            "nan_domain_extract.amount holds NaN on pg, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN",
      });
      await origin.runSQL(
         "UPDATE public.nan_domain SET amount = 1.10, amounts = ARRAY[2.20, 'NaN']::money2[]",
      );
      expect((await build(p, 3)).failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         reason:
            "nan_domain_extract.amounts holds NaN on pg, a numeric; the extract stores a numeric as a DECIMAL, which cannot hold NaN",
      });
   });

   it("builds an extract whose query ends in a -- comment, full and incremental", async () => {
      const base = planned("commented");
      const p = planned("commented", {
         sql: `${base.sql}\n-- a trailing note`,
         incremental: { watermark: "updated_at" },
      });
      const g1 = await build(p, 1);
      expect(g1.failure).toBeUndefined();
      await origin.runSQL(
         "INSERT INTO public.commented VALUES (3, '2026-01-03', 3.30)",
      );
      const g2 = await build(p, 2, g1.entry);
      expect(g2.failure).toBeUndefined();
      expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2, 3]);
   });

   it("fails closed on a NaN whose type chain runs past the resolver's depth (nine domains deep)", async () => {
      await origin.runSQL("CREATE DOMAIN d1 AS numeric(12,2)");
      for (let i = 2; i <= 9; i++) {
         await origin.runSQL(`CREATE DOMAIN d${i} AS d${i - 1}`);
      }
      await origin.runSQL(
         "CREATE TABLE public.nan_deep (id bigint primary key, amount d9)",
      );
      await origin.runSQL("INSERT INTO public.nan_deep VALUES (1, 'NaN')");
      const p = planned("nan_deep", {
         sql: `SELECT base."id" AS "id", base."amount" AS "amount" FROM "public"."nan_deep" AS base`,
         columns: [
            { name: "id", type: "number" },
            { name: "amount", type: "number" },
         ],
      });
      expect((await build(p, 1)).failure).toMatchObject({
         code: "extract_finding",
         extractFinding: { code: "extract-precision-lost" },
         retryable: false,
      });
   });

   it("fails a value DuckDB cannot take on arrival, a 2-D array in a numeric[] column, as not retryable", async () => {
      await origin.runSQL(
         "CREATE TABLE public.twod (id bigint primary key, amounts numeric(12,2)[])",
      );
      await origin.runSQL(
         "INSERT INTO public.twod VALUES (1, '{{1.10,2.20},{3.30,4.40}}')",
      );
      const p = planned("twod", {
         sql: `SELECT base."id" AS "id", base."amounts" AS "amounts" FROM "public"."twod" AS base`,
         columns: [
            { name: "id", type: "number" },
            { name: "amounts", type: "array", elementType: "number" },
         ],
      });
      const failed = await build(p, 1);
      expect(failed.failure?.reason).toContain(
         "a value the origin sent cannot be taken by the copy's column type, so no retry will build it",
      );
      expect(failed.failure?.retryable).toBe(false);
   });

   it("codes a full race's loser by the winner's nonce, though its COMMIT error is not DuckLake's Transaction conflict", async () => {
      const p = planned("nonce_race");
      // The losing COMMIT fails as DuckLake's snapshot-id retries end: a
      // duplicate key, not "Transaction conflict".
      const original = DuckDBConnection.prototype.runSQL;
      const spy = spyOnDuckDB("runSQL").mockImplementation(async function (
         this: DuckDBConnection,
         sql: string,
         ...rest: never[]
      ) {
         try {
            return await original.call(this, sql, ...rest);
         } catch (error) {
            if (sql === "COMMIT" && isBuildConflict(error)) {
               throw new Error(
                  'duplicate key value violates unique constraint "ducklake_snapshot_pkey"',
               );
            }
            throw error;
         }
      } as typeof original);
      let arrived = 0;
      let release!: () => void;
      const both = new Promise<void>((resolve) => {
         release = resolve;
      });
      const read: typeof issuePassthroughRead = async (...args) => {
         arrived += 1;
         if (arrived === 2) release();
         await both;
         return issuePassthroughRead(...args);
      };
      try {
         const [a, b] = await Promise.all([
            build(p, 1, undefined, { read }),
            build(p, 1, undefined, { read }),
         ]);
         const lost = [a, b].filter((r) => r.failure !== undefined);
         expect([a, b].filter((r) => r.entry !== undefined)).toHaveLength(1);
         expect(lost[0].failure).toMatchObject({
            code: "extract_finding",
            extractFinding: { code: "extract-build-conflict" },
            retryable: true,
         });
      } finally {
         spy.mockRestore();
      }
   });

   it("reports a generation whose COMMIT landed but whose reply was lost, full and incremental", async () => {
      // The build's tagged COMMIT runs, then the session reports a failure.
      // Here the session stays usable, so the incremental build's own
      // confirmation reads its snapshot. A real lost reply usually takes the
      // session with it: the incremental path then ends as
      // extract-generation-unconfirmed, which is safe (never retried at the
      // same number).
      let armed = false;
      const original = DuckDBConnection.prototype.runSQL;
      const spy = spyOnDuckDB("runSQL").mockImplementation(async function (
         this: DuckDBConnection,
         sql: string,
         ...rest: never[]
      ) {
         const result = await original.call(this, sql, ...rest);
         if (sql.includes("set_commit_message")) armed = true;
         if (armed && sql === "COMMIT") {
            armed = false;
            throw new Error("server closed the connection unexpectedly");
         }
         return result;
      } as typeof original);
      try {
         const p = planned("lost_reply", {
            incremental: { watermark: "updated_at" },
         });
         const g1 = await build(p, 1);
         expect(g1.failure).toBeUndefined();
         expect(typeof g1.entry.extract?.snapshot).toBe("number");
         await origin.runSQL(
            "INSERT INTO public.lost_reply VALUES (3, '2026-01-03', 3.30)",
         );
         const g2 = await build(p, 2, g1.entry);
         expect(g2.failure).toBeUndefined();
         expect(
            await idsAt(`${p.address}__g1`, g2.entry.extract!.snapshot!),
         ).toEqual([1, 2, 3]);
      } finally {
         spy.mockRestore();
      }
   });

   it("leaves an origin error that mentions a conflict uncoded", async () => {
      const p = planned("full");
      const failed = await build(p, 7, undefined, {
         read: async () => {
            throw new Error(
               "could not serialize access due to read/write dependencies among transactions (conflict out)",
            );
         },
      });
      expect(failed.failure?.code).toBeUndefined();
   });

   it("confirms and binds an incremental generation whose delta is empty", async () => {
      await origin.runSQL(
         "CREATE TABLE public.shrink (id bigint primary key, updated_at timestamp, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.shrink VALUES (1, '2026-01-01 00:00:00', 1.10), (2, '2026-01-02 00:00:00', 2.20)",
      );
      const p = planned("shrink", {
         incremental: { watermark: "updated_at", mergeKey: "id" },
      });
      const g1 = (await build(p, 1)).entry;
      // The row at the high-water mark goes: the next delta reads nothing.
      await origin.runSQL("DELETE FROM public.shrink WHERE id = 2");
      const g2 = await build(p, 2, g1);
      expect(g2.failure).toBeUndefined();
      const snapshot = g2.entry.extract!.snapshot!;
      // Its snapshot changed the generation's table, so it is confirmed and
      // read at.
      expect(await idsAt(`${p.address}__g1`, snapshot)).toEqual([1, 2]);
   });

   it("commits both of two concurrent incremental builds of different extracts in one destination", async () => {
      const incremental = { watermark: "updated_at" };
      const pa = planned("pair_a", { incremental });
      const pb = planned("pair_b", { incremental });
      const a1 = (await build(pa, 1)).entry;
      const b1 = (await build(pb, 1)).entry;
      for (const t of ["pair_a", "pair_b"]) {
         await origin.runSQL(
            `INSERT INTO public.${t} VALUES (3, '2026-01-03', 3.30)`,
         );
      }
      let arrived = 0;
      let release!: () => void;
      const both = new Promise<void>((resolve) => {
         release = resolve;
      });
      const read: typeof issuePassthroughRead = async (...args) => {
         arrived += 1;
         if (arrived === 2) release();
         await both;
         return issuePassthroughRead(...args);
      };
      const [a, b] = await Promise.all([
         build(pa, 2, a1, { read }),
         build(pb, 2, b1, { read }),
      ]);
      expect(a.failure).toBeUndefined();
      expect(b.failure).toBeUndefined();
      expect(await idsAt(`${pa.address}__g1`)).toEqual([1, 2, 3]);
      expect(await idsAt(`${pb.address}__g1`)).toEqual([1, 2, 3]);
   });

   it("builds a chained extract from its upstream's generation, in full even when asked for incremental", async () => {
      const up = planned("up", { incremental: { watermark: "updated_at" } });
      const down = planned("down", {
         originConnection: "credible",
         originDialect: "duckdb",
         upstreams: ["credible.up"],
         upstreamAddresses: { "credible.up": up.address },
         incremental: { watermark: "updated_at" },
         sql: `SELECT base."id" AS "id", base."updated_at" AS "updated_at", base."amount" AS "amount" FROM "credible"."extracts"."${up.address}" AS base WHERE base."id" > 0`,
      });
      const all = [up, down];
      // One run: the upstream first, the downstream reads what it just wrote.
      const instructions = [
         {
            sourceEntityId: down.sourceEntityId,
            materializedTableId: "d1",
            physicalTableName: `${down.address}__g1`,
            destination: "credible",
            generation: 1,
            extract: {},
         },
         {
            sourceEntityId: up.sourceEntityId,
            materializedTableId: "u1",
            physicalTableName: `${up.address}__g1`,
            destination: "credible",
            generation: 1,
            extract: {},
         },
      ];
      const checked = checkExtractInstructions(instructions, all);
      expect(checked.problems).toEqual([]);
      const first = await buildExtracts(checked.extracts, context);
      expect(first.failures).toEqual({});
      const downEntry = first.entries[down.sourceEntityId];
      const upEntry = first.entries[up.sourceEntityId];
      expect(downEntry.extract?.upstreams).toEqual([
         { kind: "extract", target: "credible.up", generation: 1 },
      ]);
      expect(downEntry.dataAsOf).toBe(upEntry.dataAsOf);
      expect(await idsAt(`${down.address}__g1`)).toEqual([1, 2]);
      // The upstream gains a row as generation 2; the downstream, asked to
      // extend its head, builds generation 2 in full instead (a chained
      // extract never extends), reading generation 2 as the host echoes it.
      await origin.runSQL(
         "INSERT INTO public.up VALUES (3, '2026-01-03', 3.30)",
      );
      const up2 = await build(up, 2, upEntry, { planned: all });
      expect(up2.failure).toBeUndefined();
      const down2 = await build(down, 2, downEntry, {
         upstreams: [up2.entry],
         planned: all,
      });
      expect(down2.failure).toBeUndefined();
      expect(down2.entry.extract?.upstreams).toEqual([
         { kind: "extract", target: "credible.up", generation: 2 },
      ]);
      expect(down2.entry.physicalTableName).toBe(`${down.address}__g2`);
      expect(down2.entry.extract?.base).toBeUndefined();
      // It equals its upstream's generation 2.
      const upRows = await idsAt(
         `${up.address}__g1`,
         up2.entry.extract!.snapshot!,
      );
      expect(upRows).toEqual([1, 2, 3]);
      expect(
         await idsAt(`${down.address}__g2`, down2.entry.extract!.snapshot!),
      ).toEqual(upRows);
      // A full generation read from the upstream's generation 1 reads it at
      // its own snapshot, never its table's head, which generation 2 moved.
      const down3 = await build(down, 3, undefined, {
         upstreams: [upEntry],
         planned: all,
      });
      expect(down3.failure).toBeUndefined();
      expect(await idsAt(`${down.address}__g3`)).toEqual([1, 2]);
      // An echoed upstream snapshot that is not its generation's own is
      // never read.
      const forged = await build(down, 4, undefined, {
         upstreams: [
            {
               ...up2.entry,
               extract: { ...up2.entry.extract!, snapshot: 1 },
            },
         ],
         planned: all,
      });
      expect(forged.failure?.reason).toMatch(/is not at snapshot 1/);
   });

   it("fails a build whose rows hold a value the copy cannot hold, as its SourceFailure with the finding, writing nothing", async () => {
      // An origin's exact read, as an origin stream adds one: a check
      // column the build reads and drops, here flagging id 3.
      const finding = (value: string) => ({
         code: "extract-precision-lost" as const,
         severity: "error" as const,
         location: { file: "a.malloy", queryName: "precise_extract" },
         message: `precise_extract.updated_at holds ${value} on pg, a TIMESTAMP_NTZ(9) with a digit past the microsecond; the extract stores timestamps to the microsecond`,
         why: "an extract must hold every value exactly, and its timestamps hold microseconds",
         fix: [],
      });
      const originReads: ExtractBuildContext["originReads"] = new Map([
         [
            "postgres",
            () => ({
               wrap: (sql: string) =>
                  `SELECT q.*, CASE WHEN q."id" = 3 THEN 0 ELSE 1 END AS "__check", CASE WHEN q."id" = 3 THEN 'id 3' END AS "__witness" FROM (${sql}) q`,
               checks: ["__check"],
               witnesses: { __check: "__witness" },
               findings: (row: Record<string, unknown>) =>
                  Number(row.__check) === 0
                     ? [finding(String(row.__witness))]
                     : [],
            }),
         ],
      ]);
      await origin.runSQL(
         "CREATE TABLE public.precise (id bigint primary key, updated_at timestamp, amount numeric(12,2))",
      );
      await origin.runSQL(
         "INSERT INTO public.precise VALUES (1, '2026-01-01', 1.10), (2, '2026-01-02', 2.20)",
      );
      const p = planned("precise", {
         incremental: { watermark: "updated_at" },
      });
      const withReads = async (generation: number, base?: ManifestEntry) => {
         const saved = context;
         context = { ...context, originReads };
         try {
            return await build(p, generation, base);
         } finally {
            context = saved;
         }
      };
      // Clean rows: built, the check column left out of the copy.
      const g1 = await withReads(1);
      expect(g1.failure).toBeUndefined();
      expect(g1.entry.schema?.map((c) => c.name)).toEqual([
         "id",
         "updated_at",
         "amount",
      ]);
      const columns = await lake([
         `SELECT list(column_name ORDER BY column_index) AS c FROM duckdb_columns() WHERE table_name = '${p.address}__g1'`,
      ]);
      expect(columns[0].c).toEqual(["id", "updated_at", "amount"]);
      // A delta that meets the value fails, and commits nothing.
      await origin.runSQL(
         "INSERT INTO public.precise VALUES (3, '2026-01-03', 3.30)",
      );
      const before = await snapshotCount();
      const g2 = await withReads(2, g1.entry);
      expect(g2.entry).toBeUndefined();
      expect(g2.failure).toMatchObject({
         code: "extract_finding",
         reason: finding("id 3").message,
         retryable: false,
         extractFinding: finding("id 3"),
      });
      expect(await snapshotCount()).toBe(before);
      expect(await idsAt(`${p.address}__g1`)).toEqual([1, 2]);
      // A full build that meets it writes no table.
      const g3 = await withReads(3);
      expect(g3.failure?.extractFinding?.code).toBe("extract-precision-lost");
      expect(
         await lake([
            `SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '${p.address}__g3'`,
         ]),
      ).toEqual([{ n: "0" }]);
   });

   it("builds from a DuckDB origin through the staged read, full and incremental, its checks failing a delta", async () => {
      const dir = tempDir("extract-builds-duckdb-");
      cleanups.push(dir.cleanup);
      const duck = recordConnectionType(
         new DuckDBConnection("duck", `${dir.dir}/origin.duckdb`),
         "duckdb",
      );
      try {
         await duck.runSQL(
            "CREATE TABLE main.orders (id BIGINT, updated_at TIMESTAMP, amount DECIMAL(38,10), big BIGINT)",
         );
         await duck.runSQL(
            "INSERT INTO main.orders VALUES (1, '2026-01-01', 1234567890123456789012345678.0123456789, 9007199254740993), (2, '2026-01-02', 2.2, -1)",
         );
         const p = planned("duck_orders", {
            originConnection: "duck",
            originDialect: "duckdb",
            sql: `SELECT base."id" AS "id", base."updated_at" AS "updated_at", base."amount" AS "amount", base."big" AS "big" FROM main.orders AS base`,
            columns: [
               { name: "id", type: "number" },
               { name: "updated_at", type: "timestamp" },
               { name: "amount", type: "number" },
               { name: "big", type: "number" },
            ],
            incremental: { watermark: "updated_at", mergeKey: "id" },
         });
         // A check column, as an origin's exact read adds one: id 4 fails.
         const describedTypes: string[][] = [];
         const originReads: ExtractBuildContext["originReads"] = new Map([
            [
               "duckdb",
               (_planned: PlannedExtract, described) => {
                  describedTypes.push(
                     (described ?? []).map((c) => `${c.name} ${c.originType}`),
                  );
                  return {
                     wrap: (sql: string) =>
                        `SELECT q.*, CASE WHEN q."id" = 4 THEN 0 ELSE 1 END AS "__check" FROM (${sql}) q`,
                     checks: ["__check"],
                     findings: (row: Record<string, unknown>) =>
                        Number(row.__check) === 0
                           ? [
                                {
                                   code: "extract-precision-lost" as const,
                                   severity: "error" as const,
                                   location: {
                                      file: "a.malloy",
                                      queryName: "duck_orders_extract",
                                   },
                                   message: "id 4 cannot be held",
                                   why: "an extract must hold every value exactly",
                                   fix: [],
                                },
                             ]
                           : [],
                  };
               },
            ],
         ]);
         const saved = context;
         context = {
            ...context,
            environment: {
               ...context.environment,
               getApiConnection: (name) =>
                  name === "duck"
                     ? { name: "duck", type: "duckdb" }
                     : saved.environment.getApiConnection(name),
            },
            originReads,
            originConnection: async (name) => {
               if (name !== "duck") throw new Error(`no connection ${name}`);
               return duck;
            },
            describeOrigin: (connection, sql, options) =>
               describeExtractColumns(
                  connection,
                  { sql, columns: [] },
                  options,
               ),
         };
         try {
            const g1 = await build(p, 1);
            expect(g1.failure).toBeUndefined();
            expect(g1.entry).toMatchObject({
               physicalTableName: `${p.address}__g1`,
               rowCount: 2,
            });
            // The read was given the origin's described types.
            expect(describedTypes[0]).toEqual([
               "id BIGINT",
               "updated_at TIMESTAMP",
               "amount DECIMAL(38,10)",
               "big BIGINT",
            ]);
            expect(g1.entry.schema).toEqual([
               { name: "id", type: "BIGINT" },
               { name: "updated_at", type: "TIMESTAMP" },
               { name: "amount", type: "DECIMAL(38,10)" },
               { name: "big", type: "BIGINT" },
            ]);
            const exact = await lake([
               `SELECT list(amount::VARCHAR ORDER BY id) AS a, list(big::VARCHAR ORDER BY id) AS b FROM credible.extracts.${p.address}__g1`,
            ]);
            expect(exact[0]).toEqual({
               a: ["1234567890123456789012345678.0123456789", "2.2000000000"],
               b: ["9007199254740993", "-1"],
            });
            // A delta: a changed row and a new one.
            await duck.runSQL(
               "UPDATE main.orders SET amount = 9.99, updated_at = '2026-01-05' WHERE id = 2",
            );
            await duck.runSQL(
               "INSERT INTO main.orders VALUES (3, '2026-01-06', 3.3, 3)",
            );
            const g2 = await build(p, 2, g1.entry);
            expect(g2.failure).toBeUndefined();
            const snapshot = g2.entry.extract!.snapshot!;
            const amounts = await lake([
               `SELECT list(amount::VARCHAR ORDER BY id) AS a FROM credible.extracts.${p.address}__g1 AT (VERSION => ${snapshot})`,
            ]);
            expect(amounts[0].a).toEqual([
               "1234567890123456789012345678.0123456789",
               "9.9900000000",
               "3.3000000000",
            ]);
            // A delta whose check fails commits nothing.
            await duck.runSQL(
               "INSERT INTO main.orders VALUES (4, '2026-01-07', 4.4, 4)",
            );
            const before = await snapshotCount();
            const g3 = await build(p, 3, g2.entry);
            expect(g3.entry).toBeUndefined();
            expect(g3.failure).toMatchObject({
               code: "extract_finding",
               extractFinding: { code: "extract-precision-lost" },
               retryable: false,
            });
            expect(await snapshotCount()).toBe(before);
            // And a full generation that meets it writes no table.
            const g4 = await build(p, 4);
            expect(g4.failure?.extractFinding?.code).toBe(
               "extract-precision-lost",
            );
            expect(
               await lake([
                  `SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = '${p.address}__g4'`,
               ]),
            ).toEqual([{ n: "0" }]);
         } finally {
            context = saved;
         }
      } finally {
         await duck.close();
      }
   });

   /**
    * `fn` with a fresh SQL Server database and a build context whose origin
    * `mssql` is a connection to it, read through the staged path.
    */
   async function withSqlServer(
      fn: (mssql: SQLServerConnection, db: string) => Promise<void>,
   ): Promise<void> {
      const db = `extract_builds_${token}_${Math.random().toString(36).slice(2, 6)}`;
      const mssqlConfig = {
         server: sqlserverHost,
         port: Number(process.env.SQLSERVER_TEST_PORT ?? 1433),
         user: process.env.SQLSERVER_TEST_USER ?? "sa",
         password: process.env.SQLSERVER_TEST_PASSWORD,
         trustServerCertificate: true,
      };
      const admin = new SQLServerConnection("admin", {
         ...mssqlConfig,
         database: "master",
      });
      await admin.runSQL(`CREATE DATABASE [${db}]`);
      const mssql = recordConnectionType(
         new SQLServerConnection("mssql", { ...mssqlConfig, database: db }),
         "sqlserver",
      );
      const saved = context;
      context = {
         ...context,
         environment: {
            ...context.environment,
            getApiConnection: (name) =>
               name === "mssql"
                  ? { name: "mssql", type: "sqlserver" }
                  : saved.environment.getApiConnection(name),
         },
         originConnection: async (name) => {
            if (name !== "mssql") throw new Error(`no connection ${name}`);
            return mssql;
         },
         describeOrigin: (connection, sql, options) =>
            describeExtractColumns(connection, { sql, columns: [] }, options),
      };
      try {
         await fn(mssql, db);
      } finally {
         context = saved;
         await mssql.close();
         await admin.runSQL(
            `ALTER DATABASE [${db}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [${db}]`,
         );
         await admin.close();
      }
   }

   it.skipIf(!sqlserverHost)(
      "builds from a SQL Server origin through the staged read, every value exact, and refuses a digit past the microsecond",
      () =>
         withSqlServer(async (mssql, db) => {
            await mssql.runSQL(
               "CREATE TABLE dbo.orders (id int, amount decimal(38,10), fee money, big bigint, wide decimal(38,0), ratio float, at datetime2(7), zoned datetimeoffset(7), day date, name nvarchar(20) COLLATE Latin1_General_100_CI_AS)",
            );
            await mssql.runSQL(
               "INSERT INTO dbo.orders VALUES " +
                  "(1, 1234567890123456789012345678.0123456789, 922337203685477.5807, 9223372036854775807, 9223372036854775807, 0.1, '2026-01-01T00:00:00.123456', '2026-01-01T05:30:00.654321+05:30', '2026-01-01', N'Ünïcode '), " +
                  "(2, -0.0000000001, -922337203685477.5808, -9223372036854775808, -9223372036854775808, -1.5e300, '2026-01-02T23:59:59.999999', '2026-01-02T00:00:00-08:00', '0001-01-01', N'b')",
            );
            const p = planned("mssql_orders", {
               originConnection: "mssql",
               originDialect: "sqlserver",
               sql: `SELECT base."id" AS "id", base."amount" AS "amount", base."fee" AS "fee", base."big" AS "big", base."wide" AS "wide", base."ratio" AS "ratio", base."at" AS "at", base."zoned" AS "zoned", base."day" AS "day", base."name" AS "name" FROM "${db}"."dbo"."orders" AS base`,
               columns: [
                  { name: "id", type: "number" },
                  { name: "amount", type: "number" },
                  { name: "fee", type: "number" },
                  { name: "big", type: "number" },
                  { name: "wide", type: "number" },
                  { name: "ratio", type: "number" },
                  { name: "at", type: "timestamp" },
                  { name: "zoned", type: "timestamptz" },
                  { name: "day", type: "date" },
                  { name: "name", type: "string" },
               ],
               exactCompare: ["name"],
            });
            const g1 = await build(p, 1);
            expect(g1.failure).toBeUndefined();
            expect(g1.entry).toMatchObject({ rowCount: 2 });
            expect(g1.entry.schema).toEqual([
               { name: "id", type: "INTEGER" },
               { name: "amount", type: "DECIMAL(38,10)" },
               { name: "fee", type: "DECIMAL(19,4)" },
               { name: "big", type: "BIGINT" },
               { name: "wide", type: "BIGINT" },
               { name: "ratio", type: "DOUBLE" },
               { name: "at", type: "TIMESTAMP" },
               { name: "zoned", type: "TIMESTAMP WITH TIME ZONE" },
               { name: "day", type: "DATE" },
               { name: "name", type: "VARCHAR" },
            ]);
            const copied = await lake([
               "SET TimeZone = 'UTC'",
               `SELECT list(amount::VARCHAR ORDER BY id) AS amount, list(fee::VARCHAR ORDER BY id) AS fee, list(big::VARCHAR ORDER BY id) AS big, list(wide::VARCHAR ORDER BY id) AS wide, list(ratio ORDER BY id) AS ratio, list(strftime("at", '%Y-%m-%d %H:%M:%S.%f') ORDER BY id) AS "at", list(strftime(zoned, '%Y-%m-%d %H:%M:%S.%f') ORDER BY id) AS zoned, list(day::VARCHAR ORDER BY id) AS day, list(name ORDER BY id) AS name FROM credible.extracts.${p.address}__g1`,
            ]);
            expect(copied[0]).toEqual({
               amount: [
                  "1234567890123456789012345678.0123456789",
                  "-0.0000000001",
               ],
               fee: ["922337203685477.5807", "-922337203685477.5808"],
               big: ["9223372036854775807", "-9223372036854775808"],
               wide: ["9223372036854775807", "-9223372036854775808"],
               ratio: [0.1, -1.5e300],
               at: ["2026-01-01 00:00:00.123456", "2026-01-02 23:59:59.999999"],
               zoned: [
                  "2026-01-01 00:00:00.654321",
                  "2026-01-02 08:00:00.000000",
               ],
               day: ["2026-01-01", "0001-01-01"],
               name: ["Ünïcode ", "b"],
            });
            // A multi-stage query, as Malloy compiles one for SQL Server
            // (a WITH, which T-SQL refuses inside a derived table).
            const staged = planned("mssql_staged", {
               originConnection: "mssql",
               originDialect: "sqlserver",
               sql: `WITH __stage0 AS (\n  SELECT \n     base."id" as "id",\n     COALESCE(SUM(base."amount"),0) as "t"\n  FROM ${db}.dbo.orders as base\n  GROUP BY base."id"\n)\nSELECT \n   base."id" as "id",\n   base."t" as "t"\nFROM __stage0 as base\nORDER BY 1 ASC OFFSET 0 ROWS`,
               columns: [
                  { name: "id", type: "number" },
                  { name: "t", type: "number" },
               ],
            });
            const s1 = await build(staged, 1);
            expect(s1.failure).toBeUndefined();
            expect(
               await lake([
                  `SELECT list(t::VARCHAR ORDER BY id) AS t FROM credible.extracts.${staged.address}__g1`,
               ]),
            ).toEqual([
               {
                  t: [
                     "1234567890123456789012345678.0123456789",
                     "-0.0000000001",
                  ],
               },
            ]);
            // A 100-nanosecond digit the copy cannot hold fails the build.
            await mssql.runSQL(
               "INSERT INTO dbo.orders (id, at) VALUES (3, '2026-01-03T00:00:00.0000001')",
            );
            const g2 = await build(p, 2);
            expect(g2.entry).toBeUndefined();
            expect(g2.failure).toMatchObject({
               code: "extract_finding",
               extractFinding: { code: "extract-precision-lost" },
               retryable: false,
            });
            // A decimal(38,0) is stored as a BIGINT: a value past its range
            // fails the build, named.
            for (const [g, past] of [
               [3, "9223372036854775808"],
               [4, "99999999999999999999999999999999999999"],
            ] as const) {
               await mssql.runSQL(
                  `DELETE FROM dbo.orders WHERE id >= 3; INSERT INTO dbo.orders (id, wide) VALUES (3, ${past})`,
               );
               const refused = await build(p, g);
               expect(refused.entry).toBeUndefined();
               expect(refused.failure).toMatchObject({
                  code: "extract_finding",
                  extractFinding: { code: "extract-precision-lost" },
                  retryable: false,
               });
               expect(refused.failure?.reason).toContain(
                  `holds ${past} on mssql, a decimal(38,0) past the signed 64-bit range`,
               );
            }
         }),
   );

   it.skipIf(!sqlserverHost)(
      "extends a SQL Server extract on a decimal, bigint, datetime2 or datetimeoffset watermark, bounded exactly, a multi-stage one included",
      () =>
         withSqlServer(async (mssql, db) => {
            const cases = [
               {
                  name: "dec",
                  type: "decimal(38,10)",
                  malloy: "number",
                  seed: ["1.5", "2.2500000001"],
                  // Below the mark by its last digit: never in the delta.
                  under: "2.2500000000",
                  past: "3.125",
                  text: "wm::VARCHAR",
                  expected: ["1.5000000000", "2.2500000001", "3.1250000000"],
               },
               {
                  name: "dec0",
                  type: "decimal(38,0)",
                  malloy: "number",
                  seed: ["1", "9007199254740993"],
                  // A double reads the mark as 9007199254740992.
                  under: "9007199254740992",
                  past: "9223372036854775807",
                  text: "wm::VARCHAR",
                  expected: ["1", "9007199254740993", "9223372036854775807"],
               },
               {
                  name: "big",
                  type: "bigint",
                  malloy: "number",
                  seed: ["1", "9007199254740993"],
                  // A double rounds the mark to 9007199254740992.
                  under: "9007199254740992",
                  past: "9007199254740995",
                  text: "wm::VARCHAR",
                  expected: ["1", "9007199254740993", "9007199254740995"],
               },
               {
                  name: "dt2",
                  type: "datetime2(7)",
                  malloy: "timestamp",
                  seed: [
                     "'2026-01-01T00:00:00'",
                     "'2026-01-02T00:00:00.000001'",
                  ],
                  under: "'2026-01-02T00:00:00'",
                  past: "'2026-01-03T00:00:00.5'",
                  text: "strftime(wm, '%Y-%m-%d %H:%M:%S.%f')",
                  expected: [
                     "2026-01-01 00:00:00.000000",
                     "2026-01-02 00:00:00.000001",
                     "2026-01-03 00:00:00.500000",
                  ],
               },
               {
                  name: "dto",
                  type: "datetimeoffset(7)",
                  malloy: "timestamptz",
                  seed: [
                     "'2026-01-01T00:00:00+00:00'",
                     "'2026-01-02T05:30:00.000001+05:30'",
                  ],
                  // The mark's instant less a microsecond, in another offset.
                  under: "'2026-01-01T16:00:00-08:00'",
                  past: "'2026-01-02T00:00:00.000002+00:00'",
                  text: "strftime(timezone('UTC', wm), '%Y-%m-%d %H:%M:%S.%f')",
                  expected: [
                     "2026-01-01 00:00:00.000000",
                     "2026-01-02 00:00:00.000001",
                     "2026-01-02 00:00:00.000002",
                  ],
               },
            ];
            for (const c of cases) {
               const table = `${db}.dbo.inc_${c.name}`;
               await mssql.runSQL(
                  `CREATE TABLE ${table} (id int, wm ${c.type}); INSERT INTO ${table} VALUES (1, ${c.seed[0]}), (2, ${c.seed[1]})`,
               );
               const columns = [
                  { name: "id", type: "number" },
                  { name: "wm", type: c.malloy },
               ];
               const plain = planned(`mssql_inc_${c.name}`, {
                  originConnection: "mssql",
                  originDialect: "sqlserver",
                  sql: `SELECT base."id" as "id", base."wm" as "wm" FROM ${table} as base`,
                  columns,
                  incremental: { watermark: "wm", mergeKey: "id" },
               });
               // As Malloy compiles a multi-stage SQL Server query: a WITH.
               const staged = planned(`mssql_inc_${c.name}_staged`, {
                  originConnection: "mssql",
                  originDialect: "sqlserver",
                  sql: `WITH __stage0 AS (\n  SELECT \n     base."id" as "id",\n     base."wm" as "wm"\n  FROM ${table} as base\n)\nSELECT \n   base."id" as "id",\n   base."wm" as "wm"\nFROM __stage0 as base`,
                  columns,
                  incremental: { watermark: "wm", mergeKey: "id" },
               });
               const firsts = [];
               for (const p of [plain, staged]) {
                  const g1 = await build(p, 1);
                  expect(g1.failure).toBeUndefined();
                  firsts.push(g1.entry);
               }
               await mssql.runSQL(
                  `INSERT INTO ${table} VALUES (3, ${c.under}), (4, ${c.past})`,
               );
               for (const [i, p] of [plain, staged].entries()) {
                  const g2 = await build(p, 2, firsts[i]);
                  expect(g2.failure).toBeUndefined();
                  expect(g2.entry).toMatchObject({
                     physicalTableName: `${p.address}__g1`,
                     generation: 2,
                     extract: { base: { generation: 1 } },
                  });
                  const rows = await lake([
                     "SET TimeZone = 'UTC'",
                     `SELECT list(id::INTEGER ORDER BY id) AS ids, list(${c.text} ORDER BY id) AS wm FROM credible.extracts.${p.address}__g1 AT (VERSION => ${g2.entry.extract!.snapshot})`,
                  ]);
                  // Row 3 sits under the mark: a full read would hold it, a
                  // delta bounded exactly does not.
                  expect(rows[0]).toEqual({ ids: [1, 2, 4], wm: c.expected });
               }
            }
         }),
   );

   it("builds from a Databricks origin through its exact read, from the driver's recorded answers", async () => {
      // DESCRIBE QUERY's answer and the rows the exact read's SQL returns,
      // as the driver hands them over: every decimal, bigint and timestamp
      // already text, written so at the origin.
      const describeRows = [
         { col_name: "id", data_type: "bigint", comment: null },
         { col_name: "updated_at", data_type: "timestamp", comment: null },
         { col_name: "amount", data_type: "decimal(38,10)", comment: null },
         { col_name: "ratio", data_type: "double", comment: null },
         { col_name: "tags", data_type: "array<bigint>", comment: null },
         {
            col_name: "info",
            data_type: "struct<a:decimal(20,5),t:timestamp>",
            comment: null,
         },
      ];
      const rows = [
         {
            id: "9223372036854775807",
            updated_at: "0001-01-01 00:00:00.000001",
            amount: "1234567890123456789012345678.0123456789",
            ratio: "NaN",
            tags: ["9223372036854775807", "-9223372036854775808"],
            info: {
               a: "123456789012345.12345",
               t: "2024-02-29 23:59:59.999999",
            },
         },
         {
            id: "2",
            updated_at: "2026-01-02 00:00:00.000000",
            amount: "-0.0000000001",
            ratio: "1.0E-10",
            tags: [],
            info: null,
         },
      ];
      const config: ApiConnection = {
         name: "dbx",
         type: "databricks",
         databricksConnection: {
            host: "adb-1.net",
            path: "/sql/1.0/w",
            token: "t",
         },
      };
      const sent: string[] = [];
      const dbx = recordConnectionType(
         {
            name: "dbx",
            dialectName: "databricks",
            async runSQL(sql: string) {
               sent.push(sql);
               return { rows: describeRows, totalRows: describeRows.length };
            },
         } as unknown as Connection,
         "databricks",
         { config },
      );
      const p = planned("dbx_orders", {
         originConnection: "dbx",
         originDialect: "databricks",
         sql: "SELECT base.`id` AS `id`, base.`updated_at` AS `updated_at`, base.`amount` AS `amount`, base.`ratio` AS `ratio`, base.`tags` AS `tags`, base.`info` AS `info` FROM `main`.`sales`.`orders` AS base",
         columns: [
            { name: "id", type: "number" },
            { name: "updated_at", type: "timestamp" },
            { name: "amount", type: "number" },
            { name: "ratio", type: "number" },
            { name: "tags", type: "array", elementType: "number" },
            { name: "info", type: "record" },
         ],
         incremental: { watermark: "updated_at", mergeKey: "id" },
      });
      // A delta: row 2 changed, row 3 new.
      const delta = [
         {
            ...rows[1],
            amount: "9.9900000000",
            updated_at: "2026-01-05 00:00:00.000000",
         },
         {
            id: "3",
            updated_at: "2026-01-06 12:34:56.654321",
            amount: "3.3",
            ratio: "-Infinity",
            tags: ["3"],
            info: { a: "-0.00001", t: null },
         },
      ];
      const streamed: { sql: string; config?: string }[] = [];
      const saved = context;
      context = {
         ...context,
         environment: {
            ...context.environment,
            getApiConnection: (name) =>
               name === "dbx"
                  ? config
                  : saved.environment.getApiConnection(name),
         },
         // Production's exact read; only the driver is recorded, with the
         // registered streamer's flags (it is counted).
         originStreams: new Map([
            [
               "databricks",
               Object.assign(
                  (connection: Connection, sql: string) => {
                     streamed.push({
                        sql,
                        config: (
                           connectionConfigOf(connection) as
                              | ApiConnection
                              | undefined
                        )?.type,
                     });
                     const answer = streamed.length === 1 ? rows : delta;
                     // Every row in years 1 to 9999: the read's range checks
                     // (updated_at, info.t) pass.
                     return (async function* () {
                        for (const row of answer) {
                           yield {
                              ...row,
                              __publisher_range_0: 1,
                              __publisher_witness_0: null,
                              __publisher_range_1: 1,
                              __publisher_witness_1: null,
                              // The staged read counts its own rows.
                              __publisher_total: answer.length,
                           };
                        }
                     })();
                  },
                  {
                     endsExplicitly:
                        ORIGIN_STREAMS.get("databricks")?.endsExplicitly,
                  },
               ),
            ],
         ]),
         originConnection: async (name) => {
            if (name !== "dbx") throw new Error(`no connection ${name}`);
            return dbx;
         },
         describeOrigin: (connection, sql, options) =>
            describeExtractColumns(connection, { sql, columns: [] }, options),
      };
      try {
         const g1 = await build(p, 1);
         expect(g1.failure).toBeUndefined();
         expect(sent).toEqual([`DESCRIBE QUERY ${p.sql}\n`]);
         // The exact read, inside the staged read's row count.
         expect(streamed[0].sql).toContain(
            "date_format(__o.`updated_at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `updated_at`",
         );
         expect(streamed[0].sql).toContain(
            "CASE WHEN coalesce((CAST(__o.`updated_at` AS DATE) < DATE'0001-01-01' OR CAST(__o.`updated_at` AS DATE) > DATE'9999-12-31'), false) THEN 0 ELSE 1 END AS `__publisher_range_0`",
         );
         expect(streamed.map((x) => x.config)).toEqual(["databricks"]);
         expect(
            streamed[0].sql.startsWith(
               "SELECT __publisher_read.*, COUNT(*) OVER () AS __publisher_total FROM (",
            ),
         ).toBe(true);
         expect(streamed[0].sql).toContain(
            databricksExactSelect(
               p.sql,
               describeRows.map((r) => ({
                  name: r.col_name,
                  originType: r.data_type,
               })),
            ),
         );
         expect(g1.entry.schema).toEqual([
            { name: "id", type: "BIGINT" },
            { name: "updated_at", type: "TIMESTAMP" },
            { name: "amount", type: "DECIMAL(38,10)" },
            { name: "ratio", type: "DOUBLE" },
            { name: "tags", type: "BIGINT[]" },
            { name: "info", type: "STRUCT(a DECIMAL(20,5), t TIMESTAMP)" },
         ]);
         expect(
            await lake([
               `SELECT id::VARCHAR AS id, updated_at::VARCHAR AS updated_at, amount::VARCHAR AS amount, ratio::VARCHAR AS ratio, tags::VARCHAR AS tags, info::VARCHAR AS info FROM credible.extracts.${p.address}__g1 ORDER BY id DESC`,
            ]),
         ).toEqual([
            {
               id: "9223372036854775807",
               updated_at: "0001-01-01 00:00:00.000001",
               amount: "1234567890123456789012345678.0123456789",
               ratio: "nan",
               tags: "[9223372036854775807, -9223372036854775808]",
               info: "{'a': 123456789012345.12345, 't': '2024-02-29 23:59:59.999999'}",
            },
            {
               id: "2",
               updated_at: "2026-01-02 00:00:00",
               amount: "-0.0000000001",
               ratio: "1e-10",
               tags: "[]",
               info: null,
            },
         ]);
         // The delta is bounded on the origin's own timestamp, then read
         // as text: the bound never compares a rendering.
         const g2 = await build(p, 2, g1.entry);
         expect(g2.failure).toBeUndefined();
         const deltaSql = streamed[1].sql;
         expect(
            deltaSql.includes("SELECT CAST(__o.`id` AS STRING) AS `id`"),
         ).toBe(true);
         expect(deltaSql).toContain(
            "`updated_at` >= TIMESTAMP '2026-01-02 00:00:00.000000'",
         );
         expect(deltaSql).not.toContain(
            "date_format(__o.`updated_at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') >=",
         );
         expect(
            await lake([
               `SELECT list(id::VARCHAR ORDER BY id::HUGEINT) AS ids, list(amount::VARCHAR ORDER BY id::HUGEINT) AS amounts, list(ratio::VARCHAR ORDER BY id::HUGEINT) AS ratios, list(updated_at::VARCHAR ORDER BY id::HUGEINT) AS ats FROM credible.extracts.${p.address}__g1 AT (VERSION => ${g2.entry.extract!.snapshot})`,
            ]),
         ).toEqual([
            {
               ids: ["2", "3", "9223372036854775807"],
               amounts: [
                  "9.9900000000",
                  "3.3000000000",
                  "1234567890123456789012345678.0123456789",
               ],
               ratios: ["1e-10", "-inf", "nan"],
               ats: [
                  "2026-01-05 00:00:00",
                  "2026-01-06 12:34:56.654321",
                  "0001-01-01 00:00:00.000001",
               ],
            },
         ]);
      } finally {
         context = saved;
      }
   });

   const dbxEnv = {
      host: process.env.DATABRICKS_TEST_HOST,
      path: process.env.DATABRICKS_TEST_HTTP_PATH,
      token: process.env.DATABRICKS_TEST_TOKEN,
      catalog: process.env.DATABRICKS_TEST_CATALOG,
      schema: process.env.DATABRICKS_TEST_SCHEMA,
   };
   const dbxLive = Object.values(dbxEnv).every(
      (v) => v !== undefined && v !== "",
   );

   it.skipIf(!dbxLive)(
      "builds from a live Databricks origin, full and incremental, exactly",
      async () => {
         // Every configured identifier and credential, kept out of what fails.
         const redact = (text: string) =>
            Object.entries(dbxEnv).reduce(
               (out, [key, value]) =>
                  value ? out.split(value).join(`<${key}>`) : out,
               text,
            );
         const safe = async <T>(work: () => Promise<T>): Promise<T> => {
            try {
               return await work();
            } catch (error) {
               throw new Error(
                  redact(
                     error instanceof Error ? error.message : String(error),
                  ),
               );
            }
         };
         const built = (r: Awaited<ReturnType<typeof build>>) => {
            if (r.failure) throw new Error(redact(JSON.stringify(r.failure)));
            return r.entry;
         };
         const q = (n: string) => `\`${n.replace(/`/g, "``")}\``;
         const table = `${q(dbxEnv.catalog!)}.${q(dbxEnv.schema!)}.${q(`publisher_extract_probe_${token}_build`)}`;
         const config: ApiConnection = {
            name: "dbx",
            type: "databricks",
            databricksConnection: {
               host: dbxEnv.host!,
               path: dbxEnv.path!,
               token: dbxEnv.token!,
            },
         };
         const dbx = recordConnectionType(
            new DatabricksConnection("dbx", {
               host: dbxEnv.host!,
               path: dbxEnv.path!,
               token: dbxEnv.token!,
            }),
            "databricks",
            { config },
         );
         const run = (sql: string) => safe(() => dbx.runSQL(sql));
         const saved = context;
         try {
            await run(
               `CREATE TABLE ${table} (id BIGINT, updated_at TIMESTAMP, amount DECIMAL(38,10), tags ARRAY<BIGINT>, info STRUCT<a: DECIMAL(20,5), t: TIMESTAMP>)`,
            );
            await run(
               `INSERT INTO ${table} VALUES (9223372036854775807, TIMESTAMP'0001-01-01 00:00:00.000001', 1234567890123456789012345678.0123456789, ARRAY(9223372036854775807), named_struct('a', 123456789012345.12345, 't', TIMESTAMP'2024-02-29 23:59:59.999999')), (2, TIMESTAMP'2026-01-02 00:00:00', -0.0000000001, ARRAY(), NULL)`,
            );
            const p = planned("dbx_live", {
               originConnection: "dbx",
               originDialect: "databricks",
               sql: `SELECT base.\`id\` AS \`id\`, base.\`updated_at\` AS \`updated_at\`, base.\`amount\` AS \`amount\`, base.\`tags\` AS \`tags\`, base.\`info\` AS \`info\` FROM ${table} AS base`,
               columns: [
                  { name: "id", type: "number" },
                  { name: "updated_at", type: "timestamp" },
                  { name: "amount", type: "number" },
                  { name: "tags", type: "array", elementType: "number" },
                  { name: "info", type: "record" },
               ],
               incremental: { watermark: "updated_at", mergeKey: "id" },
            });
            context = {
               ...context,
               environment: {
                  ...context.environment,
                  getApiConnection: (name) =>
                     name === "dbx"
                        ? config
                        : saved.environment.getApiConnection(name),
               },
               originConnection: async (name) => {
                  if (name !== "dbx") throw new Error(`no connection ${name}`);
                  return dbx;
               },
               describeOrigin: (connection, sql, options) =>
                  describeExtractColumns(
                     connection,
                     { sql, columns: [] },
                     options,
                  ),
            };
            const g1 = built(await safe(() => build(p, 1)));
            const values = async (snapshot?: number) =>
               lake([
                  `SELECT list(id::VARCHAR ORDER BY id) AS ids, list(updated_at::VARCHAR ORDER BY id) AS ats, list(amount::VARCHAR ORDER BY id) AS amounts, list(tags::VARCHAR ORDER BY id) AS tags, list(info::VARCHAR ORDER BY id) AS infos FROM credible.extracts.${p.address}__g1${snapshot !== undefined ? ` AT (VERSION => ${snapshot})` : ""}`,
               ]);
            expect(await values()).toEqual([
               {
                  ids: ["2", "9223372036854775807"],
                  ats: ["2026-01-02 00:00:00", "0001-01-01 00:00:00.000001"],
                  amounts: [
                     "-0.0000000001",
                     "1234567890123456789012345678.0123456789",
                  ],
                  tags: ["[]", "[9223372036854775807]"],
                  infos: [
                     null,
                     "{'a': 123456789012345.12345, 't': '2024-02-29 23:59:59.999999'}",
                  ],
               },
            ]);
            await run(
               `UPDATE ${table} SET amount = 9.99, updated_at = TIMESTAMP'2026-01-05 00:00:00' WHERE id = 2`,
            );
            await run(
               `INSERT INTO ${table} VALUES (3, TIMESTAMP'2026-01-06 12:34:56.654321', 3.3, ARRAY(3), named_struct('a', -0.00001, 't', NULL))`,
            );
            const g2 = built(await safe(() => build(p, 2, g1)));
            expect(await values(g2.extract!.snapshot!)).toEqual([
               {
                  ids: ["2", "3", "9223372036854775807"],
                  ats: [
                     "2026-01-05 00:00:00",
                     "2026-01-06 12:34:56.654321",
                     "0001-01-01 00:00:00.000001",
                  ],
                  amounts: [
                     "9.9900000000",
                     "3.3000000000",
                     "1234567890123456789012345678.0123456789",
                  ],
                  tags: ["[]", "[3]", "[9223372036854775807]"],
                  infos: [
                     null,
                     "{'a': -0.00001, 't': NULL}",
                     "{'a': 123456789012345.12345, 't': '2024-02-29 23:59:59.999999'}",
                  ],
               },
            ]);
         } finally {
            context = saved;
            await run(`DROP TABLE IF EXISTS ${table}`).catch(() => undefined);
            await dbx.close();
         }
      },
   );

   it("refuses a chained build that would read a table that is not one of the package's extracts", async () => {
      const down = planned("leak", {
         originConnection: "credible",
         originDialect: "duckdb",
         upstreams: [],
         sql: `SELECT 1 AS "id" FROM "credible"."extracts"."other_package__x1111111111111111__g1" AS base`,
      });
      // With no upstream it is read from its origin, which is no warehouse.
      const result = await build(down, 1);
      expect(result.failure?.reason).toMatch(/which no extract build reads/);
   });
});
