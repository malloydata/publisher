// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a write that leaves a table empty commits to a real DuckLake catalog: a
 * file one here, and a Postgres one when PUBLISHER_TEST_POSTGRES_URL is set.
 */

import {
   afterAll,
   afterEach,
   beforeAll,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import { join } from "path";
import { Client } from "pg";
import type { components } from "../../api";
import { readDuckLakeTableStats } from "../materialization";
import {
   createIsolatedBuildSession,
   type IsolatedSessionConnection,
} from "../materialization/run/materialization_build_session";
import {
   createEmptyTable,
   mergeIntoTable,
   writeTableAs,
   type CopyRecord,
} from "./storage_table_load";

type ApiConnection = components["schemas"]["Connection"];
type Row = Record<string, unknown>;

const PG_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const META = '"__ducklake_metadata_lake"';

const rowsOf = async (session: IsolatedSessionConnection, sql: string) =>
   ((await session.runSQL(sql)) as unknown as { rows: Row[] }).rows;

for (const catalog of ["file", "postgres"] as const) {
   describe.skipIf(catalog === "postgres" && !PG_URL)(
      `an empty table's statistics, on a ${catalog} catalog`,
      () => {
         let pg: Client;
         const databases: string[] = [];
         let lake: ReturnType<typeof createIsolatedBuildSession> | undefined;
         let round = 0;

         beforeAll(async () => {
            if (catalog === "file") return;
            pg = new Client({ connectionString: PG_URL });
            await pg.connect();
         });
         afterEach(async () => {
            if (!lake) return;
            await lake.session.runSQL("DETACH lake");
            await lake.dispose();
            lake = undefined;
         });
         afterAll(async () => {
            if (catalog === "file") return;
            for (const db of databases) {
               await pg.query(`DROP DATABASE IF EXISTS "${db}" WITH (FORCE)`);
            }
            await pg.end();
         });

         /** A session on a new catalog that records `inliningLimit`, or records none. */
         async function attached(
            inliningLimit: number | undefined = 0,
         ): Promise<IsolatedSessionConnection> {
            lake = createIsolatedBuildSession("empty_stats");
            const { session, workDir } = lake;
            let at = join(workDir, "catalog.ducklake");
            await session.runSQL("INSTALL ducklake; LOAD ducklake");
            if (catalog === "postgres") {
               const db = `empty_stats_${process.pid}_${round++}`;
               await pg.query(`CREATE DATABASE "${db}"`);
               databases.push(db);
               const u = new URL(PG_URL!);
               await session.runSQL("INSTALL postgres; LOAD postgres");
               at =
                  `postgres:host=${u.hostname} port=${u.port || 5432} dbname=${db} ` +
                  `user=${decodeURIComponent(u.username)}` +
                  (u.password
                     ? ` password=${decodeURIComponent(u.password)}`
                     : "");
            }
            await session.runSQL(
               `ATTACH 'ducklake:${at}' AS lake (DATA_PATH '${join(workDir, "data")}/')`,
            );
            if (inliningLimit !== undefined) {
               await session.runSQL(
                  `CALL lake.set_option('data_inlining_row_limit', ${inliningLimit})`,
               );
            }
            await session.runSQL("CREATE SCHEMA lake.s");
            return session;
         }

         async function object(
            session: IsolatedSessionConnection,
            select: string,
         ): Promise<string> {
            const file = join(lake!.workDir, `o${round++}.parquet`);
            await session.runSQL(
               `COPY (${select}) TO '${file}' (FORMAT parquet)`,
            );
            return file;
         }

         async function merge(
            session: IsolatedSessionConnection,
            objects: string[],
            over: { mode?: "merge" | "replace"; maxDeletedRows?: number } = {},
         ) {
            try {
               return await mergeIntoTable(session, {
                  destinationName: "lake",
                  destinationConnection: {
                     name: "lake",
                     type: "ducklake",
                  } as ApiConnection,
                  schemaName: "s",
                  tableName: "t",
                  mode: over.mode ?? "merge",
                  key: ["id"],
                  objects,
                  maxDeletedRows: over.maxDeletedRows,
                  record: { id: "1", table: "s.t", requestDigest: "d" },
                  assertLockHeld: async () => undefined,
               });
            } finally {
               for (const helper of ["stage", "changes", "stale"]) {
                  await session.runSQL(
                     `DROP TABLE IF EXISTS "__publisher_${helper}"`,
                  );
               }
            }
         }

         const define = (
            session: IsolatedSessionConnection,
            objects: string[],
            assertLockHeld: () => Promise<void> = async () => undefined,
         ) =>
            createEmptyTable(session, {
               destinationName: "lake",
               schemaName: "s",
               tableName: "t",
               key: ["id"],
               objects,
               assertLockHeld,
            });

         /** The statistics rows of the live `s.t`: none, or one. */
         const statsOf = (session: IsolatedSessionConnection) =>
            rowsOf(
               session,
               `SELECT record_count::INTEGER AS records, next_row_id::INTEGER AS next, file_size_bytes::INTEGER AS bytes FROM ${META}.ducklake_table_stats ` +
                  `WHERE table_id IN (SELECT table_id FROM ${META}.ducklake_table WHERE table_name = 't' AND end_snapshot IS NULL)`,
            );
         const EMPTY = [{ records: 0, next: 0, bytes: 0 }];

         const snapshotCount = async (session: IsolatedSessionConnection) =>
            (
               await rowsOf(
                  session,
                  "SELECT count(*)::INTEGER AS n FROM lake.snapshots()",
               )
            )[0].n;

         const recordedLimit = async (session: IsolatedSessionConnection) =>
            (
               await rowsOf(
                  session,
                  `SELECT value FROM ${META}.ducklake_metadata WHERE key = 'data_inlining_row_limit'`,
               )
            ).map((r) => r.value);

         const NO_ROWS = "SELECT 1 AS id, 'x' AS v WHERE false";

         it("DuckLake itself writes none for a load of no rows (the reason this exists)", async () => {
            const session = await attached();
            await session.runSQL(`CREATE TABLE lake.s.t AS ${NO_ROWS}`);
            await session.runSQL(
               "BEGIN; INSERT INTO lake.s.t VALUES (1, 'x'); DELETE FROM lake.s.t; COMMIT",
            );
            expect(await statsOf(session)).toEqual([]);
         });

         for (const limit of [0, undefined, 10]) {
            it(`a keyed load, a define and a copy of no rows each leave them, the catalog's inlining limit (${limit ?? "none"}) as it was`, async () => {
               const session = await attached(limit);
               const none = await object(session, NO_ROWS);
               const recorded = await recordedLimit(session);
               const writes = [
                  () => merge(session, [none]),
                  () => define(session, [none]),
                  () =>
                     writeTableAs(
                        session,
                        {
                           destinationName: "lake",
                           schemaName: "s",
                           tableName: "t",
                           mode: "create",
                           record: {
                              publisherTable: 1,
                              kind: "copy",
                              requestDigest: "d",
                              created: true,
                           } satisfies CopyRecord,
                           assertLockHeld: async () => undefined,
                        },
                        `read_parquet('${none}')`,
                     ),
               ];
               for (const write of writes) {
                  await write();
                  expect(await statsOf(session)).toEqual(EMPTY);
                  expect(await recordedLimit(session)).toEqual(recorded);
                  await session.runSQL("DROP TABLE lake.s.t");
               }
            });
         }

         it("repairs a table left empty before, at a load that changes nothing, once", async () => {
            const session = await attached();
            await session.runSQL(`CREATE TABLE lake.s.t AS ${NO_ROWS}`);
            const none = await object(session, NO_ROWS);
            const before = Number(await snapshotCount(session));
            const outcome = await merge(session, [none]);
            expect(outcome.committedAfter).toBeUndefined();
            expect(await statsOf(session)).toEqual(EMPTY);
            await merge(session, [none]);
            expect(await snapshotCount(session)).toBe(before + 1);
         });

         it("shows no reader the row: not between its statements, in the change feed, nor in the route's numbers", async () => {
            const session = await attached();
            const reader = session.runSQL.bind(session);
            const none = await object(session, NO_ROWS);
            await define(session, [none]);
            await session.runSQL("DROP TABLE lake.s.t");
            // A second connection on the same database reads what is committed.
            const seen: unknown[] = [];
            const other = createIsolatedBuildSession("empty_stats_reader");
            const attach =
               catalog === "postgres"
                  ? `ATTACH 'ducklake:postgres:host=${new URL(PG_URL!).hostname} port=${new URL(PG_URL!).port || 5432} dbname=${databases.at(-1)} user=${decodeURIComponent(new URL(PG_URL!).username)} password=${decodeURIComponent(new URL(PG_URL!).password)}' AS lake (READ_ONLY)`
                  : undefined;
            const spy = spyOn(session, "runSQL").mockImplementation((async (
               sql: string,
               ...rest: []
            ) => {
               const result = await reader(sql, ...rest);
               if (attach && /^(INSERT INTO|DELETE FROM|COMMIT)/.test(sql)) {
                  const [row] = await rowsOf(
                     other.session,
                     "SELECT count(*)::INTEGER AS n FROM lake.s.t",
                  );
                  seen.push(row.n);
               }
               return result;
            }) as never);
            try {
               if (attach) {
                  await other.session.runSQL(
                     "LOAD ducklake; LOAD postgres; " + attach,
                  );
               }
               await define(session, [none]);
            } finally {
               spy.mockRestore();
               if (attach) await other.session.runSQL("DETACH lake");
               await other.dispose();
            }
            // After the define's COMMIT, the INSERT, the DELETE and the COMMIT.
            if (attach) expect(seen).toEqual([0, 0, 0, 0]);
            const [{ last, created }] = await rowsOf(
               session,
               "SELECT max(snapshot_id)::INTEGER AS last, max(snapshot_id) FILTER (WHERE commit_extra_info IS NOT NULL)::INTEGER AS created FROM lake.snapshots()",
            );
            expect(last).toBe(Number(created) + 1);
            expect(
               await rowsOf(
                  session,
                  `SELECT * FROM ducklake_table_changes('lake', 's', 't', ${created}, ${last})`,
               ),
            ).toEqual([]);
            const stats = await readDuckLakeTableStats(
               (sql) => rowsOf(session, sql),
               ["lake", "s", "t"],
               undefined,
               "duckdb",
            );
            const [at] = await rowsOf(
               session,
               `SELECT snapshot_time::VARCHAR AS at FROM lake.snapshots() WHERE snapshot_id = ${created}`,
            );
            expect(stats).toMatchObject({ rowCount: 0, bytes: 0 });
            // Last modified is the define's own, not the statistics snapshot's.
            expect(
               new Date(
                  (stats as { lastModified: string }).lastModified,
               ).getTime(),
            ).toBe(Math.floor(new Date(String(at.at)).getTime()));
            expect(
               (
                  await rowsOf(
                     session,
                     `SELECT count(*)::INTEGER AS n FROM ${META}.ducklake_data_file`,
                  )
               )[0].n,
            ).toBe(0);
         });

         it("leaves min, max and the counts of the rows loaded next right, in a table of every type kept", async () => {
            const session = await attached();
            const select =
               "SELECT i::INTEGER AS id, (i * 1.5)::DECIMAL(18, 3) AS dec, i::HUGEINT AS h, i::DOUBLE AS f, 'v' || i AS v, (i % 2 = 0) AS b, " +
               "DATE '2024-01-01' + i::INTEGER AS d, TIMESTAMPTZ '2024-01-01 00:00:00+00' AS tz, TIME '01:02:03' AS tm, INTERVAL 1 DAY AS iv, " +
               "'\\x00'::BLOB AS bl, uuid() AS u, [i] AS l, {'a': i, 'n': ['x']} AS st, MAP {'k': i} AS m, '{}'::JSON AS j FROM range(5, 8) r(i)";
            const none = await object(session, `${select} WHERE false`);
            const some = await object(session, select);
            await merge(session, [none]);
            expect(await statsOf(session)).toEqual(EMPTY);
            await merge(session, [some]);
            expect(
               await rowsOf(
                  session,
                  "SELECT min(id) AS lo, max(id) AS hi, min(v) AS v, min(d)::VARCHAR AS d, count(*)::INTEGER AS n, count(id)::INTEGER AS ids, " +
                     "count(*) FILTER (WHERE id IS NULL)::INTEGER AS nulls FROM lake.s.t",
               ),
            ).toEqual([
               {
                  lo: 5,
                  hi: 7,
                  v: "v5",
                  d: "2024-01-06",
                  n: 3,
                  ids: 3,
                  nulls: 0,
               },
            ]);
            expect((await statsOf(session))[0]).toMatchObject({
               records: 3,
               next: 3,
            });
         });

         it("fills a partitioned table, and leaves one with a NOT NULL or a GEOMETRY column as it was", async () => {
            const session = await attached();
            const none = await object(session, NO_ROWS);
            for (const [ddl, expected] of [
               [
                  "CREATE TABLE lake.s.t (id INTEGER, v VARCHAR); ALTER TABLE lake.s.t SET PARTITIONED BY (v)",
                  EMPTY,
               ],
               ["CREATE TABLE lake.s.t (id INTEGER, v VARCHAR NOT NULL)", []],
               [
                  "CREATE TABLE lake.s.t (id INTEGER, v VARCHAR, g GEOMETRY)",
                  [],
               ],
            ] as const) {
               await session.runSQL(ddl);
               expect((await merge(session, [none])).result.rowCount).toBe(0);
               expect(await statsOf(session)).toEqual([...expected]);
               await session.runSQL("DROP TABLE lake.s.t");
            }
         });

         it("leaves the write committed when its lock is lost before the statistics, and nothing when it is lost before the write", async () => {
            const session = await attached();
            const none = await object(session, NO_ROWS);
            let checks = 0;
            const lostAt = (n: number) => async () => {
               if (++checks === n) throw new Error("lock lost");
            };
            await expect(define(session, [none], lostAt(1))).rejects.toThrow(
               "lock lost",
            );
            expect(
               await rowsOf(
                  session,
                  "SELECT 1 FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = 't'",
               ),
            ).toEqual([]);
            checks = 0;
            const before = Number(await snapshotCount(session));
            await define(session, [none], lostAt(2));
            expect(await snapshotCount(session)).toBe(before + 1);
            expect(await statsOf(session)).toEqual([]);
            // The next load finds a session that inlines nothing, and repairs it.
            await merge(session, [none]);
            expect(await statsOf(session)).toEqual(EMPTY);
         });
      },
   );
}
