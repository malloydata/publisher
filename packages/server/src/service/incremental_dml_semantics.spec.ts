// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// What the generated delta DML actually DOES, proven by executing it.
//
// The statement TEXT is pinned in incremental_apply.spec.ts; this file runs it.
// Every claim the design rests on — that a repeated range converges, that
// merge_key= replaces a restated row while a range replace duplicates it, that
// the two-statement form is atomic — is a claim about a database's behavior, and
// the only way to hold it is to execute against one.
//
// Executed on DuckDB while rendering the POSTGRES spelling, which DuckDB accepts
// verbatim (double-quoted identifiers, `BEGIN`/`COMMIT`,
// `MERGE INTO … WHEN MATCHED`). So DuckDB stands in here for the transactional
// DML of a dialect whose engine these tests do not run: it makes the semantics
// checkable in a unit test, and it is not a substitute for running the real
// dialects (see the Postgres integration path in the docs).
//
// DuckDB's OWN dialect is a target in its own right — it is what a `storage=`
// destination's DML is issued in — so the range-replace semantics run in both
// spellings. What the storage engine adds beyond the SQL (the driver's row
// limit, session recovery after a failed script) is in
// incremental_storage_engine.spec.ts. Snowflake's range replace
// (a Snowflake Scripting block) has no local stand-in at all: its text is pinned
// in incremental_apply.spec.ts and its semantics are provable only against a
// real Snowflake account.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { beforeAll, describe, expect, it } from "bun:test";
import {
   applyDeltaScript,
   deltaSelect,
   deltaStatements,
   isMergeKeyGuardFailure,
   isMergeKeyNullFailure,
   MERGE_KEY_GUARD_MESSAGE,
   MERGE_KEY_NULL_MESSAGE,
   planIncrementalStep,
   probeRepeatedKeyInRange,
   warehouseDeltaTarget,
} from "./materialization/run/incremental_apply";

let duckdb: DuckDBConnection;
// One `:memory:` database is shared by every connection in a process (see
// duckdb_instance_isolation.spec.ts), so each test takes a fresh table name
// rather than a fresh database.
let table = 0;

beforeAll(() => {
   duckdb = new DuckDBConnection("duckdb", ":memory:");
});

/** Everything goes through the same runner the build path uses. */
const runner = (sql: string) => duckdb.runSQL(sql);

const COLUMNS = ["order_id", "order_date", "revenue"];

/** `(id, 'YYYY-MM-DD', revenue)` rows as a VALUES-backed SELECT. */
function rowsSQL(rows: [number, string, number][]): string {
   return rows
      .map(
         ([id, date, revenue]) =>
            `SELECT ${id} AS "order_id", DATE '${date}' AS "order_date", ${revenue} AS "revenue"`,
      )
      .join(" UNION ALL ");
}

async function seed(rows: [number, string, number][]): Promise<string> {
   const name = `daily_${table++}`;
   await duckdb.runSQL(`CREATE TABLE "${name}" AS ${rowsSQL(rows)}`);
   return name;
}

async function contents(name: string): Promise<string[]> {
   const result = await duckdb.runSQL(
      `SELECT "order_id", strftime("order_date", '%Y-%m-%d') AS d, "revenue"
       FROM "${name}" ORDER BY "order_id", d, "revenue"`,
   );
   return result.rows.map((r) => {
      const row = r as Record<string, unknown>;
      return `${row.order_id}|${row.d}|${row.revenue}`;
   });
}

/** Apply a delta of `rows` over the range from `start` through `end`. */
async function applyDelta(params: {
   table: string;
   rows: [number, string, number][];
   mergeKeys: string[];
   start: string;
   end: string;
   dialect?: string;
}): Promise<void> {
   const dialect = params.dialect ?? "postgres";
   const statements = deltaStatements({
      dialect,
      quotedTablePath: `"${params.table}"`,
      deltaSQL: rowsSQL(params.rows),
      columns: COLUMNS,
      mergeKeys: params.mergeKeys,
      watermarkName: "order_date",
      start: { malloyType: "date", value: params.start },
      end: { malloyType: "date", value: params.end },
   });
   await applyDeltaScript(runner, dialect, statements);
}

describe.each(["postgres", "duckdb"])(
   "range replace (no merge_key=), %s spelling",
   (dialect) => {
      it("replaces exactly the closed range and leaves the rest alone", async () => {
         const name = await seed([
            [1, "2024-05-31", 10],
            [2, "2024-06-01", 20],
            [5, "2024-07-01", 50],
            [4, "2024-07-02", 40],
         ]);
         await applyDelta({
            table: name,
            rows: [
               [2, "2024-06-01", 25],
               [3, "2024-06-15", 30],
               [5, "2024-07-01", 55],
            ],
            mergeKeys: [],
            start: "2024-06-01",
            end: "2024-07-01",
            dialect,
         });
         expect(await contents(name)).toEqual([
            "1|2024-05-31|10", // below the range: untouched
            "2|2024-06-01|25", // the included start: recomputed, not duplicated
            "3|2024-06-15|30", // new
            "4|2024-07-02|40", // past the range: untouched
            "5|2024-07-01|55", // the included end: recomputed, not duplicated
         ]);
      });

      it("converges when the SAME range is applied twice", async () => {
         // The retry-safety property: a crash between the DML and the ledger
         // advance costs a repeat, not a corruption.
         const name = await seed([[1, "2024-06-15", 10]]);
         const delta = {
            table: name,
            rows: [[1, "2024-06-15", 99]] as [number, string, number][],
            mergeKeys: [],
            start: "2024-06-01",
            end: "2024-07-01",
            dialect,
         };
         await applyDelta(delta);
         const once = await contents(name);
         await applyDelta(delta);
         expect(await contents(name)).toEqual(once);
         expect(once).toEqual(["1|2024-06-15|99"]);
      });

      it("DUPLICATES a row restated with an advanced watermark", async () => {
         // The documented weakness of range replace, and the reason the load-time
         // advisory tells an author to declare merge_key= when rows are restated:
         // the older copy sits BELOW the new range, so nothing deletes it.
         const name = await seed([[1, "2024-06-01", 10]]);
         await applyDelta({
            table: name,
            rows: [[1, "2024-07-15", 10]],
            mergeKeys: [],
            start: "2024-07-01",
            end: "2024-08-01",
            dialect,
         });
         expect(await contents(name)).toEqual([
            "1|2024-06-01|10",
            "1|2024-07-15|10",
         ]);
      });

      it("is atomic: a failed insert leaves the deleted range in place", async () => {
         // The claim the dialect allowlist exists to guarantee. Without the
         // transaction the DELETE would autocommit on its own and the range would
         // be empty in a table that is already serving.
         const name = await seed([[1, "2024-06-01", 10]]);
         const statements = deltaStatements({
            dialect,
            quotedTablePath: `"${name}"`,
            deltaSQL: `SELECT 1 AS "order_id", DATE '2024-06-02' AS "order_date", 'not a number' AS "revenue"`,
            columns: COLUMNS,
            mergeKeys: [],
            watermarkName: "order_date",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
         });
         await expect(
            applyDeltaScript(runner, dialect, statements),
         ).rejects.toThrow();
         expect(await contents(name)).toEqual(["1|2024-06-01|10"]);
      });
   },
);

describe("merge (merge_key= declared)", () => {
   it("replaces a row restated with an advanced watermark, in place", async () => {
      // Exactly the case range replace duplicates above: identity is
      // independent of the watermark, so the older copy is MATCHED and updated.
      const name = await seed([[1, "2024-06-01", 10]]);
      await applyDelta({
         table: name,
         rows: [[1, "2024-07-15", 10]],
         mergeKeys: ["order_id"],
         start: "2024-07-01",
         end: "2024-08-01",
      });
      expect(await contents(name)).toEqual(["1|2024-07-15|10"]);
   });

   it("inserts what it does not match, and converges on a repeat", async () => {
      const name = await seed([[1, "2024-06-01", 10]]);
      const delta = {
         table: name,
         rows: [
            [1, "2024-06-01", 11],
            [2, "2024-06-02", 22],
         ] as [number, string, number][],
         mergeKeys: ["order_id"],
         start: "2024-06-01",
         end: "2024-07-01",
      };
      await applyDelta(delta);
      const once = await contents(name);
      await applyDelta(delta);
      expect(await contents(name)).toEqual(once);
      expect(once).toEqual(["1|2024-06-01|11", "2|2024-06-02|22"]);
   });

   it("fails a delta whose merge key is NULL, and leaves the table as it was", async () => {
      // A NULL key has no identity: no merge can say which stored row it
      // replaces, so the guard fails the delta before anything is written.
      const name = `nulls_${table++}`;
      await duckdb.runSQL(
         `CREATE TABLE "${name}" AS SELECT 1 AS "order_id",
             DATE '2024-06-01' AS "order_date", 10 AS "revenue"`,
      );
      const statements = deltaStatements({
         dialect: "postgres",
         quotedTablePath: `"${name}"`,
         deltaSQL: `SELECT CAST(NULL AS INTEGER) AS "order_id", DATE '2024-06-02' AS "order_date", 20 AS "revenue"`,
         columns: COLUMNS,
         mergeKeys: ["order_id"],
         watermarkName: "order_date",
         start: { malloyType: "date", value: "2024-06-01" },
         end: { malloyType: "date", value: "2024-07-01" },
      });
      await expect(
         applyDeltaScript(runner, "postgres", statements),
      ).rejects.toThrow(MERGE_KEY_NULL_MESSAGE);
      expect(await contents(name)).toEqual(["1|2024-06-01|10"]);
   });

   it("leaves a row outside the delta untouched, whatever its watermark", async () => {
      // A merge is bounded by what the delta CONTAINS, not by a range predicate:
      // nothing deletes, so a row the delta does not mention cannot be lost.
      const name = await seed([
         [1, "2020-01-01", 1],
         [2, "2024-06-01", 2],
      ]);
      await applyDelta({
         table: name,
         rows: [[2, "2024-06-01", 22]],
         mergeKeys: ["order_id"],
         start: "2024-06-01",
         end: "2024-07-01",
      });
      expect(await contents(name)).toEqual([
         "1|2020-01-01|1",
         "2|2024-06-01|22",
      ]);
   });
});

describe.each(["postgres", "duckdb"])(
   "merge of a delta that repeats a merge key, %s spelling",
   (dialect) => {
      /** The merge's error, or undefined when it committed. */
      async function failure(
         name: string,
         rows: [number | null, string, number][],
      ): Promise<unknown> {
         const statements = deltaStatements({
            dialect,
            quotedTablePath: `"${name}"`,
            deltaSQL: rows
               .map(
                  ([id, date, revenue]) =>
                     `SELECT CAST(${id ?? "NULL"} AS INTEGER) AS "order_id", ` +
                     `DATE '${date}' AS "order_date", ${revenue} AS "revenue"`,
               )
               .join(" UNION ALL "),
            columns: COLUMNS,
            mergeKeys: ["order_id"],
            watermarkName: "order_date",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
         });
         try {
            await applyDeltaScript(runner, dialect, statements);
            return undefined;
         } catch (err) {
            return err;
         }
      }

      // Each case leaves the table as it was: the delta is rolled back, and
      // the source is rebuilt in full (incremental_reasons.spec.ts), where a
      // merge would have stored one of the two rows, or both.
      it.each([
         [
            "a stored key, at two watermarks",
            [
               [1, "2024-06-02", 11],
               [1, "2024-06-03", 12],
            ],
         ],
         [
            "a new key, at two watermarks",
            [
               [2, "2024-06-02", 21],
               [2, "2024-06-03", 22],
            ],
         ],
         [
            "a key at one watermark twice (a tie)",
            [
               [1, "2024-06-02", 11],
               [1, "2024-06-02", 12],
            ],
         ],
      ] as [string, [number | null, string, number][]][])(
         "fails on %s, and leaves the table as it was",
         async (_label, rows) => {
            const name = await seed([[1, "2024-06-01", 10]]);
            const err = await failure(name, rows);
            expect(isMergeKeyGuardFailure(err)).toBe(true);
            expect(await contents(name)).toEqual(["1|2024-06-01|10"]);
         },
      );

      it.each([
         [
            "a NULL key twice",
            [
               [null, "2024-06-02", 31],
               [null, "2024-06-03", 32],
            ],
         ],
         [
            "a NULL key beside a non-NULL one",
            [
               [null, "2024-06-02", 31],
               [1, "2024-06-03", 12],
            ],
         ],
      ] as [string, [number | null, string, number][]][])(
         "fails the NULL key in %s, and leaves the table as it was",
         async (_label, rows) => {
            const name = await seed([[1, "2024-06-01", 10]]);
            const err = await failure(name, rows);
            expect(isMergeKeyNullFailure(err)).toBe(true);
            expect(await contents(name)).toEqual(["1|2024-06-01|10"]);
         },
      );
   },
);

describe("a DuckDB table whose source column was widened after the build", () => {
   // DuckDB (and MotherDuck) reads the delta's types with DESCRIBE, which
   // runs nothing. A FLOAT column given a DOUBLE rounds it with no error.
   async function plan(storedAmt: string, sourceAmt: string) {
      const name = `widened_${table++}`;
      await duckdb.runSQL(
         `CREATE TABLE "${name}" AS SELECT 1 AS "order_id", ` +
            `DATE '2024-06-01' AS "order_date", CAST(1.5 AS ${storedAmt}) AS "revenue"`,
      );
      const lineage = {
         physicalTableName: `memory.main.${name}`,
         connectionName: "duckdb",
         sourceEntityId: "sid",
         watermarkName: "order_date",
         watermarkType: "date",
         mergeKeys: [] as string[],
         scopeColumns: [] as string[],
         strategy: "range_replace" as const,
      };
      return planIncrementalStep({
         target: warehouseDeltaTarget({
            dialect: "duckdb",
            runner: (sql) => duckdb.runSQL(sql),
            quotedTablePath: `"${name}"`,
            lineage,
            sourceSQL:
               `SELECT 2 AS "order_id", DATE '2024-06-15' AS "order_date", ` +
               `CAST(0.123456789 AS ${sourceAmt}) AS "revenue"`,
         }),
         lineage,
         ledgerEntry: {
            sourceEntityId: "sid",
            coveredThroughValue: "2024-06-01",
            coveredThroughType: "date",
            watermarkDimension: "order_date",
            mergeKeyDimensions: [],
            derivedStrategy: "range_replace",
            physicalTableName: lineage.physicalTableName,
            connectionName: "duckdb",
            storageDestinationName: undefined,
         } as never,
         forceRefresh: false,
         now: new Date("2024-07-01T00:00:00Z"),
         columns: COLUMNS,
      });
   }

   it("rebuilds a FLOAT column the source now gives as DOUBLE", async () => {
      const step = await plan("FLOAT", "DOUBLE");
      expect(step).toMatchObject({
         mode: "seed",
         reasonCode: "shape_mismatch",
      });
      if (step.mode !== "seed") return;
      expect(step.reason).toContain('"revenue" (FLOAT → DOUBLE)');
   });

   it("still deltas when the type did not move", async () => {
      expect((await plan("DOUBLE", "DOUBLE")).mode).toBe("delta");
   });
});

describe.each(["snowflake", "duckdb"])(
   "the after-merge repeated-key probe, %s spelling",
   (dialect) => {
      // What Snowflake's unguarded merge can leave: a new key the delta read
      // twice, inserted twice. The probe reads only keys the delta's range
      // wrote, off the table.
      const probe = (name: string) =>
         probeRepeatedKeyInRange({
            runner,
            dialect,
            quotedTablePath: `"${name}"`,
            matchNames: ["order_id"],
            watermark: "order_date",
            start: { malloyType: "date", value: "2024-06-01" },
            end: { malloyType: "date", value: "2024-07-01" },
         });

      it.each([
         [
            "a new key inserted twice in the range",
            [
               [1, "2024-05-01", 1],
               [2, "2024-06-02", 2],
               [2, "2024-06-03", 3],
            ],
            true,
         ],
         [
            "a NULL key twice in the range",
            [
               [null, "2024-06-02", 2],
               [null, "2024-06-03", 3],
            ],
            true,
         ],
         [
            "a key once in the range and once below it",
            [
               [1, "2024-05-01", 1],
               [1, "2024-06-02", 2],
            ],
            true,
         ],
         [
            "a repeat only below the range, which no delta touched",
            [
               [1, "2024-05-01", 1],
               [1, "2024-05-02", 2],
               [2, "2024-06-02", 3],
            ],
            false,
         ],
         [
            "each key once",
            [
               [1, "2024-05-01", 1],
               [2, "2024-06-02", 2],
            ],
            false,
         ],
      ] as [string, [number | null, string, number][], boolean][])(
         "finds %s: %p",
         async (_label, rows, repeated) => {
            const name = `probe_${table++}`;
            await duckdb.runSQL(
               `CREATE TABLE "${name}" AS ` +
                  rows
                     .map(
                        ([id, date, revenue]) =>
                           `SELECT CAST(${id ?? "NULL"} AS INTEGER) AS "order_id", ` +
                           `DATE '${date}' AS "order_date", ${revenue} AS "revenue"`,
                     )
                     .join(" UNION ALL "),
            );
            expect(await probe(name)).toEqual({ repeated });
         },
      );
   },
);

describe("a NULL watermark after a refresh", () => {
   /**
    * Seed `stored` as a full copy of `live` (NULL rows included), apply
    * `change` to the source, refresh through deltaSelect as the build does,
    * and return both tables' rows.
    */
   async function refreshed(
      mergeKeys: string[],
      change: (live: string) => Promise<void>,
   ) {
      const live = `live_${table++}`;
      await duckdb.runSQL(
         `CREATE TABLE "${live}" AS ${rowsSQL([[1, "2024-06-01", 10]])}`,
      );
      await duckdb.runSQL(
         `INSERT INTO "${live}" VALUES (2, NULL, 20), (3, NULL, 30), (4, DATE '2024-06-02', 40)`,
      );
      const stored = `stored_${table++}`;
      await duckdb.runSQL(
         `CREATE TABLE "${stored}" AS SELECT * FROM "${live}"`,
      );
      await change(live);
      const start = { malloyType: "date" as const, value: "2024-07-01" };
      const end = { malloyType: "date" as const, value: "2024-08-01" };
      await applyDeltaScript(
         runner,
         "duckdb",
         deltaStatements({
            dialect: "duckdb",
            quotedTablePath: `"${stored}"`,
            deltaSQL: deltaSelect({
               dialect: "duckdb",
               sourceSQL: `SELECT * FROM "${live}"`,
               watermarkName: "order_date",
               start,
               end,
            }),
            columns: COLUMNS,
            mergeKeys,
            watermarkName: "order_date",
            start,
            end,
         }),
      );
      const rowsOf = async (name: string) =>
         (
            await duckdb.runSQL(
               `SELECT "order_id", CAST("order_date" AS VARCHAR) AS d, "revenue" FROM "${name}" ORDER BY "order_id"`,
            )
         ).rows;
      return { stored: await rowsOf(stored), live: await rowsOf(live) };
   }
   const ids = (rows: unknown[]) =>
      rows.map((r) => (r as { order_id: number }).order_id);

   it("range replace: a new NULL row arrives and one the source dropped leaves", async () => {
      const { stored, live } = await refreshed([], async (t) => {
         await duckdb.runSQL(`INSERT INTO "${t}" VALUES (5, NULL, 50)`);
         await duckdb.runSQL(`DELETE FROM "${t}" WHERE "order_id" = 3`);
         await duckdb.runSQL(
            `UPDATE "${t}" SET "revenue" = 21 WHERE "order_id" = 2`,
         );
      });
      expect(stored).toEqual(live);
      expect(ids(stored)).toEqual([1, 2, 4, 5]);
   });

   // Range replace assumes an incremental source's rows do not change after
   // their watermark: it reads and deletes only its range and the NULL rows,
   // so a row whose watermark moves out of the range it was stored under
   // keeps its old copy beside the new one. merge_key= is for such sources.
   it.each([
      ["becomes NULL", "NULL"],
      ["moves to a later date the delta reads", "DATE '2024-07-15'"],
   ])(
      "range replace: a row whose watermark %s keeps its old copy",
      async (_label, moved) => {
         const { stored, live } = await refreshed([], async (t) => {
            await duckdb.runSQL(
               `UPDATE "${t}" SET "order_date" = ${moved}, "revenue" = 41 WHERE "order_id" = 4`,
            );
         });
         expect(ids(live)).toEqual([1, 2, 3, 4]);
         const fours = stored.filter(
            (r) => (r as { order_id: number }).order_id === 4,
         );
         expect(
            fours.map((r) => (r as { revenue: number }).revenue).sort(),
         ).toEqual([40, 41]);
         expect(stored).not.toEqual(live);
      },
   );

   it("merge: a key two NULL-watermark rows share fails every refresh", async () => {
      // Every delta reads the NULL-watermark rows, whatever its range, so a
      // merge_key= they repeat is repeated in every delta: the guard fails
      // each refresh, not only one whose range holds both rows.
      const live = `live_${table++}`;
      await duckdb.runSQL(
         `CREATE TABLE "${live}" AS ${rowsSQL([[1, "2024-06-01", 10]])}`,
      );
      await duckdb.runSQL(
         `INSERT INTO "${live}" VALUES (6, NULL, 60), (6, NULL, 61)`,
      );
      const stored = `stored_${table++}`;
      await duckdb.runSQL(
         `CREATE TABLE "${stored}" AS SELECT * FROM "${live}"`,
      );
      for (const [from, to] of [
         ["2024-07-01", "2024-08-01"],
         ["2024-08-01", "2024-09-01"],
      ]) {
         const start = { malloyType: "date" as const, value: from };
         const end = { malloyType: "date" as const, value: to };
         let err: unknown;
         try {
            await applyDeltaScript(
               runner,
               "duckdb",
               deltaStatements({
                  dialect: "duckdb",
                  quotedTablePath: `"${stored}"`,
                  deltaSQL: deltaSelect({
                     dialect: "duckdb",
                     sourceSQL: `SELECT * FROM "${live}"`,
                     watermarkName: "order_date",
                     start,
                     end,
                  }),
                  columns: COLUMNS,
                  mergeKeys: ["order_id"],
                  watermarkName: "order_date",
                  start,
                  end,
               }),
            );
         } catch (e) {
            err = e;
         }
         expect(isMergeKeyGuardFailure(err)).toBe(true);
         expect(String((err as Error).message)).toContain(
            MERGE_KEY_GUARD_MESSAGE,
         );
      }
   });

   it("merge: a new NULL row arrives and one whose watermark became NULL is updated", async () => {
      const { stored, live } = await refreshed(["order_id"], async (t) => {
         await duckdb.runSQL(`INSERT INTO "${t}" VALUES (5, NULL, 50)`);
         await duckdb.runSQL(
            `UPDATE "${t}" SET "order_date" = NULL, "revenue" = 41 WHERE "order_id" = 4`,
         );
      });
      expect(stored).toEqual(live);
      expect(ids(stored)).toEqual([1, 2, 3, 4, 5]);
   });
});
