// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB origin's exact read, on real DuckDB: a `TIMESTAMP_NS` column, at
 * the top or inside a list, a fixed array or a struct, is read to the
 * microsecond, and a value with a digit past one is caught by its check
 * column as `extract-precision-lost`, with a cast to offer only at the top.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { lost } from "../../../test_helpers/conformance/dialect_origin_read";
import type { PlannedExtract } from "../domain/extract_generation";
import { describeExtractColumns } from "../../extracts/describe_extract";
import { duckdbOriginRead } from "./duckdb_origin_read";

const SQL = `SELECT id, tsn, tsns, rec, ts FROM t`;

const planned: PlannedExtract = {
   sourceEntityId: "q__x0123456789abcdef",
   sourceID: "q@a.malloy",
   target: "credible.q",
   connection: "credible",
   table: "q",
   address: "q__x0123456789abcdef",
   queryName: "q",
   modelPath: "a.malloy",
   line: 3,
   originConnection: "duck",
   originDialect: "duckdb",
   sql: SQL,
   columns: [],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
};

describe("a DuckDB origin's exact read", () => {
   let duck: DuckDBConnection;
   let dir: string;

   beforeAll(async () => {
      // A file of its own: in-memory instances are shared in a process.
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "duckdb-origin-read-"));
      duck = new DuckDBConnection("duck", path.join(dir, "origin.duckdb"));
      await duck.runSQL(`CREATE TABLE t (
         id INTEGER, tsn TIMESTAMP_NS, tsns TIMESTAMP_NS[],
         rec STRUCT("when" TIMESTAMP_NS, n INTEGER), ts TIMESTAMP)`);
      await duck.runSQL(`INSERT INTO t VALUES
         (1, '2026-01-02 03:04:05.123456', ['2026-01-02 03:04:05.1'], {'when': '2026-01-02 03:04:05.000001', 'n': 1}, '2026-01-02 03:04:05.123456'),
         (2, NULL, [], NULL, NULL)`);
   });

   afterAll(async () => {
      await duck.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   async function readOf() {
      const described = await describeExtractColumns(
         duck,
         { sql: SQL, columns: [] },
         { exactCompare: [] },
      );
      return duckdbOriginRead(planned, described.columns);
   }

   async function rows(sql: string) {
      return (await duck.runSQL(sql, { rowLimit: 100 })).rows;
   }

   /** Each check's least value and its witness on a flagged row, as a build reads them. */
   async function verdictRow(
      read: ReturnType<typeof duckdbOriginRead>,
      sql: string,
   ) {
      const [row] = await rows(
         `SELECT ${read.checks
            .flatMap((c) => [
               `min("${c}") AS "${c}"`,
               `min("${read.witnesses![c]}") FILTER (WHERE "${c}" = 0) AS "${read.witnesses![c]}"`,
            ])
            .join(", ")} FROM (${read.wrap(sql)})`,
      );
      return row;
   }

   it("describes a TIMESTAMP_NS as the TIMESTAMP the copy stores, everywhere it appears", async () => {
      const described = await describeExtractColumns(
         duck,
         { sql: SQL, columns: [] },
         { exactCompare: [] },
      );
      expect(
         Object.fromEntries(
            described.columns.map((c) => [
               c.name,
               [c.originType, c.duckdbType],
            ]),
         ),
      ).toEqual({
         id: ["INTEGER", "INTEGER"],
         tsn: ["TIMESTAMP_NS", "TIMESTAMP"],
         tsns: ["TIMESTAMP_NS[]", "TIMESTAMP[]"],
         rec: [
            'STRUCT("when" TIMESTAMP_NS, n INTEGER)',
            'STRUCT("when" TIMESTAMP, "n" INTEGER)',
         ],
         ts: ["TIMESTAMP", "TIMESTAMP"],
      });
   });

   it("cuts a TIMESTAMPTZ_NS to the microsecond as DuckDB 1.5.5's Parquet reader did, and fails an infinite one", async () => {
      const zoned = `SELECT '2023-11-14 22:13:20.123456999+00'::TIMESTAMPTZ_NS AS t, ['1969-12-31 23:59:59.999998999+00'::TIMESTAMPTZ_NS] AS l`;
      const { columns, findings } = await describeExtractColumns(
         duck,
         { sql: zoned, columns: [] },
         { exactCompare: [] },
      );
      expect(findings).toEqual([]);
      expect(columns.map((c) => c.duckdbType)).toEqual([
         "TIMESTAMP WITH TIME ZONE",
         "TIMESTAMP WITH TIME ZONE[]",
      ]);
      const read = duckdbOriginRead(planned, columns);
      expect(
         await rows(
            `SELECT epoch_us(t)::VARCHAR AS t, epoch_us(l[1])::VARCHAR AS l FROM (${read.wrap(zoned)})`,
         ),
      ).toEqual([{ t: "1700000000123456", l: "-1" }]);
      expect(read.findings(await verdictRow(read, zoned))).toEqual([]);
      const infinite =
         "SELECT 'infinity'::TIMESTAMPTZ_NS AS t, []::TIMESTAMPTZ_NS[] AS l";
      expect(
         read
            .findings(await verdictRow(read, infinite))
            .map((f) => f.location.column),
      ).toEqual(["t"]);
   });

   it("passes values held to the microsecond, read as the stored types", async () => {
      const read = await readOf();
      // A TIMESTAMP_NS digit check per column, an infinity check per
      // timestamp column.
      expect(read.checks).toHaveLength(7);
      const got = await rows(
         `SELECT typeof(tsn) AS t1, typeof(tsns) AS t2, typeof(rec) AS t4, ${read.checks.map((c) => `"${c}"`).join(", ")} FROM (${read.wrap(SQL)}) ORDER BY id`,
      );
      expect(got[0]).toMatchObject({
         t1: "TIMESTAMP",
         t2: "TIMESTAMP[]",
         t4: 'STRUCT("when" TIMESTAMP, n INTEGER)',
      });
      for (const row of got) {
         for (const c of read.checks) expect(Number(row[c])).toBe(1);
      }
      expect(read.findings(await verdictRow(read, SQL))).toEqual([]);
   });

   it("catches a digit past the microsecond at the top, in a list and in a struct", async () => {
      await duck.runSQL(`INSERT INTO t VALUES
         (3, '2026-01-02 03:04:05.123456789', ['2026-01-02 03:04:05', '2026-01-02 03:04:05.0000001'],
          {'when': '2026-01-02 03:04:05.0000009', 'n': 3}, NULL)`);
      try {
         const read = await readOf();
         const findings = read.findings(await verdictRow(read, SQL));
         expect(findings.map((f) => f.location.column)).toEqual([
            "tsn",
            "tsns",
            "rec",
         ]);
         expect(findings[0]).toEqual(
            lost(planned, {
               column: "tsn",
               message:
                  "q.tsn holds 2026-01-02 03:04:05.123456789 on duck, a TIMESTAMP_NS with a digit past the microsecond; the extract stores timestamps to the microsecond",
               why: "an extract must hold every value exactly, and its timestamps hold microseconds",
               cast: {
                  expression: "tsn::timestamp",
                  note: "truncates to the microsecond at the origin",
               },
            }),
         );
         // A member inside a list or a struct has no cast to offer.
         expect(findings.slice(1).map((f) => f.fix)).toEqual([[], []]);
         expect(findings[2].message).toContain(
            'q.rec holds {"when":"2026-01-02 03:04:05.0000009","n":3} on duck, a STRUCT("when" TIMESTAMP_NS, n INTEGER)',
         );
      } finally {
         await duck.runSQL("DELETE FROM t WHERE id = 3");
      }
   });

   it("reads an origin with nothing narrowed, or no describe, as its SQL", async () => {
      const plain = duckdbOriginRead(planned);
      expect([plain.wrap(SQL), plain.checks]).toEqual([SQL, []]);
      const described = await describeExtractColumns(
         duck,
         { sql: "SELECT id FROM t", columns: [] },
         { exactCompare: [] },
      );
      const none = duckdbOriginRead(
         { ...planned, sql: "SELECT id FROM t" },
         described.columns,
      );
      expect([none.wrap("SELECT id FROM t"), none.checks]).toEqual([
         "SELECT id FROM t",
         [],
      ]);
   });
   describe("a HUGEINT or UHUGEINT, stored as BIGINT", () => {
      const MAX = "9223372036854775807";
      const MIN = "-9223372036854775808";
      const OVER = "9223372036854775808";
      const NINES = "99999999999999999999999999999999999999";
      const hugeSql = "SELECT id, h, u, hs FROM huge";

      beforeAll(async () => {
         await duck.runSQL(
            "CREATE TABLE huge (id INTEGER, h HUGEINT, u UHUGEINT, hs HUGEINT[])",
         );
      });

      async function verdict(values: string) {
         await duck.runSQL("DELETE FROM huge");
         await duck.runSQL(`INSERT INTO huge VALUES ${values}`);
         const described = await describeExtractColumns(
            duck,
            { sql: hugeSql, columns: [] },
            { exactCompare: [] },
         );
         const read = duckdbOriginRead(
            { ...planned, sql: hugeSql },
            described.columns,
         );
         const sql = read.wrap(hugeSql);
         return {
            types: described.columns.map((c) => c.duckdbType),
            findings: read.findings(await verdictRow(read, hugeSql)),
            stored: await rows(
               `SELECT CAST(h AS VARCHAR) AS h, CAST(u AS VARCHAR) AS u, typeof(h) AS th, typeof(u) AS tu FROM (${sql}) ORDER BY id`,
            ),
         };
      }

      it("holds 2^53+1 and BIGINT's own range, signed and unsigned, as BIGINT", async () => {
         const got = await verdict(
            `(1, 9007199254740993, 9007199254740993, [9007199254740993]), (2, ${MAX}, ${MAX}, [${MIN}]), (3, ${MIN}, 0, [])`,
         );
         expect(got.types).toEqual(["INTEGER", "BIGINT", "BIGINT", "BIGINT[]"]);
         expect(got.findings).toEqual([]);
         expect(got.stored).toEqual([
            {
               h: "9007199254740993",
               u: "9007199254740993",
               th: "BIGINT",
               tu: "BIGINT",
            },
            { h: MAX, u: MAX, th: "BIGINT", tu: "BIGINT" },
            { h: MIN, u: "0", th: "BIGINT", tu: "BIGINT" },
         ]);
      });

      it("refuses 2^63 and 10^38-1, signed, negative and unsigned, and in a list, as extract-precision-lost", async () => {
         for (const [values, column, shown] of [
            [`(1, ${OVER}, 0, [])`, "h", OVER],
            [`(1, ${NINES}, 0, [])`, "h", NINES],
            [`(1, -${OVER}1, 0, [])`, "h", `-${OVER}1`],
            [`(1, 0, ${OVER}, [])`, "u", OVER],
            [`(1, 0, ${NINES}, [])`, "u", NINES],
            [`(1, 0, 0, [1, ${OVER}])`, "hs", `[1,${OVER}]`],
         ] as const) {
            const { findings } = await verdict(values);
            expect(findings).toHaveLength(1);
            expect(findings[0]).toMatchObject({
               code: "extract-precision-lost",
               location: { column },
               message: `q.${column} holds ${shown} on duck, a ${column === "u" ? "UHUGEINT" : column === "hs" ? "HUGEINT[]" : "HUGEINT"} past the signed 64-bit range; the extract stores it as a BIGINT`,
               why: "an extract must hold every value exactly, and a BIGINT holds the signed 64-bit range",
               fix: [],
            });
         }
      });
   });

   it("refuses an infinite date or timestamp, at the top and in a list, which a build cannot stage", async () => {
      const sql = "SELECT d, ts, ds FROM inf";
      await duck.runSQL("CREATE TABLE inf (d DATE, ts TIMESTAMP, ds DATE[])");
      try {
         await duck.runSQL(
            "INSERT INTO inf VALUES ('2026-01-01', '2026-01-01', ['2026-01-01'])",
         );
         const describedOf = async () =>
            (
               await describeExtractColumns(
                  duck,
                  { sql, columns: [] },
                  { exactCompare: [] },
               )
            ).columns;
         const clean = duckdbOriginRead(
            { ...planned, sql },
            await describedOf(),
         );
         expect(clean.findings(await verdictRow(clean, sql))).toEqual([]);
         await duck.runSQL(
            "INSERT INTO inf VALUES ('infinity', '-infinity', ['2026-01-01', '-infinity'])",
         );
         const read = duckdbOriginRead(
            { ...planned, sql },
            await describedOf(),
         );
         const findings = read.findings(await verdictRow(read, sql));
         expect(findings.map((f) => [f.location.column, f.message])).toEqual([
            [
               "d",
               "q.d holds infinity on duck, a DATE that is infinite; the extract stores finite dates and timestamps",
            ],
            [
               "ts",
               "q.ts holds -infinity on duck, a TIMESTAMP that is infinite; the extract stores finite dates and timestamps",
            ],
            [
               "ds",
               'q.ds holds ["2026-01-01","-infinity"] on duck, a DATE[] that is infinite; the extract stores finite dates and timestamps',
            ],
         ]);
      } finally {
         await duck.runSQL("DROP TABLE inf");
      }
   });

   it("pins DuckLake writing a HUGEINT to Parquet as a double: why no extract column is one", async () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "ducklake-hugeint-"));
      const lake = new DuckDBConnection("lake", path.join(dir, "lake.duckdb"));
      try {
         await lake.runSQL("INSTALL ducklake; LOAD ducklake;");
         await lake.runSQL(
            `ATTACH 'ducklake:${path.join(dir, "cat.ducklake")}' AS l (DATA_PATH '${path.join(dir, "data")}/', DATA_INLINING_ROW_LIMIT 0)`,
         );
         await lake.runSQL(
            "CREATE TABLE l.main.h AS SELECT 9007199254740993::HUGEINT AS h, 9007199254740993::UHUGEINT AS u, 9007199254740993::DECIMAL(38,0) AS d",
         );
         // When DuckLake stores these exactly, this fails: HUGEINT can then
         // be kept as it is.
         expect(
            (
               await lake.runSQL(
                  "SELECT CAST(h AS VARCHAR) AS h, CAST(u AS VARCHAR) AS u, CAST(d AS VARCHAR) AS d FROM l.main.h",
               )
            ).rows,
         ).toEqual([
            {
               h: "9007199254740992",
               u: "9007199254740992",
               d: "9007199254740993",
            },
         ]);
      } finally {
         await lake.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
