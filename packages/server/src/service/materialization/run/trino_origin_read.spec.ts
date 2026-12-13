// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { stagedSelect, stageRows } from "../../extracts/staged_origin_read";
import type { PlannedExtract } from "../domain/extract_generation";
import { ExtractBuildFindingError } from "./extract_build_errors";
import { refuseOnFindings } from "./extract_origin_read";
import { trinoOriginRead } from "./trino_origin_read";

const planned = {
   queryName: "orders_extract",
   modelPath: "orders.malloy",
   line: 3,
   originConnection: "tr",
   sql: "SELECT * FROM tpch.tiny.orders",
   columns: [],
} as unknown as PlannedExtract;

const col = (name: string, originType: string) => ({
   name,
   originType,
   strings: [],
});

describe("the Trino staged read", () => {
   it("projects every column by name and type, moving a zoned timestamp to UTC at any depth", () => {
      const read = trinoOriginRead(planned, [
         col("id", "bigint"),
         col("at", "timestamp(3) with time zone"),
         col("ats", "array(timestamp(6) with time zone)"),
         col("r", "row(k varchar, at timestamp(3) with time zone)"),
         col("plain", "row(k varchar)"),
      ]);
      expect(read.checks).toEqual([]);
      expect(read.wrap(planned.sql)).toBe(
         'SELECT __o."id" AS "id", (__o."at" AT TIME ZONE \'UTC\') AS "at", ' +
            'transform(__o."ats", __e0 -> (__e0 AT TIME ZONE \'UTC\')) AS "ats", ' +
            // A row's shape is checked by the positional cast of the column
            // as it is (another field count fails), and its value rebuilt by
            // field name, never relabelled by position.
            'CASE WHEN CAST(__o."r" AS row("k" varchar, "at" timestamp(3) with time zone)) IS NULL THEN NULL ELSE CAST(CASE WHEN __o."r" IS NULL THEN NULL ELSE CAST(ROW(__o."r"."k", (__o."r"."at" AT TIME ZONE \'UTC\')) AS row("k" varchar, "at" timestamp(3) with time zone)) END AS row("k" varchar, "at" timestamp(3) with time zone)) END AS "r", ' +
            'CASE WHEN CAST(__o."plain" AS row("k" varchar)) IS NULL THEN NULL ELSE CAST(CASE WHEN __o."plain" IS NULL THEN NULL ELSE CAST(ROW(__o."plain"."k") AS row("k" varchar)) END AS row("k" varchar)) END AS "plain" FROM (\nSELECT * FROM tpch.tiny.orders\n) AS __o',
      );
   });

   it("adds a check per column that may hold a digit past the microsecond, and fails on its first value", () => {
      const read = trinoOriginRead(planned, [
         col("ts", "timestamp(9)"),
         col("tz", "timestamp(12) with time zone"),
         col("t", "time(9)"),
         col("ok", "timestamp(6)"),
         col("arr", "array(timestamp(9))"),
      ]);
      expect(read.checks).toEqual([
         "__publisher_sub_us_0",
         "__publisher_sub_us_1",
         "__publisher_sub_us_2",
         "__publisher_sub_us_3",
      ]);
      // Each check is an integer, 0 on a flagged row (the staged build
      // stores it as a BIGINT); its witness holds the value's text.
      expect(read.wrap(planned.sql)).toContain(
         'CASE WHEN __o."ts" <> CAST(__o."ts" AS timestamp(6)) THEN 0 ELSE 1 END AS "__publisher_sub_us_0"',
      );
      expect(read.wrap(planned.sql)).toContain(
         'CASE WHEN __o."ts" <> CAST(__o."ts" AS timestamp(6)) THEN CAST(__o."ts" AS varchar) END AS "__publisher_sub_us_value_0"',
      );
      expect(read.witnesses).toEqual({
         __publisher_sub_us_0: "__publisher_sub_us_value_0",
         __publisher_sub_us_1: "__publisher_sub_us_value_1",
         __publisher_sub_us_2: "__publisher_sub_us_value_2",
         __publisher_sub_us_3: "__publisher_sub_us_value_3",
      });
      expect(read.wrap(planned.sql)).toContain(
         'CAST(__o."tz" AS timestamp(6) with time zone)',
      );
      expect(read.wrap(planned.sql)).toContain('CAST(__o."t" AS time(6))');
      expect(read.wrap(planned.sql)).toContain(
         'any_match(__o."arr", __e0 -> __e0 <> CAST(__e0 AS timestamp(6)))',
      );
      expect(read.findings({})).toEqual([]);
      expect(read.findings({ __publisher_sub_us_0: 1n })).toEqual([]);
      expect(
         read.findings({
            __publisher_sub_us_0: 0n,
            __publisher_sub_us_value_0: "2020-01-01 00:00:00.123456789",
            __publisher_sub_us_1: 1,
            __publisher_sub_us_3: 0,
            __publisher_sub_us_value_3: "2020-01-01 00:00:00.000000001",
         }),
      ).toEqual([
         {
            code: "extract-precision-lost",
            severity: "error",
            location: {
               file: "orders.malloy",
               line: 3,
               queryName: "orders_extract",
               column: "ts",
            },
            message:
               "orders_extract.ts holds 2020-01-01 00:00:00.123456789 on tr, a timestamp(9) with a digit past the microsecond; the extract stores timestamps to the microsecond",
            why: "an extract must hold every value exactly, and its timestamps hold microseconds",
            fix: [
               {
                  requiresConfirmation: true,
                  note: "rounds to the microsecond at the origin",
                  edits: [
                     {
                        kind: "set_query_column",
                        queryName: "orders_extract",
                        column: "ts",
                        expression: 'ts::"timestamp(6)"',
                     },
                  ],
               },
            ],
         },
         expect.objectContaining({
            location: expect.objectContaining({ column: "arr" }),
            fix: [],
         }),
      ]);
   });

   it("writes a row's witness with one timestamp field without coalesce, which Trino refuses with one argument, and quotes a name in its fix", () => {
      const row = trinoOriginRead(planned, [
         col("r", "row(at timestamp(9), id bigint)"),
      ]);
      const sql = row.wrap(planned.sql);
      expect(sql).not.toContain("coalesce(");
      expect(sql).toContain(
         'CASE WHEN (__o."r"."at" <> CAST(__o."r"."at" AS timestamp(6))) THEN CASE WHEN __o."r"."at" <> CAST(__o."r"."at" AS timestamp(6)) THEN CAST(__o."r"."at" AS varchar) END END AS "__publisher_sub_us_value_0"',
      );
      const spaced = trinoOriginRead(planned, [
         col("event time", "timestamp(9)"),
      ]);
      expect(
         spaced.findings({
            __publisher_sub_us_0: 0,
            __publisher_sub_us_value_0: "2020-01-01 00:00:00.000000001",
         })[0].fix[0].edits[0],
      ).toMatchObject({ expression: '`event time`::"timestamp(6)"' });
   });

   it("names a check apart from any output column", () => {
      const read = trinoOriginRead(planned, [
         col("__publisher_sub_us_0", "timestamp(9)"),
      ]);
      expect(read.checks).toEqual(["___publisher_sub_us_0"]);
   });

   it("reads the SQL as it is when nothing was described", () => {
      expect(trinoOriginRead(planned).wrap(planned.sql)).toBe(planned.sql);
   });

   it("keeps the staged build's check contract: a flagged row, staged as the build stages it, fails extract-precision-lost naming its value", async () => {
      const read = trinoOriginRead(planned, [col("ts", "timestamp(9)")]);
      // The row the coordinator answers for a value past the microsecond.
      const row = {
         ts: "2026-01-06 00:00:00.123456",
         __publisher_sub_us_0: "0",
         __publisher_sub_us_value_0: "2026-01-06 00:00:00.123456789",
      };
      // As extract_staged_build.ts stages them: checks BIGINT, witnesses VARCHAR.
      const columns = [
         { name: "ts", type: "TIMESTAMP" },
         ...read.checks.map((name) => ({ name, type: "BIGINT" })),
         ...Object.values(read.witnesses ?? {}).map((name) => ({
            name,
            type: "VARCHAR",
         })),
      ];
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "trino-contract-"));
      const duck = new DuckDBConnection("dest", ":memory:");
      try {
         const file = path.join(dir, "rows.ndjson");
         async function* rows() {
            yield row;
         }
         expect(await stageRows(rows(), columns, file)).toBe(1);
         await duck.runSQL(
            `CREATE TABLE staged AS ${stagedSelect(file, columns)}`,
         );
         const thrown = await refuseOnFindings(duck, "staged", read).then(
            () => undefined,
            (e: unknown) => e,
         );
         expect(thrown).toBeInstanceOf(ExtractBuildFindingError);
         expect((thrown as ExtractBuildFindingError).finding).toMatchObject({
            code: "extract-precision-lost",
            message: expect.stringContaining(
               "orders_extract.ts holds 2026-01-06 00:00:00.123456789 on tr",
            ),
         });
      } finally {
         await duck.close();
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});
