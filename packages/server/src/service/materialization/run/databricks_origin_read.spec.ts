// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The Databricks exact read: the SQL that writes every value the driver
 * hands over inexactly as its text.
 */

import { describe, expect, it } from "bun:test";
import type { PlannedExtract } from "../domain/extract_generation";
import {
   databricksExactSelect,
   databricksOriginRead,
} from "./databricks_origin_read";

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
   originConnection: "dbx",
   originDialect: "databricks",
   sql: "SELECT 1",
   columns: [],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: [],
};

const described = (name: string, originType: string) => ({
   name,
   originType,
   strings: [],
});

describe("the Databricks exact read", () => {
   it("writes every value the driver hands over inexactly as its text, under its own name", () => {
      expect(
         databricksExactSelect("SELECT * FROM main.s.t -- note", [
            { name: "id", originType: "int" },
            { name: "big", originType: "bigint" },
            { name: "amount", originType: "decimal(38,10)" },
            { name: "ratio", originType: "double" },
            { name: "f", originType: "float" },
            { name: "day", originType: "date" },
            { name: "at", originType: "timestamp" },
            { name: "wall", originType: "timestamp_ntz" },
            { name: "name", originType: "string collate UTF8_LCASE" },
            { name: "ok", originType: "boolean" },
         ]),
      ).toBe(
         [
            "SELECT __o.`id`, CAST(__o.`big` AS STRING) AS `big`, CAST(__o.`amount` AS STRING) AS `amount`, CAST(__o.`ratio` AS STRING) AS `ratio`, CAST(__o.`f` AS STRING) AS `f`, CAST(__o.`day` AS STRING) AS `day`, date_format(__o.`at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `at`, date_format(__o.`wall`, 'yyyy-MM-dd HH:mm:ss.SSSSSS') AS `wall`, __o.`name`, __o.`ok`, CASE WHEN coalesce((__o.`day` < DATE'0001-01-01' OR __o.`day` > DATE'9999-12-31'), false) THEN 0 ELSE 1 END AS `__publisher_range_0`, CASE WHEN coalesce((__o.`day` < DATE'0001-01-01' OR __o.`day` > DATE'9999-12-31'), false) THEN CAST(__o.`day` AS STRING) END AS `__publisher_witness_0`, CASE WHEN coalesce((CAST(__o.`at` AS DATE) < DATE'0001-01-01' OR CAST(__o.`at` AS DATE) > DATE'9999-12-31'), false) THEN 0 ELSE 1 END AS `__publisher_range_1`, CASE WHEN coalesce((CAST(__o.`at` AS DATE) < DATE'0001-01-01' OR CAST(__o.`at` AS DATE) > DATE'9999-12-31'), false) THEN CAST(__o.`at` AS STRING) END AS `__publisher_witness_1`, CASE WHEN coalesce((CAST(__o.`wall` AS DATE) < DATE'0001-01-01' OR CAST(__o.`wall` AS DATE) > DATE'9999-12-31'), false) THEN 0 ELSE 1 END AS `__publisher_range_2`, CASE WHEN coalesce((CAST(__o.`wall` AS DATE) < DATE'0001-01-01' OR CAST(__o.`wall` AS DATE) > DATE'9999-12-31'), false) THEN CAST(__o.`wall` AS STRING) END AS `__publisher_witness_2` FROM (",
            "SELECT * FROM main.s.t -- note",
            ") AS __o",
         ].join("\n"),
      );
   });

   it("reaches into arrays and structs, keeping a NULL struct NULL, and leaves exact ones alone", () => {
      expect(
         databricksExactSelect("SELECT 1", [
            { name: "tags", originType: "array<string>" },
            { name: "amounts", originType: "array<array<decimal(9,2)>>" },
            {
               name: "o",
               originType: "struct<id:int,`it's`:bigint,at:timestamp>",
            },
            { name: "plain", originType: "struct<a:int,b:string>" },
         ]),
      ).toBe(
         [
            "SELECT __o.`tags`, transform(__o.`amounts`, __x0 -> transform(__x0, __x1 -> CAST(__x1 AS STRING))) AS `amounts`, CASE WHEN __o.`o` IS NULL THEN NULL ELSE named_struct('id', __o.`o`.`id`, 'it\\'s', CAST(__o.`o`.`it's` AS STRING), 'at', date_format(__o.`o`.`at`, 'yyyy-MM-dd HH:mm:ss.SSSSSS')) END AS `o`, __o.`plain`, CASE WHEN coalesce((coalesce((CAST(__o.`o`.`at` AS DATE) < DATE'0001-01-01' OR CAST(__o.`o`.`at` AS DATE) > DATE'9999-12-31'), false)), false) THEN 0 ELSE 1 END AS `__publisher_range_0`, CASE WHEN coalesce((coalesce((CAST(__o.`o`.`at` AS DATE) < DATE'0001-01-01' OR CAST(__o.`o`.`at` AS DATE) > DATE'9999-12-31'), false)), false) THEN to_json(__o.`o`) END AS `__publisher_witness_0` FROM (",
            "SELECT 1",
            ") AS __o",
         ].join("\n"),
      );
   });

   it("fails the build on a date outside years 1 to 9999, which its yyyy text would misstate", () => {
      // Spark's `yyyy` is the year of the era: 2 BC would be written 0002.
      const read = databricksOriginRead(planned, [
         described("id", "int"),
         described("day", "date"),
         described("ats", "array<timestamp>"),
      ]);
      expect(read.checks).toEqual([
         "__publisher_range_0",
         "__publisher_range_1",
      ]);
      expect(read.witnesses).toEqual({
         __publisher_range_0: "__publisher_witness_0",
         __publisher_range_1: "__publisher_witness_1",
      });
      const sql = read.wrap("SELECT 1");
      expect(sql).toContain(
         "CASE WHEN coalesce((__o.`day` < DATE'0001-01-01' OR __o.`day` > DATE'9999-12-31'), false) THEN 0 ELSE 1 END AS `__publisher_range_0`",
      );
      expect(sql).toContain(
         "exists(__o.`ats`, __y0 -> coalesce((CAST(__y0 AS DATE) < DATE'0001-01-01' OR CAST(__y0 AS DATE) > DATE'9999-12-31'), false))",
      );
      // No row out of range, or no row at all: nothing to report.
      expect(
         read.findings({ __publisher_range_0: 1, __publisher_range_1: null }),
      ).toEqual([]);
      expect(
         read.findings({
            __publisher_range_0: 0,
            __publisher_witness_0: "0002-01-01",
            __publisher_range_1: 1,
         }),
      ).toEqual([
         {
            code: "extract-precision-lost",
            severity: "error",
            location: {
               file: "a.malloy",
               line: 3,
               queryName: "q",
               column: "day",
            },
            message:
               "q.day holds 0002-01-01 on dbx, a date outside years 1 to 9999; the extract stores dates and timestamps from year 1 to 9999",
            why: "an extract must hold every value exactly, and a build reads dates and timestamps from year 1 to 9999",
            fix: [],
         },
      ]);
   });

   it("checks nothing for a query with no date or timestamp", () => {
      const read = databricksOriginRead(planned, [
         described("n", "bigint"),
         described("o", "struct<a:int,b:string>"),
      ]);
      expect(read.checks).toEqual([]);
      expect(read.wrap("SELECT 1")).not.toContain("__publisher_range");
   });
});
