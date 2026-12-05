// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A MySQL origin's exact read over recorded prepare metadata: each column
 * read so DuckDB's `mysql` extension stores the described type (the
 * extension's own DECIMAL and `_bin` text typing, characterized against
 * MySQL 8.4 in extract_mysql_origin.integration.spec.ts), and a zero date
 * failing the build rather than stored as NULL.
 */

import { describe, expect, it } from "bun:test";
import type { MysqlField } from "../../extracts/mysql_describe";
import type { PlannedExtract } from "../domain/extract_generation";
import { ExtractBuildRefusedError } from "./extract_build_errors";
import { mysqlReadOf } from "./mysql_origin_read";

const field = (name: string, over: Partial<MysqlField>): MysqlField => ({
   name,
   columnType: 253,
   flags: 0,
   columnLength: 80,
   decimals: 0,
   characterSet: 255,
   ...over,
});

const planned = {
   queryName: "q",
   originConnection: "my",
   sql: "SELECT base.`id` AS `id` FROM `d`.`t` AS base -- trailing",
} as PlannedExtract;

describe("a MySQL origin's read", () => {
   it("reads _bin text as utf8mb4, and widens a DECIMAL the extension would type a digit short", () => {
      const read = mysqlReadOf(planned, [
         field("id", { columnType: 3, characterSet: 63 }),
         field("code", { flags: 128, characterSet: 46 }),
         field("bytes", { flags: 128, characterSet: 63 }),
         field("n0", { columnType: 246, columnLength: 11 }),
         field("nu", {
            columnType: 246,
            columnLength: 11,
            decimals: 2,
            flags: 32,
         }),
         field("n2", { columnType: 246, columnLength: 12, decimals: 2 }),
         field("we`ird", { columnType: 3, characterSet: 63 }),
      ]);
      expect(read.sql).toBe(
         "SELECT __o.`id`, CONVERT(__o.`code` USING utf8mb4) AS `code`, __o.`bytes`, " +
            "CAST(__o.`n0` AS DECIMAL(11,0)) AS `n0`, CAST(__o.`nu` AS DECIMAL(10,2)) AS `nu`, " +
            "__o.`n2`, __o.`we``ird` FROM (\nSELECT base.`id` AS `id` FROM `d`.`t` AS base -- trailing\n) AS __o",
      );
      expect(read.checks).toEqual([]);
   });

   it("checks each date, datetime and timestamp column for MySQL's zero date, and fails the build on one", () => {
      const read = mysqlReadOf(planned, [
         field("d", { columnType: 10, characterSet: 63 }),
         field("ts", { columnType: 7, characterSet: 63 }),
         field("n", { columnType: 3, characterSet: 63 }),
      ]);
      expect(read.checks).toEqual([
         "__publisher_zero_date_0",
         "__publisher_zero_date_1",
      ]);
      expect(read.sql).toContain(
         "CASE WHEN __o.`ts` IS NOT NULL AND (MONTH(__o.`ts`) = 0 OR DAYOFMONTH(__o.`ts`) = 0) THEN 0 ELSE 1 END AS `__publisher_zero_date_1`",
      );
      expect(
         read.findings({
            __publisher_zero_date_0: 1,
            __publisher_zero_date_1: null,
         }),
      ).toEqual([]);
      expect(() =>
         read.findings({
            __publisher_zero_date_0: 1,
            __publisher_zero_date_1: 0,
         }),
      ).toThrow(
         new ExtractBuildRefusedError(
            "q.ts holds a zero date on my, a value MySQL allows outside its date range and no DuckDB date holds: clear it at the origin, or leave ts out of the query",
         ),
      );
   });
});
