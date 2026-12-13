// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A MySQL origin's exact read over its columns as the build describes them:
 * each column read so DuckDB's `mysql` extension stores the described type
 * (the extension's own DECIMAL and `_bin` text typing, characterized against
 * MySQL 8.4 in extract_mysql_origin.integration.spec.ts), a zero date
 * failing the build rather than stored as NULL, and a session that reads
 * `\` literally failing it rather than read Malloy's SQL otherwise.
 */

import { describe, expect, it } from "bun:test";
import type { ExtractDescribedColumn } from "../../extracts/extract_types";
import type { PlannedExtract } from "../domain/extract_generation";
import { ExtractBuildRefusedError } from "./extract_build_errors";
import { DESCRIBED_PASSTHROUGHS, originReadFor } from "./extract_origin_read";
import { mysqlOriginRead } from "./mysql_origin_read";

const column = (
   name: string,
   originType: string,
   duckdbType: string,
): ExtractDescribedColumn => ({ name, originType, duckdbType, strings: [] });

const planned = {
   queryName: "q",
   originConnection: "my",
   sql: "SELECT base.`id` AS `id` FROM `d`.`t` AS base -- trailing",
} as PlannedExtract;

const HINT = "/*+ SET_VAR(group_concat_max_len = 10000000) */";

const ESCAPES =
   "CASE WHEN @@SESSION.sql_mode LIKE '%NO_BACKSLASH_ESCAPES%' THEN 0 ELSE 1 END AS `__publisher_escapes`";

describe("a MySQL origin's read", () => {
   it("is described at build, and is the read production builds use for a MySQL origin", () => {
      expect(DESCRIBED_PASSTHROUGHS.has("mysql")).toBe(true);
      const described = [column("id", "int", "INTEGER")];
      expect(
         originReadFor("mysql", planned, undefined, described).checks,
      ).toEqual(["__publisher_escapes"]);
      expect(() => mysqlOriginRead(planned)).toThrow(
         new ExtractBuildRefusedError(
            "its origin my is described at build, which this run cannot",
         ),
      );
   });

   it("converts text to utf8mb4, and widens a DECIMAL the extension would type a digit short", () => {
      const read = mysqlOriginRead(planned, [
         column("id", "int", "INTEGER"),
         column("code", "varchar(20)", "VARCHAR"),
         column("n0", "decimal(10,0)", "DECIMAL(10,0)"),
         column("nu", "decimal(10,2) unsigned", "DECIMAL(10,2)"),
         column("n2", "decimal(10,2)", "DECIMAL(10,2)"),
         column("we`ird", "bigint unsigned", "UBIGINT"),
      ]);
      expect(read.wrap(planned.sql)).toBe(
         `SELECT ${HINT} __o.\`id\`, CONVERT(__o.\`code\` USING utf8mb4) AS \`code\`, ` +
            "CAST(__o.`n0` AS DECIMAL(11,0)) AS `n0`, CAST(__o.`nu` AS DECIMAL(10,2)) AS `nu`, " +
            `__o.\`n2\`, __o.\`we\`\`ird\`, ${ESCAPES} FROM (\nSELECT base.\`id\` AS \`id\` FROM \`d\`.\`t\` AS base -- trailing\n) AS __o`,
      );
      expect(read.checks).toEqual(["__publisher_escapes"]);
   });

   it("wraps a delta's SQL as it wraps the planned SQL", () => {
      const read = mysqlOriginRead(planned, [column("id", "int", "INTEGER")]);
      expect(read.wrap("SELECT 1 AS `id`;")).toBe(
         `SELECT ${HINT} __o.\`id\`, ${ESCAPES} FROM (\nSELECT 1 AS \`id\`\n) AS __o`,
      );
   });

   it("checks each date, datetime and timestamp column for MySQL's zero date, and fails the build on one", () => {
      const read = mysqlOriginRead(planned, [
         column("d", "date", "DATE"),
         column("ts", "timestamp", "TIMESTAMP"),
         column("n", "int", "INTEGER"),
      ]);
      expect(read.checks).toEqual([
         "__publisher_zero_date_0",
         "__publisher_zero_date_1",
         "__publisher_escapes",
      ]);
      expect(read.wrap(planned.sql)).toContain(
         "CASE WHEN __o.`ts` IS NOT NULL AND (MONTH(__o.`ts`) = 0 OR DAYOFMONTH(__o.`ts`) = 0) THEN 0 ELSE 1 END AS `__publisher_zero_date_1`",
      );
      expect(
         read.findings({
            __publisher_zero_date_0: 1,
            __publisher_zero_date_1: null,
            __publisher_escapes: 1,
         }),
      ).toEqual([]);
      expect(() =>
         read.findings({
            __publisher_zero_date_0: 1,
            __publisher_zero_date_1: 0,
            __publisher_escapes: 1,
         }),
      ).toThrow(
         new ExtractBuildRefusedError(
            "q.ts holds a zero date on my, a value MySQL allows outside its date range and no DuckDB date holds: clear it at the origin, or leave ts out of the query",
         ),
      );
   });

   it("fails the build when its session reads \\ in a string literal as itself", () => {
      const read = mysqlOriginRead(planned, [column("n", "int", "INTEGER")]);
      expect(() => read.findings({ __publisher_escapes: 0 })).toThrow(
         new ExtractBuildRefusedError(
            "its read's session on my reads \\ in a string literal as itself (sql_mode NO_BACKSLASH_ESCAPES), where the extract's SQL escapes with it: clear NO_BACKSLASH_ESCAPES from the server's global sql_mode",
         ),
      );
   });
});
