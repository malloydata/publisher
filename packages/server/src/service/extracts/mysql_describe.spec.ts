// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The MySQL describe over recorded prepare metadata (mysql_characterization
 * .spec.ts records the same against a real MySQL 8.4): the type each
 * protocol column maps to, how each collation compares, the casts its fixes
 * write, and the session it runs the prepare in.
 */

import { describe, expect, it } from "bun:test";
import { MYSQL_SESSION_SETUP_SQL } from "../dialects/mysql";
import { DescribeDeadline } from "./describe_timeout";
import { judgeExtractColumns } from "./extract_types";
import {
   describeOnSession,
   type MysqlCollation,
   mysqlComparison,
   type MysqlDescribeSession,
   type MysqlField,
   mysqlOriginType,
} from "./mysql_describe";

const field = (over: Partial<MysqlField>): MysqlField => ({
   name: "c",
   columnType: 253,
   flags: 0,
   columnLength: 80,
   decimals: 0,
   characterSet: 255,
   ...over,
});

const collation = (name: string, pad = "NO PAD"): MysqlCollation => ({
   name,
   charset: name.split("_")[0],
   pad,
});

describe("how MySQL text compares", () => {
   it("is bytewise under binary and a NO PAD UTF-8 _bin collation", () => {
      expect(mysqlComparison(collation("binary"))).toEqual({
         kind: "bytewise",
      });
      expect(mysqlComparison(collation("utf8mb4_0900_bin"))).toEqual({
         kind: "bytewise",
      });
   });

   it("changes equality under a case- or accent-insensitive collation, and a PAD SPACE one", () => {
      expect(mysqlComparison(collation("utf8mb4_0900_ai_ci"))).toEqual({
         kind: "equality",
         reason:
            "compares under the collation utf8mb4_0900_ai_ci, which ignores case and accents",
      });
      expect(mysqlComparison(collation("utf8mb4_0900_as_ci"))).toEqual({
         kind: "equality",
         reason:
            "compares under the collation utf8mb4_0900_as_ci, which ignores case",
      });
      expect(
         mysqlComparison(collation("utf8mb4_general_ci", "PAD SPACE")),
      ).toEqual({
         kind: "equality",
         reason:
            "compares under the collation utf8mb4_general_ci, which ignores case and accents and trailing spaces",
      });
      expect(mysqlComparison(collation("utf8mb4_bin", "PAD SPACE"))).toEqual({
         kind: "equality",
         reason:
            "compares under the collation utf8mb4_bin, which ignores trailing spaces",
      });
   });

   it("keeps equality and orders otherwise under another character set's _bin or case-sensitive collation", () => {
      expect(mysqlComparison(collation("gb18030_bin"))).toEqual({
         kind: "order",
         collation: "gb18030_bin",
      });
      expect(mysqlComparison(collation("latin1_general_cs"))).toEqual({
         kind: "order",
         collation: "latin1_general_cs",
      });
   });

   it("changes equality under a case- and accent-sensitive Unicode collation, which equates a precomposed character with its decomposed spelling", () => {
      // Probed on MySQL 8.4: _utf8mb4 X'C3A9' = X'65CC81' is 1 under
      // utf8mb4_0900_as_cs, 0 under utf8mb4_0900_bin.
      expect(mysqlComparison(collation("utf8mb4_0900_as_cs"))).toEqual({
         kind: "equality",
         reason:
            "compares under the collation utf8mb4_0900_as_cs, which equates a precomposed character with its decomposed spelling",
      });
   });

   it("is unknown under a collation the server does not list", () => {
      expect(mysqlComparison(undefined).kind).toBe("unknown");
   });
});

describe("the DuckDB type each MySQL column maps to", () => {
   const t = (over: Partial<MysqlField>, declared?: string) =>
      mysqlOriginType(field(over), declared, collation("utf8mb4_0900_bin"));

   it("keeps an integer's width and sign", () => {
      expect(t({ columnType: 1, flags: 0 })).toMatchObject({
         origin: "tinyint",
         duckdb: "TINYINT",
      });
      expect(t({ columnType: 1, flags: 32 })).toMatchObject({
         duckdb: "UTINYINT",
      });
      expect(t({ columnType: 9, flags: 32 })).toMatchObject({
         origin: "mediumint unsigned",
         duckdb: "UINTEGER",
      });
      expect(t({ columnType: 8, flags: 32 })).toMatchObject({
         duckdb: "UBIGINT",
      });
      expect(t({ columnType: 1 }, "tinyint(1)")).toMatchObject({
         origin: "tinyint(1)",
         duckdb: "TINYINT",
      });
   });

   it("keeps a DECIMAL's precision and scale, read from its length", () => {
      expect(
         t({ columnType: 246, columnLength: 12, decimals: 2 }),
      ).toMatchObject({ origin: "decimal(10,2)", duckdb: "DECIMAL(10,2)" });
      expect(
         t({ columnType: 246, columnLength: 11, decimals: 2, flags: 32 }),
      ).toMatchObject({ duckdb: "DECIMAL(10,2)" });
      expect(t({ columnType: 246, columnLength: 11 })).toMatchObject({
         duckdb: "DECIMAL(10,0)",
      });
   });

   it("refuses a DECIMAL past 38 digits with a cast that keeps its integer digits and one for a carry, or its text", () => {
      expect(
         t({ columnType: 246, columnLength: 67, decimals: 30 }),
      ).toMatchObject({
         kind: "unmapped",
         origin: "decimal(65,30)",
         fix: { cast: '::"DECIMAL(38,2)"', changesValues: true },
      });
      expect(
         t({ columnType: 246, columnLength: 42, decimals: 10 }),
      ).toMatchObject({
         fix: { cast: '::"DECIMAL(38,7)"' },
      });
      // DECIMAL(39,1): 38 nines and .9 rounds to 10^38, which 38 integer
      // digits cannot hold (MySQL's CAST would clamp it).
      expect(
         t({ columnType: 246, columnLength: 41, decimals: 1 }),
      ).toMatchObject({ origin: "decimal(39,1)", fix: { cast: '::"CHAR"' } });
      expect(t({ columnType: 246, columnLength: 66 })).toMatchObject({
         fix: { cast: '::"CHAR"' },
      });
   });

   it("maps temporal types to the microsecond, and refuses TIME, whose range passes a day", () => {
      expect(t({ columnType: 7 })).toMatchObject({ duckdb: "TIMESTAMP" });
      expect(t({ columnType: 12, decimals: 6 })).toMatchObject({
         duckdb: "TIMESTAMP",
      });
      expect(t({ columnType: 10 })).toMatchObject({ duckdb: "DATE" });
      expect(t({ columnType: 11 })).toMatchObject({
         kind: "unmapped",
         origin: "time",
         fix: { cast: '::"CHAR"' },
      });
   });

   it("maps BIT(1) to BOOLEAN, and refuses bytes, a wider BIT, JSON and GEOMETRY", () => {
      expect(t({ columnType: 252, characterSet: 63 })).toEqual({
         kind: "unmapped",
         origin: "varbinary",
      });
      expect(t({ columnType: 16, columnLength: 1 })).toMatchObject({
         duckdb: "BOOLEAN",
      });
      expect(t({ columnType: 16, columnLength: 8 })).toEqual({
         kind: "unmapped",
         origin: "bit(8)",
      });
      expect(t({ columnType: 245, characterSet: 63 })).toMatchObject({
         kind: "unmapped",
         origin: "json",
         fix: { cast: '::"CHAR"' },
      });
      expect(t({ columnType: 255, characterSet: 63 })).toEqual({
         kind: "unmapped",
         origin: "geometry",
      });
   });

   it("compares text by its collation, and an ENUM by its declared order", () => {
      expect(
         mysqlOriginType(
            field({ columnType: 253 }),
            "varchar(20)",
            collation("utf8mb4_0900_ai_ci"),
         ),
      ).toMatchObject({
         duckdb: "VARCHAR",
         text: { kind: "equality" },
      });
      expect(
         mysqlOriginType(
            field({ columnType: 254, flags: 256 }),
            "enum('b','a')",
            collation("utf8mb4_0900_bin"),
         ),
      ).toMatchObject({
         origin: "enum('b','a')",
         text: { kind: "order", collation: "its ENUM's declared order" },
      });
   });
});

describe("the findings a MySQL column takes", () => {
   it("offers a DECIMAL cast and a CHAR cast, MySQL's own CAST types", () => {
      const judged = judgeExtractColumns(
         [
            {
               name: "big",
               type: mysqlOriginType(
                  field({ columnType: 246, columnLength: 67, decimals: 30 }),
                  "decimal(65,30)",
                  undefined,
               ),
            },
            {
               name: "span",
               type: mysqlOriginType(
                  field({ columnType: 11 }),
                  "time",
                  undefined,
               ),
            },
         ],
         { connectionName: "my", exactCompare: [], target: { queryName: "q" } },
      );
      expect(
         judged.findings.map((f) => [f.code, f.message, f.fix[0]?.edits[0]]),
      ).toEqual([
         [
            "extract-type-unmapped",
            "q.big is decimal(65,30) on my; no DuckDB type holds it exactly",
            {
               kind: "set_query_column",
               queryName: "q",
               column: "big",
               expression: 'big::"DECIMAL(38,2)"',
            },
         ],
         [
            "extract-type-unmapped",
            "q.span is time on my; no DuckDB type holds it exactly",
            {
               kind: "set_query_column",
               queryName: "q",
               column: "span",
               expression: 'span::"CHAR"',
            },
         ],
      ]);
   });
});

describe("the describe's session", () => {
   it("names a projected column by its declared type, an ENUM's labels in their case", async () => {
      const { s } = session(async () => [
         field({
            name: "st",
            columnType: 254,
            flags: 256 | 128,
            characterSet: 255,
            schema: "d",
            orgTable: "t",
            orgName: "st",
         }),
      ]);
      const [col] = await describeOnSession(
         s,
         "SELECT st FROM d.t",
         new Map(),
         new DescribeDeadline(30_000),
      );
      expect(col.type).toMatchObject({ origin: "enum('NEW','Done')" });
   });

   const session = (
      describeAs: (sql: string) => Promise<readonly MysqlField[]>,
   ) => {
      const statements: string[] = [];
      const s: MysqlDescribeSession = {
         query: async (sql) => {
            statements.push(sql);
            if (sql.includes("information_schema.COLUMNS")) {
               return [{ s: "d", t: "t", c: "st", type: "enum('NEW','Done')" }];
            }
            if (sql.includes("information_schema.COLLATIONS")) {
               return [
                  {
                     id: 255,
                     name: "utf8mb4_0900_ai_ci",
                     charset: "utf8mb4",
                     pad: "NO PAD",
                  },
               ];
            }
            return [];
         },
         describe: async (sql) => {
            statements.push(`PREPARE ${sql}`);
            return describeAs(sql);
         },
      };
      return { s, statements };
   };

   it("clears NO_BACKSLASH_ESCAPES, pins UTC, bounds lock waits, prepares in a read-only transaction and rolls it back", async () => {
      const { s, statements } = session(async () => [
         field({ name: "id", columnType: 3, characterSet: 63 }),
      ]);
      const out = await describeOnSession(
         s,
         "SELECT id FROM d.t",
         new Map(),
         new DescribeDeadline(30_000),
      );
      expect(out).toEqual([
         {
            name: "id",
            type: { kind: "scalar", origin: "int", duckdb: "INTEGER" },
         },
      ]);
      expect(statements.slice(0, 7)).toEqual([
         // String literals read as Malloy writes them, as on its sessions.
         MYSQL_SESSION_SETUP_SQL,
         "SET SESSION time_zone = '+00:00'",
         "SET SESSION group_concat_max_len = 10000000",
         "SET SESSION character_set_results = NULL",
         "SET SESSION lock_wait_timeout = 30",
         "START TRANSACTION READ ONLY",
         "PREPARE SELECT id FROM d.t",
      ]);
      expect(statements.at(-1)).toBe("ROLLBACK");
   });

   it("refuses SQL MySQL cannot prepare as one statement, and one with no result columns, as not one SELECT", async () => {
      const parse = Object.assign(new Error("You have an error in your SQL"), {
         errno: 1064,
      });
      const refused = session(async () => {
         throw parse;
      });
      expect(
         describeOnSession(
            refused.s,
            "SELECT 1; DROP TABLE t",
            new Map(),
            new DescribeDeadline(30_000),
         ),
      ).rejects.toThrow("the extract query is not one SELECT");
      expect(refused.statements.at(-1)).toBe("ROLLBACK");
      const empty = session(async () => []);
      expect(
         describeOnSession(
            empty.s,
            "DO 1",
            new Map(),
            new DescribeDeadline(30_000),
         ),
      ).rejects.toThrow("MySQL prepares it with no result columns");
   });
});
