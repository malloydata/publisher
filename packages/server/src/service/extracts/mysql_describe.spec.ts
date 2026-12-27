// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The MySQL describe's conformance table over recorded prepare metadata
 * (mysql_characterization.spec.ts records the same against a real MySQL
 * 8.4): the type each protocol column maps to, how each collation compares,
 * the casts its fixes write, and the session it runs the prepare in.
 */

import { describe, expect, it } from "bun:test";
import {
   bytewise,
   collationTable,
   equality,
   order,
   type Refusal,
   refused,
   type TypeRow,
   typeTable,
} from "../../test_helpers/conformance/dialect_describe";
import { MYSQL_SESSION_SETUP_SQL } from "../connections/types/mysql";
import { DescribeDeadline } from "./describe_timeout";
import { judgeExtractColumns, type TextComparison } from "./extract_types";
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

const ignores = (name: string, what: string) =>
   equality(`compares under the collation ${name}, which ${what}`);

collationTable(
   "how MySQL text compares",
   [
      // Byte-wise under binary and a NO PAD UTF-8 _bin collation.
      [collation("binary"), bytewise],
      [collation("utf8mb4_0900_bin"), bytewise],
      // Equality changes under a case- or accent-insensitive collation, and a PAD SPACE one.
      [
         collation("utf8mb4_0900_ai_ci"),
         ignores("utf8mb4_0900_ai_ci", "ignores case and accents"),
      ],
      [
         collation("utf8mb4_0900_as_ci"),
         ignores("utf8mb4_0900_as_ci", "ignores case"),
      ],
      [
         collation("utf8mb4_general_ci", "PAD SPACE"),
         ignores(
            "utf8mb4_general_ci",
            "ignores case and accents and trailing spaces",
         ),
      ],
      [
         collation("utf8mb4_bin", "PAD SPACE"),
         ignores("utf8mb4_bin", "ignores trailing spaces"),
      ],
      // Equality kept, order changed, under another character set's _bin or case-sensitive collation.
      [collation("gb18030_bin"), order("gb18030_bin")],
      [collation("latin1_general_cs"), order("latin1_general_cs")],
      // Probed on MySQL 8.4: _utf8mb4 X'C3A9' = X'65CC81' is 1 under
      // utf8mb4_0900_as_cs, 0 under utf8mb4_0900_bin.
      [
         collation("utf8mb4_0900_as_cs"),
         ignores(
            "utf8mb4_0900_as_cs",
            "equates a precomposed character with its decomposed spelling",
         ),
      ],
   ] as [MysqlCollation, TextComparison][],
   mysqlComparison,
   (c) => `${c.name} (${c.pad})`,
);

/** A protocol column, with the type the catalog declares for it. */
interface MysqlNative {
   readonly f: Partial<MysqlField>;
   readonly declared?: string;
}

/** A row: the column's fields, stored as `verdict` or refused, as `origin`. */
const m = (
   f: Partial<MysqlField>,
   verdict: string | Refusal,
   origin?: string,
   declared?: string,
): TypeRow<MysqlNative> => ({
   title: `${origin ?? verdict} from ${JSON.stringify(f)}`,
   native: { f, ...(declared !== undefined ? { declared } : {}) },
   ...(origin !== undefined ? { origin } : {}),
   ...(typeof verdict === "string"
      ? { stored: verdict }
      : { refused: verdict }),
});

const unmappedMessage = (origin: string) =>
   `q.{} is ${origin} on my; no DuckDB type holds it exactly`;

typeTable<MysqlNative>(
   "the DuckDB type each MySQL column maps to",
   [
      // An integer keeps its width and sign.
      m({ columnType: 1, flags: 0 }, "TINYINT", "tinyint"),
      m({ columnType: 1, flags: 32 }, "UTINYINT"),
      m({ columnType: 9, flags: 32 }, "UINTEGER", "mediumint unsigned"),
      m({ columnType: 8, flags: 32 }, "UBIGINT"),
      m({ columnType: 1 }, "TINYINT", "tinyint(1)", "tinyint(1)"),
      // A DECIMAL keeps its precision and scale, read from its length.
      m(
         { columnType: 246, columnLength: 12, decimals: 2 },
         "DECIMAL(10,2)",
         "decimal(10,2)",
      ),
      m(
         { columnType: 246, columnLength: 11, decimals: 2, flags: 32 },
         "DECIMAL(10,2)",
      ),
      m({ columnType: 246, columnLength: 11 }, "DECIMAL(10,0)"),
      // Past 38 digits: a cast that keeps its integer digits and one for a
      // carry, or its text, MySQL's own CAST types.
      m(
         { columnType: 246, columnLength: 67, decimals: 30 },
         {
            fix: ['{}::"DECIMAL(38,2)"'],
            message: unmappedMessage("decimal(65,30)"),
            confirm: true,
         },
         "decimal(65,30)",
      ),
      m(
         { columnType: 246, columnLength: 42, decimals: 10 },
         refused('{}::"DECIMAL(38,7)"'),
         "decimal(40,10)",
      ),
      // DECIMAL(39,1): 38 nines and .9 rounds to 10^38, which 38 integer
      // digits cannot hold (MySQL's CAST would clamp it).
      m(
         { columnType: 246, columnLength: 41, decimals: 1 },
         refused('{}::"CHAR"'),
         "decimal(39,1)",
      ),
      m(
         { columnType: 246, columnLength: 66 },
         refused('{}::"CHAR"'),
         "decimal(65,0)",
      ),
      // Temporal types map to the microsecond; TIME's range passes a day.
      m({ columnType: 7 }, "TIMESTAMP"),
      m({ columnType: 12, decimals: 6 }, "TIMESTAMP"),
      m({ columnType: 10 }, "DATE"),
      m(
         { columnType: 11 },
         { fix: ['{}::"CHAR"'], message: unmappedMessage("time") },
         "time",
      ),
      // BIT(1) is a BOOLEAN; bytes, a wider BIT, JSON and GEOMETRY are not.
      m({ columnType: 252, characterSet: 63 }, refused(), "varbinary"),
      m({ columnType: 16, columnLength: 1 }, "BOOLEAN"),
      m({ columnType: 16, columnLength: 8 }, refused(), "bit(8)"),
      m({ columnType: 245, characterSet: 63 }, refused('{}::"CHAR"'), "json"),
      m({ columnType: 255, characterSet: 63 }, refused(), "geometry"),
   ],
   async (native, column) =>
      judgeExtractColumns(
         [
            {
               name: column,
               type: mysqlOriginType(
                  field(native.f),
                  native.declared,
                  collation("utf8mb4_0900_bin"),
               ),
            },
         ],
         { connectionName: "my", exactCompare: [], target: { queryName: "q" } },
      ),
);

describe("MySQL types past the table", () => {
   it("is unknown under a collation the server does not list", () => {
      expect(mysqlComparison(undefined).kind).toBe("unknown");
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
      await expect(
         describeOnSession(
            refused.s,
            "SELECT 1; DROP TABLE t",
            new Map(),
            new DescribeDeadline(30_000),
         ),
      ).rejects.toThrow("the extract query is not one SELECT");
      expect(refused.statements.at(-1)).toBe("ROLLBACK");
      const empty = session(async () => []);
      await expect(
         describeOnSession(
            empty.s,
            "DO 1",
            new Map(),
            new DescribeDeadline(30_000),
         ),
      ).rejects.toThrow("MySQL prepares it with no result columns");
   });
});
