// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { sqlString as ownerString, sqlStringConstant } from "./quoting";
import { sqlString } from "../materialization/run/warehouse_sql";

/**
 * `warehouse_sql.sqlString`, through the SQL string owner, against the
 * literal it wrote on main, held here as a table of its outputs: each is
 * main's literal byte for byte except the cells in CHANGED (Trino, Presto
 * and SQL Server line breaks, Malloy's `Dialect.sqlLiteralString`), and
 * every value reads back as itself. DuckDB runs both; every other dialect is read by a
 * small decoder of its literal grammar. `oracle` stands for a dialect
 * Publisher does not register.
 */

const VALUES: Record<string, string> = {
   plain: "plain",
   quote: "it's",
   backslash: "a\\b",
   newline: "a\nb",
   return: "a\rb",
   tab: "a\tb",
   nul: "a\u0000b",
   unicode: "é☃𝄞",
   empty: "",
};

/** `warehouse_sql.sqlString` before the owner, per dialect and value. */
const BEFORE: Record<string, Record<string, string>> = {
   duckdb: {
      plain: "'plain'",
      quote: "'it''s'",
      backslash: "'a\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   postgres: {
      plain: "'plain'",
      quote: "'it''s'",
      backslash: "'a\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   trino: {
      plain: "'plain'",
      quote: "'it''s'",
      backslash: "'a\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   presto: {
      plain: "'plain'",
      quote: "'it''s'",
      backslash: "'a\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   standardsql: {
      plain: "'plain'",
      quote: "'it\\'s'",
      backslash: "'a\\\\b'",
      newline: "'a\\nb'",
      return: "'a\\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   snowflake: {
      plain: "'plain'",
      quote: "'it''s'",
      backslash: "'a\\\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   databricks: {
      plain: "'plain'",
      quote: "'it\\'s'",
      backslash: "'a\\\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
   sqlserver: {
      plain: "N'plain'",
      quote: "N'it''s'",
      backslash: "N'a\\b'",
      newline: "N'a\nb'",
      return: "N'a\rb'",
      tab: "N'a\tb'",
      nul: "N'a\u0000b'",
      unicode: "N'é☃𝄞'",
      empty: "N''",
   },
   oracle: {
      plain: "'plain'",
      quote: "'it''s'",
      backslash: "'a\\b'",
      newline: "'a\nb'",
      return: "'a\rb'",
      tab: "'a\tb'",
      nul: "'a\u0000b'",
      unicode: "'é☃𝄞'",
      empty: "''",
   },
};

/**
 * Where the owner's text differs from the table: a control character is
 * now written escaped (it read back the same raw), and Snowflake escapes a
 * quote with a backslash rather than doubling it. Nothing else moved.
 */
const CHANGED = new Set([
   "trino.newline",
   "presto.newline",
   "sqlserver.newline",
   "sqlserver.return",
]);

const BACKSLASH_ESCAPES: Record<string, string> = {
   n: "\n",
   r: "\r",
   t: "\t",
   "0": "\u0000",
};

/** One quoted literal's value; `at` is the index of its opening quote. */
function readQuoted(
   sql: string,
   at: number,
   rule: { backslash: boolean; unicode?: boolean },
): { value: string; end: number } {
   let value = "";
   let i = at + 1;
   for (;;) {
      if (i >= sql.length) throw new Error(`unterminated literal in ${sql}`);
      const c = sql[i];
      if (c === "'") {
         if (sql[i + 1] === "'") {
            value += "'";
            i += 2;
            continue;
         }
         return { value, end: i + 1 };
      }
      if (c === "\\" && rule.unicode) {
         if (sql[i + 1] === "\\") {
            value += "\\";
            i += 2;
         } else {
            value += String.fromCharCode(parseInt(sql.slice(i + 1, i + 5), 16));
            i += 5;
         }
         continue;
      }
      if (c === "\\" && rule.backslash) {
         const e = sql[i + 1];
         value += BACKSLASH_ESCAPES[e] ?? e;
         i += 2;
         continue;
      }
      value += c;
      i++;
   }
}

/** The value `sql`, a string as `dialect` reads one, stands for. */
function decode(sql: string, dialect: string): string {
   const backslashStyle = ["standardsql", "snowflake", "databricks"].includes(
      dialect,
   );
   const pieces: string[] = [];
   let s = sql;
   if (s.startsWith("(")) {
      s = s.slice(s.indexOf("(") + 1, -1);
   }
   let i = 0;
   while (i < s.length) {
      if (s.startsWith("CHAR(", i)) {
         const close = s.indexOf(")", i);
         pieces.push(String.fromCharCode(parseInt(s.slice(i + 5, close), 10)));
         i = close + 1;
      } else {
         const prefix = /^(E|U&|N)?'/.exec(s.slice(i));
         if (!prefix) throw new Error(`not a literal at ${i} in ${sql}`);
         const kind = prefix[1];
         const read = readQuoted(s, i + prefix[0].length - 1, {
            backslash: kind === "E" || backslashStyle,
            unicode: kind === "U&",
         });
         pieces.push(read.value);
         i = read.end;
      }
      const sep = /^ \+ /.exec(s.slice(i));
      if (sep) {
         i += sep[0].length;
      } else if (i < s.length) {
         throw new Error(`unexpected text at ${i} in ${sql}`);
      }
   }
   return pieces.join("");
}

describe("sqlString against the literal Publisher wrote before it", () => {
   for (const [dialect, row] of Object.entries(BEFORE)) {
      for (const [name, before] of Object.entries(row)) {
         const value = VALUES[name];
         it(`${dialect}, ${name}: reads back as the same value`, () => {
            const after = sqlString(value, dialect);
            expect(decode(before, dialect)).toBe(value);
            expect(decode(after, dialect)).toBe(value);
            expect({ changed: after !== before }).toEqual({
               changed: CHANGED.has(`${dialect}.${name}`),
            });
         });
      }
   }

   it("writes an unregistered dialect byte for byte as before", () => {
      for (const dialect of ["oracle", ""]) {
         for (const [name, value] of Object.entries(VALUES)) {
            expect(sqlString(value, dialect)).toBe(
               BEFORE[dialect || "oracle"][name],
            );
         }
      }
   });
});

describe("sqlString on DuckDB, run", () => {
   let connection: DuckDBConnection;
   beforeAll(async () => {
      connection = await (await DuckDBInstance.create(":memory:")).connect();
   });
   afterAll(() => connection.closeSync());

   for (const [name, value] of Object.entries(VALUES)) {
      // A DuckDB VARCHAR cannot hold NUL.
      if (name === "nul") continue;
      it(`${name}: the old and the new literal select the same value`, async () => {
         const sql = `SELECT ${BEFORE.duckdb[name]} AS before, ${sqlString(value, "duckdb")} AS after`;
         const rows = (await connection.runAndReadAll(sql)).getRowObjects();
         expect(rows).toEqual([{ before: value, after: value }]);
      });
   }
});

describe("quoting.sqlString's rule per dialect", () => {
   // A quote, a backslash and a line break: every rule writes it differently.
   // Pins each SQL_STRING_RULES entry, Databricks among them, which
   // warehouse_sql.sqlString does not reach.
   const value = "it's\\\n";
   it.each([
      ["trino", "U&'it''s\\\\\\000A'"],
      ["presto", "U&'it''s\\\\\\000A'"],
      ["sqlserver", "(N'it''s\\' + CHAR(10))"],
      ["standardsql", "'it\\'s\\\\\\n'"],
      ["snowflake", "'it''s\\\\\n'"],
      ["databricks", "'it''s\\\\\n'"],
      ["postgres", "'it''s\\\n'"],
      ["duckdb", "'it''s\\\n'"],
      ["oracle", "'it''s\\\n'"],
   ])("%s writes %j", (dialect, literal) => {
      expect(ownerString(value, dialect)).toBe(literal);
   });
});

describe("sqlStringConstant", () => {
   it("keeps SQL Server's N'…' a constant when the value holds a line break", () => {
      expect(sqlString("a\nb", "sqlserver")).toBe("(N'a' + CHAR(10) + N'b')");
      expect(sqlStringConstant("a\nb", "sqlserver")).toBe("N'a\nb'");
      expect(sqlStringConstant("it's", "sqlserver")).toBe("N'it''s'");
   });

   it("is the owner's sqlString in every other dialect", () => {
      for (const dialect of Object.keys(BEFORE)) {
         if (dialect === "sqlserver") continue;
         for (const value of Object.values(VALUES)) {
            expect(sqlStringConstant(value, dialect)).toBe(
               ownerString(value, dialect),
            );
         }
      }
   });
});
