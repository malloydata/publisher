// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { getDialect } from "@malloydata/malloy";
import { quoteIdentifier, UnquotableIdentifierError } from "./quoting";

/**
 * The identifier owner (`quoting.quoteIdentifier`, Malloy's
 * `Dialect.sqlQuoteIdentifier` for every registered dialect but BigQuery)
 * against the quoting Publisher wrote before it, held here as a table of its
 * outputs (null: refused). Identical in every dialect: BigQuery keeps
 * Publisher's own rule (it refuses a dot, a control character and an empty
 * name; Malloy quotes the first two and throws on a backtick), and NUL is
 * refused everywhere (Malloy quotes it). `oracle` stands for a dialect
 * Publisher does not register.
 */

const NAMES: Record<string, string> = {
   plain: "orders",
   dq: 'a"b',
   backtick: "a`b",
   backslash: "a\\b",
   dot: "a.b",
   space: "Order Items",
   unicode: "é☃𝄞",
   empty: "",
   newline: "a\nb",
   nul: "a\u0000b",
};

/** `quoteIdentifier` before the owner, per dialect and name. */
const BEFORE: Record<string, Record<string, string | null>> = {
   duckdb: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
   postgres: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
   trino: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
   presto: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
   standardsql: {
      plain: "`orders`",
      dq: '`a"b`',
      backtick: "`a\\`b`",
      backslash: "`a\\\\b`",
      dot: null,
      space: "`Order Items`",
      unicode: "`é☃𝄞`",
      empty: null,
      newline: null,
      nul: null,
   },
   snowflake: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
   databricks: {
      plain: "`orders`",
      dq: '`a"b`',
      backtick: "`a``b`",
      backslash: "`a\\b`",
      dot: "`a.b`",
      space: "`Order Items`",
      unicode: "`é☃𝄞`",
      empty: "``",
      newline: "`a\nb`",
      nul: null,
   },
   mysql: {
      plain: "`orders`",
      dq: '`a"b`',
      backtick: "`a``b`",
      backslash: "`a\\b`",
      dot: "`a.b`",
      space: "`Order Items`",
      unicode: "`é☃𝄞`",
      empty: "``",
      newline: "`a\nb`",
      nul: null,
   },
   sqlserver: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
   oracle: {
      plain: '"orders"',
      dq: '"a""b"',
      backtick: '"a`b"',
      backslash: '"a\\b"',
      dot: '"a.b"',
      space: '"Order Items"',
      unicode: '"é☃𝄞"',
      empty: '""',
      newline: '"a\nb"',
      nul: null,
   },
};

function quoted(name: string, dialect: string): string | null {
   try {
      return quoteIdentifier(name, dialect);
   } catch (error) {
      expect(error).toBeInstanceOf(UnquotableIdentifierError);
      return null;
   }
}

describe("quoteIdentifier against the quoting Publisher wrote before it", () => {
   for (const [dialect, row] of Object.entries(BEFORE)) {
      it(`${dialect}: every name quotes, or is refused, as before`, () => {
         for (const [name, before] of Object.entries(row)) {
            expect({ name, quoted: quoted(NAMES[name], dialect) }).toEqual({
               name,
               quoted: before,
            });
         }
      });
   }

   it("is Malloy's own quoting outside BigQuery, but for NUL", () => {
      for (const dialect of Object.keys(BEFORE)) {
         if (dialect === "standardsql" || dialect === "oracle") continue;
         for (const [name, value] of Object.entries(NAMES)) {
            if (name === "nul") continue;
            expect({ name, quoted: quoteIdentifier(value, dialect) }).toEqual({
               name,
               quoted: getDialect(dialect).sqlQuoteIdentifier(value),
            });
         }
      }
   });

   // The divergence the BigQuery rule exists for; when Malloy refuses these
   // too, the owner can call it for BigQuery as well.
   it("refuses on BigQuery what Malloy's BigQuery quoting accepts", () => {
      const bigquery = getDialect("standardsql");
      expect(bigquery.sqlQuoteIdentifier("a.b")).toBe("`a.b`");
      expect(bigquery.sqlQuoteIdentifier("a\nb")).toBe("`a\\nb`");
      expect(() => bigquery.sqlQuoteIdentifier("a`b")).toThrow();
      expect(BEFORE.standardsql.dot).toBeNull();
      expect(BEFORE.standardsql.newline).toBeNull();
      expect(BEFORE.standardsql.backtick).toBe("`a\\`b`");
   });
});
