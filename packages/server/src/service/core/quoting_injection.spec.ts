// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Finding F-3: identifier injection through the materialization storage path.
//
// The author-controlled `#@ persist name=` value is bound into the
// `CREATE OR REPLACE TABLE <path>` / `DROP TABLE IF EXISTS <path>` DDL the
// materialization builder emits. On the storage path the value is routed through
// `quoteManifestTablePath`, which passes an already-quoted string through
// unchanged (so the build side and the serve-side FROM-bind stay byte-identical).
// That pass-through is correct for a canonical, control-plane-supplied path, but
// the `#@ persist name=` value is UNTRUSTED author input: a value whose quoted
// content carries an embedded quote or backtick closes the identifier and appends
// arbitrary DDL.
//
// The fix is at the publish-time trust boundary, not in the shared quoting helper:
// `persistNameProblems` already rejects an UNQUOTED name; it is extended to
// also reject a quoted name whose content is not a plain dialect identifier path
// (letters/digits/underscore segments joined by dots). This keeps the byte-identical
// CREATE/serve quoting contract untouched while making a malicious name un-publishable.
//
// These assertions pin the extended validator contract. They are red until the
// content check lands, which is the proof the injection is reachable.

import { describe, expect, it } from "bun:test";
import { sqlLiteralForType } from "../connections/introspection_sql";
import { sqlOf } from "../materialization/run/sql";
import { sqlString as warehouseSqlString } from "../materialization/run/warehouse_sql";
import { persistNameProblems } from "../materialization/plan/persist_annotation_validation";
import { sqlString } from "./quoting";

describe("persistNameProblems identifier-injection hardening (F-3)", () => {
   // Each payload is a quoted persist name whose content breaks out of the
   // identifier when inlined into DDL. Rejecting them at publish is the fix.
   const injectionPayloads: Array<{ desc: string; line: string }> = [
      {
         desc: "embedded double-quote closing the identifier and appending DDL",
         line: `#@ persist name="orders\\"; DROP TABLE x; --"`,
      },
      {
         desc: "embedded backtick (backtick-dialect break-out)",
         // prettier-ignore
         line: "#@ persist name=\"orders`; DROP TABLE x; --\"",
      },
      {
         desc: "bare embedded double-quote",
         line: `#@ persist name="a\\"b"`,
      },
      {
         desc: "semicolon / statement terminator in the value",
         line: `#@ persist name="orders; DROP TABLE x"`,
      },
      {
         desc: "whitespace in the value (not a bare identifier segment)",
         line: `#@ persist name="orders x"`,
      },
      {
         // The tag parser keeps only one of a repeated key, so a scan that
         // validated only the first `name=` would pass this and still deliver the
         // malicious value downstream. Every occurrence is validated to close it.
         desc: "a safe first value shadowing an unsafe duplicate key",
         line: `#@ persist name="ok" name="evil\\"; DROP TABLE t; --"`,
      },
      {
         desc: "an unsafe first value before a safe duplicate key",
         line: `#@ persist name="evil x" name="ok"`,
      },
   ];

   for (const { desc, line } of injectionPayloads) {
      it(`rejects a quoted persist name with ${desc}`, () => {
         expect(persistNameProblems(line, "m.malloy")).toHaveLength(1);
      });
   }

   it("names the offending annotation and the allowed shape in the error", () => {
      const [problem] = persistNameProblems(
         `#@ persist name="a\\"b"`,
         "m.malloy",
      );
      expect(problem.line).toEndWith("[persist-invalid]");
      // Actionable: the message must name the offending value and the allowed shape.
      expect(problem.line).toContain("m.malloy");
      expect(problem.line).toMatch(/letters|identifier|hyphen/);
   });

   // The grammar mirrors the control plane's physical-name allowlist
   // (`[A-Za-z0-9_-]` segments joined by dots), so it must NOT regress any name
   // the two services legitimately support: a simple identifier, a dotted dialect
   // path, a HYPHENATED BigQuery-style container path, a leading-digit segment,
   // and a three-part project.dataset.table path all stay publishable.
   const legitimate: string[] = [
      `#@ persist name="engaged_events"`,
      `#@ persist name='engaged_events'`,
      `#@ persist name="my_dataset.engaged_events"`,
      `#@ persist name="_private.tbl2"`,
      `#@ persist name="my-proj.mydataset.engaged_events"`,
      `#@ persist name="2024_events"`,
      `#@ persist name="proj-123.ds.tbl"`,
   ];
   for (const line of legitimate) {
      it(`still accepts the legitimate name ${line}`, () => {
         expect(persistNameProblems(line, "m.malloy")).toEqual([]);
      });
   }
});

/**
 * Read `sql` as MySQL reads one string expression: a single-quoted literal
 * (`''` a quote; with `escapes`, `\` escaping the next character), or
 * `CONCAT(...)` of literals and `CHAR(92 USING utf8mb4)`. Returns the value,
 * or undefined when anything is left over: the text broke out of the string.
 */
function readMySQLString(sql: string, escapes: boolean): string | undefined {
   let at = 0;
   const literal = (): string | undefined => {
      if (sql[at] !== "'") return undefined;
      at += 1;
      let value = "";
      while (at < sql.length) {
         const c = sql[at];
         if (escapes && c === "\\") {
            const next = sql[at + 1];
            if (next === undefined) return undefined;
            const escaped: Record<string, string> = {
               "0": "\0",
               n: "\n",
               r: "\r",
               t: "\t",
               Z: "\x1a",
               b: "\b",
            };
            value += escaped[next] ?? next;
            at += 2;
         } else if (c === "'") {
            if (sql[at + 1] === "'") {
               value += "'";
               at += 2;
            } else {
               at += 1;
               return value;
            }
         } else {
            value += c;
            at += 1;
         }
      }
      return undefined;
   };
   let value: string | undefined;
   if (sql.startsWith("CONCAT(")) {
      at = "CONCAT(".length;
      value = "";
      for (;;) {
         const backslash = "CHAR(92 USING utf8mb4)";
         let piece: string | undefined;
         if (sql.startsWith(backslash, at)) {
            at += backslash.length;
            piece = "\\";
         } else {
            piece = literal();
         }
         if (piece === undefined) return undefined;
         value += piece;
         if (sql.startsWith(", ", at)) at += 2;
         else if (sql[at] === ")") {
            at += 1;
            break;
         } else return undefined;
      }
   } else {
      value = literal();
   }
   return at === sql.length ? value : undefined;
}

describe("MySQL string literals cannot break out of their quotes", () => {
   const payloads = [
      "x\\' OR 1=1 -- ",
      "x\\",
      "a\\\\'; DROP TABLE t; -- ",
      "o'brien",
      "'; DROP TABLE t; #",
      "\\'\\'",
      "plain_table",
   ];
   // Every MySQL session clears NO_BACKSLASH_ESCAPES (connections/types/mysql.ts), so
   // each writer must read back exactly under backslash escapes.
   const writers: Array<[string, (v: string) => string]> = [
      ["quoting.sqlString", (v) => sqlString(v, "mysql")],
      ["warehouse_sql.sqlString", (v) => warehouseSqlString(v, "mysql")],
      ["the MySQL row's escape", (v) => `'${sqlOf("mysql").escape(v)}'`],
      ["sqlLiteralForType", (v) => sqlLiteralForType(v, "mysql")],
   ];
   for (const [name, write] of writers) {
      for (const value of payloads) {
         it(`${name} reads back ${JSON.stringify(value)} as one string`, () => {
            expect(readMySQLString(write(value), true)).toBe(value);
         });
      }
   }

   // The one owner's form reads the same under NO_BACKSLASH_ESCAPES too.
   for (const value of payloads) {
      it(`quoting.sqlString reads back ${JSON.stringify(value)} whatever the sql_mode`, () => {
         expect(readMySQLString(sqlString(value, "mysql"), false)).toBe(value);
      });
   }

   it("the two sqlStrings write one MySQL literal", () => {
      for (const value of payloads) {
         expect(warehouseSqlString(value, "mysql")).toBe(
            sqlString(value, "mysql"),
         );
      }
   });
});
