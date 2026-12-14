// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each string-literal escape rule against hostile values: the literal reads
 * back as exactly the value and ends at its closing quote, and its text is
 * byte-for-byte what the hand-written copy it replaced wrote.
 */

import { describe, expect, it } from "bun:test";
import {
   BACKSLASH,
   BACKSLASH_LINE_BREAKS,
   escapeStringBody,
   POSTGRES_ESCAPE,
   QUOTE_DOUBLED,
   QUOTE_DOUBLED_BACKSLASH,
   type StringLiteralRule,
   stringLiteral,
} from "./sql_literal";

const HOSTILE = [
   "",
   "plain",
   "it's",
   "'",
   "''",
   "a'; DROP TABLE t; --",
   "\\",
   "ends with \\",
   "\\'",
   "'\\",
   "\\\\'",
   "nul\u0000here",
   "line\nbreak",
   "carriage\rreturn",
   "\r\n",
   "unicode ’ ʼ ＇ quotes",
   "“” double unicode",
   '"double"',
   "`tick`",
   "-- hack: split on this",
   "多字节 ✓",
];

/** The copies each rule replaced, as they were written. */
const BEFORE: [string, StringLiteralRule, (v: string) => string][] = [
   ["QUOTE_DOUBLED", QUOTE_DOUBLED, (v) => `'${v.replace(/'/g, "''")}'`],
   [
      "QUOTE_DOUBLED_BACKSLASH",
      QUOTE_DOUBLED_BACKSLASH,
      (v) => `'${v.replace(/\\/g, "\\\\").replace(/'/g, "''")}'`,
   ],
   [
      "BACKSLASH",
      BACKSLASH,
      (v) => `'${v.replace(/\\/g, "\\\\").replace(/'/g, "\\'")}'`,
   ],
   [
      "BACKSLASH_LINE_BREAKS",
      BACKSLASH_LINE_BREAKS,
      (v) =>
         `'${v
            .replace(/\\/g, "\\\\")
            .replace(/'/g, "\\'")
            .replace(/\n/g, "\\n")
            .replace(/\r/g, "\\r")}'`,
   ],
   [
      "POSTGRES_ESCAPE",
      POSTGRES_ESCAPE,
      (v) => `E'${v.replace(/\\/g, "\\\\").replace(/'/g, "''")}'`,
   ],
];

/**
 * `literal` read as the engine reads a string written by `rule`: an escape
 * sequence is its character, a quote ends the string, and a backslash under
 * a backslash rule always starts an escape. Throws when the string ends
 * before the text does (an injection) or does not end at all.
 */
function readBack(literal: string, rule: StringLiteralRule): string {
   const open = `${rule.prefix}'`;
   if (!literal.startsWith(open)) throw new Error("no opening quote");
   const sequences = Object.entries(rule.escapes).map(([c, e]) => ({ c, e }));
   const backslashEscapes = "\\" in rule.escapes;
   let out = "";
   let i = open.length;
   while (i < literal.length) {
      const seq = sequences.find(({ e }) => literal.startsWith(e, i));
      if (seq) {
         out += seq.c;
         i += seq.e.length;
         continue;
      }
      const c = literal[i];
      if (c === "'") {
         if (i !== literal.length - 1) throw new Error("string ends early");
         return out;
      }
      if (backslashEscapes && c === "\\") throw new Error("stray escape");
      out += c;
      i++;
   }
   throw new Error("string never ends");
}

describe("string-literal escape rules", () => {
   for (const [name, rule, before] of BEFORE) {
      describe(name, () => {
         it.each(HOSTILE.map((v) => [v]))("writes %j safely", (value) => {
            const literal = stringLiteral(value, rule);
            expect(readBack(literal, rule)).toBe(value);
            expect(literal).toBe(before(value));
            expect(literal).toBe(
               `${rule.prefix}'${escapeStringBody(value, rule)}'`,
            );
         });
      });
   }

   it("writes no raw line break on BigQuery", () => {
      for (const value of HOSTILE) {
         expect(stringLiteral(value, BACKSLASH_LINE_BREAKS)).not.toMatch(
            /[\n\r]/,
         );
      }
   });
});
