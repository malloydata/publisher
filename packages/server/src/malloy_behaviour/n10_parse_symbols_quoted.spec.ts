// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * N10: `Malloy.parse(...).symbols`, the public schema-free read of Malloy
 * text, gives names and kinds only: a backquoted name keeps its backquotes,
 * and there is no base, run target or import item. A symbol carries only its
 * range, lens range, type, name and children, and a parse has no
 * `statements`; either growing trips this spec.
 *
 * Malloy issue: none filed yet.
 * When this fails (symbols decode names, or a `statements` read lands),
 * Publisher's pre-compile readers can move onto it: most of `query_text.ts`,
 * `compile_document.ts declaredNames`, `declaration_text.ts declaredBaseName`
 * (which strips backquotes without decoding escapes), and the
 * `MalloyTranslator.parseStep` reach-ins in the SDK and `compile_restriction`.
 */

import { Malloy } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { testFileURL } from "../test_helpers/test_file_url";

describe("N10: parse symbols", () => {
   it("keeps a backquoted name quoted and carries no base or run target", () => {
      const source = [
         'import { o is internal_orders } from "m.malloy"',
         "source: `a b` is o extend { dimension: x is 1 }",
         "source: c is `a b`, d is c extend {}",
         "query: q is c -> { group_by: x }",
         "run: d -> { group_by: x }",
         "export { c }",
      ].join("\n");
      const parsed = Malloy.parse({
         source,
         url: new URL(testFileURL("tmp", "x.malloy")),
      });
      expect(
         parsed.symbols.map((s) => ({ type: s.type, name: s.name })),
      ).toEqual([
         { type: "import", name: "m.malloy" },
         { type: "explore", name: "`a b`" },
         { type: "explore", name: "c" },
         { type: "explore", name: "d" },
         { type: "query", name: "q" },
         { type: "unnamed_query", name: "unnamed_query" },
      ]);
   });

   it("has no statements read, and a symbol carries no more than its outline", () => {
      const parsed = Malloy.parse({
         source:
            "source: `a b` is duckdb.table('t') extend { dimension: x is 1 }",
         url: new URL(testFileURL("tmp", "x.malloy")),
      });
      const members = (o: object) =>
         Object.getOwnPropertyNames(Object.getPrototypeOf(o)).filter(
            (m) => m !== "constructor" && !m.startsWith("_"),
         );
      expect(members(parsed)).toEqual([
         "symbols",
         "tablePathInfo",
         "completions",
         "helpContext",
      ]);
      const [symbol] = parsed.symbols;
      expect(members(symbol)).toEqual([
         "range",
         "lensRange",
         "type",
         "name",
         "children",
      ]);
      expect(symbol.children.map((c) => [c.type, c.name])).toEqual([
         ["field", "x"],
      ]);
   });
});
