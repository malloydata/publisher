// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Q18: is a text a plain view call or query call. The public `malloyToQuery`
 * reads `run: s -> v` (quoted names decoded) and `run: q`, and a refinement
 * whose filters are equalities with literals or filter strings
 * (`+ { where: x = 1 }`). It refuses any other filter (`x > 1`), an
 * `extend`, a definition, a second `run:` and a missing one.
 * A refused document can still carry a definition, so a reader must check
 * the error logs, not only `query`.
 *
 * Malloy issue: none needed for the plain forms.
 * Publisher's `query_text.ts extractRunViewCall` and `extractRunQueryCall`
 * (routing a call to stored results) can use `malloyToQuery` as their first
 * test; a refinement it refuses still needs Publisher's reader. This pins
 * the boundary.
 */

import { malloyToQuery } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";

function read(text: string): { definition: unknown; errors: string[] } {
   const result = malloyToQuery(text);
   return {
      definition: result.query?.definition ?? null,
      errors: (result.logs ?? [])
         .filter((l) => l.severity === "error")
         .map((l) => l.message),
   };
}

const view = (source: string, name: string) => ({
   kind: "arrow",
   source: { kind: "source_reference", name: source },
   view: { kind: "view_reference", name },
});

describe("Q18: malloyToQuery", () => {
   it("reads a plain view call and a query call", () => {
      expect(read("run: orders -> by_month")).toEqual({
         definition: view("orders", "by_month"),
         errors: [],
      });
      expect(read("run: `orders` -> `by month`")).toEqual({
         definition: view("orders", "by month"),
         errors: [],
      });
      expect(read("-- run: bogus\nrun: orders -> v")).toEqual({
         definition: view("orders", "v"),
         errors: [],
      });
      expect(read("run: q1")).toEqual({
         definition: { kind: "query_reference", name: "q1" },
         errors: [],
      });
   });

   it("reads a refinement by literal equality or filter string", () => {
      const refined = (operation: unknown) => ({
         kind: "arrow",
         source: { kind: "source_reference", name: "orders" },
         view: {
            kind: "refinement",
            base: { kind: "view_reference", name: "by_month" },
            refinement: { kind: "segment", operations: [operation] },
         },
      });
      const x = { kind: "field_reference", name: "x" };
      expect(read("run: orders -> by_month + { where: x = 1 }")).toEqual({
         definition: refined({
            kind: "where",
            filter: {
               kind: "literal_equality",
               expression: x,
               value: { kind: "number_literal", number_value: 1 },
            },
         }),
         errors: [],
      });
      expect(read("run: orders -> by_month + { where: x ~ f'US' }")).toEqual({
         definition: refined({
            kind: "where",
            filter: { kind: "filter_string", expression: x, filter: "US" },
         }),
         errors: [],
      });
   });

   it("refuses a comparison filter, an extend and a missing run", () => {
      expect(read("run: orders -> by_month + { where: x > 1 }")).toEqual({
         definition: null,
         errors: [
            "Filters other than comparisons with filter strings or equality with literals are not allowed in Malloy query documents",
         ],
      });
      expect(
         read("run: locked extend { dimension: y is 1 } -> { group_by: y }"),
      ).toEqual({
         definition: null,
         errors: [
            "Source extensions are not allowed in Malloy query documents",
         ],
      });
      expect(read("orders -> v").definition).toBeNull();
      expect(read("orders -> v").errors).toContain(
         "Malloy query documents must have a run statement",
      );
   });

   it("logs an error but still returns a definition for a definition or a second run", () => {
      expect(read("source: x is locked\nrun: x -> v")).toEqual({
         definition: view("x", "v"),
         errors: [
            "Source definitions are not allowed in Malloy query documents",
         ],
      });
      expect(read("run: a -> v\nrun: b -> w")).toEqual({
         definition: view("a", "v"),
         errors: ["Malloy query documents may only have one run statement"],
      });
   });
});
