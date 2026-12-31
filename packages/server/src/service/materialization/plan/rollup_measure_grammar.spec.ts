// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { decomposeMeasure, isMeasureRefusal } from "./rollup_measure_grammar";
import { emitMeasureExpr } from "../text/read_text";

/** A scope over a fixed set of measures. */
function scope(measures: Record<string, string>) {
   return {
      measureCode: (n: string) => measures[n],
      isJoin: (n: string) => n === "carriers",
   };
}

/** Decompose `name`, and render its partials and merge as text. */
function render(measures: Record<string, string>, name = "m") {
   const d = decomposeMeasure(name, scope(measures));
   if (isMeasureRefusal(d)) return d;
   const columns = d.leaves.map((_, i) => `p${i}`);
   // A distinct count's field, read from the grain column `g_<field>`.
   const counted = d.leaves.map((l) =>
      l.counted ? `g_${l.counted.join("_")}` : undefined,
   );
   return {
      partials: d.leaves.map(
         (l) => `${l.aggregate}: ${emitMeasureExpr(l.expr)}`,
      ),
      merged: emitMeasureExpr(d.merged(columns, counted)),
   };
}

describe("the #(rollup) measure grammar", () => {
   it("stores one partial per aggregate and merges count with sum", () => {
      expect(render({ m: "count()" })).toEqual({
         partials: ["count: count()"],
         merged: "p0.sum()",
      });
      expect(render({ m: "amount.sum()" })).toEqual({
         partials: ["sum: amount.sum()"],
         merged: "p0.sum()",
      });
      expect(render({ m: "max(amount)" })).toEqual({
         partials: ["max: max(amount)"],
         merged: "p0.max()",
      });
      expect(render({ m: "carriers.count()" })).toMatchObject({
         merged: "p0.sum()",
      });
   });

   it("keeps a filter on its aggregate, and pushes a reference's filter into it", () => {
      expect(
         render({ m: "amount.sum() { where: region = 'x', paid }" }),
      ).toEqual({
         partials: ["sum: amount.sum() { where: region = 'x', paid }"],
         merged: "p0.sum()",
      });
      expect(
         render({
            m: "ratio { where: paid }",
            ratio: "total / n",
            total: "amount.sum()",
            n: "count()",
         }),
      ).toEqual({
         partials: [
            "sum: amount.sum() { where: paid }",
            "count: count() { where: paid }",
         ],
         merged: "((p0.sum()) / (p1.sum()))",
      });
   });

   it("merges an expression of aggregates as the expression of merged partials", () => {
      expect(render({ m: "coalesce(amount.max(), 0) * 2" })).toEqual({
         partials: ["max: amount.max()"],
         merged: "coalesce(p0.max(), 0) * 2",
      });
      expect(render({ m: "amount.sum() / count()" })).toEqual({
         partials: ["sum: amount.sum()", "count: count()"],
         merged: "p0.sum() / p1.sum()",
      });
   });

   it("refuses an aggregate whose partials do not merge", () => {
      for (const code of [
         "amount.avg()",
         "avg(amount)",
         "count(upper(customer_id))",
         "count(customer_id, region)",
         "all(amount.sum())",
         "stddev(amount)",
         "sum(amount.sum())",
      ]) {
         expect(render({ m: code })).toMatchObject({ kind: "not_mergeable" });
      }
   });

   it("reads a distinct count of a field as a count of its grain column over the groups its partial counted", () => {
      expect(render({ m: "count(customer_id)" })).toEqual({
         partials: ["distinct: count(customer_id)"],
         merged: "count(g_customer_id) { where: p0 > 0 }",
      });
      // Through a join, filtered, and beside a sum in a ratio.
      expect(
         render({
            m: "amount.sum() / count(carriers.code) { where: paid }",
         }),
      ).toEqual({
         partials: [
            "sum: amount.sum()",
            "distinct: count(carriers.code) { where: paid }",
         ],
         merged: "p0.sum() / count(g_carriers_code) { where: p1 > 0 }",
      });
      const d = decomposeMeasure("m", scope({ m: "count(carriers.code)" }));
      expect(isMeasureRefusal(d)).toBe(false);
      if (!isMeasureRefusal(d)) {
         expect(d.leaves[0]).toMatchObject({
            aggregate: "distinct",
            counted: ["carriers", "code"],
            joinPath: [],
         });
      }
   });

   it("leaves `x.count()` on a field unread (served live), never refused", () => {
      expect(render({ m: "customer_id.count()" })).toMatchObject({
         kind: "unreadable",
      });
   });

   it("reads a joined source's measure as unreadable, never as unmergeable", () => {
      expect(render({ m: "carriers.fleet_total" })).toMatchObject({
         kind: "unreadable",
      });
   });

   it("reads through the shared lexer: comments, exponents and two-character operators", () => {
      expect(render({ m: "amount.sum() -- a comment\n * 1.5e3" })).toEqual({
         partials: ["sum: amount.sum()"],
         merged: "p0.sum() * 1.5e3",
      });
      expect(render({ m: "amount.sum() { where: region != 'x' }" })).toEqual({
         partials: ["sum: amount.sum() { where: region != 'x' }"],
         merged: "p0.sum()",
      });
      expect(render({ m: "amount.sum() * 1abc" })).toMatchObject({
         kind: "unreadable",
      });
   });

   it("reports text outside the grammar as unreadable, not as unmergeable", () => {
      for (const code of [
         "pick 1 when amount.sum() > 1 else 0",
         "amount.sum()::string",
         "amount.sum() { where: d > @2024-01-01 }",
         "amount.sum() { where: s = 'a' | 'b' }",
      ]) {
         expect(render({ m: code })).toMatchObject({ kind: "unreadable" });
      }
   });

   it("reads a truncated time as unreadable, wherever it is and however it is spelled (#3104)", () => {
      for (const code of [
         "max(ts.day)",
         "min(ts.MONTH)",
         "ts.week.max()",
         "max(carriers.ts.years)",
         "count(ts.day)",
         "amount.sum() { where: ts.day = created.day }",
      ]) {
         expect(render({ m: code })).toMatchObject({
            kind: "unreadable",
            detail: expect.stringContaining("a truncated time"),
         });
      }
      // A field named by a keyword is quoted, and a time function is a call.
      expect(render({ m: "max(carriers.`day`)" })).toMatchObject({
         partials: ["max: max(carriers.`day`)"],
      });
      expect(render({ m: "max(day(ts))" })).toMatchObject({
         partials: ["max: max(day(ts))"],
      });
   });

   it("refuses a measure that refers to itself rather than looping", () => {
      expect(render({ m: "a + 1", a: "m * 2" })).toMatchObject({
         kind: "unreadable",
      });
   });

   it("re-emits names through malloy_text, quoting a keyword", () => {
      expect(
         render({ m: "`count`.sum() { where: `date` = 'x' }" }),
      ).toMatchObject({
         partials: ["sum: `count`.sum() { where: `date` = 'x' }"],
      });
      expect(render({ m: "x.sum() { where: s = 'o\\'brien' }" })).toMatchObject(
         { partials: ["sum: x.sum() { where: s = 'o\\'brien' }"] },
      );
   });

   it("never emits two minus signs together, which Malloy reads as a comment", () => {
      expect(render({ m: "- -amount.sum()" })).toEqual({
         partials: ["sum: amount.sum()"],
         merged: "- -p0.sum()",
      });
   });
});
