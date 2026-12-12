// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { coverageOf, readStatements, uncoveredIn } from "./fixture_coverage";

const MODEL = `##! experimental.virtual_source
// shop.table('x') in a comment is not read
#(test) unique=["order_id"]
source: orders is shop.table('orders') extend {
  primary_key: order_id
}

#(test) rows.min=1
source: payments is shop.table("analytics.payments") extend {
  join_one: orders with order_id
}

source: local is duckdb.table('data/x.csv')

query: by_payment is payments -> { aggregate: n is count() }
`;

describe("fixture coverage", () => {
   const pkg = readStatements(new Map([["m.malloy", MODEL]]), ["shop"]);

   it("reads each statement's handles, swapped connections only", () => {
      expect(pkg.statements.map((s) => [s.names, s.handles])).toEqual([
         [[], []],
         [["orders"], ["shop.orders"]],
         [["payments"], ["shop.analytics.payments"]],
         [["local"], []],
         [["by_payment"], []],
      ]);
   });

   it("leaves a covered source alone, and blanks what reads an uncovered one", () => {
      const c = coverageOf(pkg, (h) => h === "shop.orders");
      expect([...c.uncovered]).toEqual([
         ["payments", ["shop.analytics.payments"]],
         ["by_payment", ["shop.analytics.payments"]],
      ]);
      // Only payments carries a #(test) note.
      expect([...c.tested.keys()]).toEqual(["payments"]);
      const text = c.reduced.get("m.malloy")!;
      // Line numbers stay put: the blanked lines are emptied, not removed.
      expect(text.split("\n")).toHaveLength(MODEL.split("\n").length);
      expect(text).toContain("source: orders is shop.table('orders')");
      expect(text).not.toContain("payments");
      // Its notes go with it, so no note falls onto the next statement.
      expect(text.match(/#\(test\)/g)).toHaveLength(1);
   });

   it("an uncovered base uncovers what extends it", () => {
      const c = coverageOf(pkg, (h) => h === "shop.analytics.payments");
      expect([...c.uncovered.keys()].sort()).toEqual([
         "by_payment",
         "orders",
         "payments",
      ]);
   });

   it("a fully covered package is read as written", () => {
      const c = coverageOf(pkg, () => true);
      expect(c.uncovered.size).toBe(0);
      expect(c.reduced.size).toBe(0);
   });
});

describe("fixture coverage: review cases", () => {
   it("reads no handle from a comment, and follows a backquoted source name", () => {
      const pkg = readStatements(
         new Map([
            [
               "m.malloy",
               [
                  "source: `my orders` is shop.table('orders') // shop.table('gone')",
                  "",
                  "#(test) rows.min=1",
                  "source: report is `my orders` extend {}",
                  "",
               ].join("\n"),
            ],
         ]),
         ["shop"],
      );
      expect(pkg.statements.map((s) => [s.names, s.handles])).toEqual([
         [["my orders"], ["shop.orders"]],
         [["report"], []],
      ]);
      const none = coverageOf(pkg, () => false);
      expect([...none.uncovered.keys()].sort()).toEqual([
         "my orders",
         "report",
      ]);
      expect(coverageOf(pkg, () => true).uncovered.size).toBe(0);
   });

   it("reads no handle from a block note's prose", () => {
      const pkg = readStatements(
         new Map([
            [
               "m.malloy",
               [
                  "#|(test) rows.min=1",
                  "   description=\"Example shop.table('archived')\" |#",
                  "source: s is shop.table('orders')",
                  "",
               ].join("\n"),
            ],
         ]),
         ["shop"],
      );
      expect(pkg.statements.map((s) => s.handles)).toEqual([["shop.orders"]]);
   });

   it("a data-only test owes the fixtures nothing", () => {
      const pkg = readStatements(
         new Map([
            [
               "m.malloy",
               "#(test) on=\"data\" rows.min=1\nsource: s is shop.table('t')\n",
            ],
         ]),
         ["shop"],
      );
      const c = coverageOf(pkg, () => false);
      expect(c.uncovered.has("s")).toBe(true);
      expect(c.tested.has("s")).toBe(false);
   });

   it("a name two files declare is read for the file that asks", () => {
      const pkg = readStatements(
         new Map([
            ["a.malloy", "source: orders is shop.table('sales')\n"],
            ["b.malloy", "source: orders is shop.table('returns')\n"],
         ]),
         ["shop"],
      );
      const c = coverageOf(pkg, (h) => h === "shop.sales");
      expect(uncoveredIn(c, "a.malloy", "orders")).toBeUndefined();
      expect(uncoveredIn(c, "b.malloy", "orders")).toEqual(["shop.returns"]);
   });
});
