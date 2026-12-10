// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { selects, shuffle } from "./runner";
import type { TestPlacement } from "./test_keys";
import { readTestNote, type TestDeclaration } from "./test_note";

function declare(
   text: string,
   placement: TestPlacement,
   subject: string,
): TestDeclaration {
   const { tests, findings } = readTestNote(text, placement, subject);
   expect(findings).toEqual([]);
   return tests[0];
}

describe("shuffle", () => {
   const items = Array.from({ length: 20 }, (_, i) => i);

   it("is a permutation, and leaves its input alone", () => {
      const copy = [...items];
      const out = shuffle(items, 7);
      expect(items).toEqual(copy);
      expect([...out].sort((a, b) => a - b)).toEqual(items);
   });

   it("one seed gives one order, every time", () => {
      expect(shuffle(items, 7)).toEqual(shuffle(items, 7));
      expect(shuffle(items, 123456)).toEqual(shuffle(items, 123456));
   });

   it("different seeds give different orders", () => {
      const orders = new Set(
         [1, 2, 3, 4, 5].map((s) => JSON.stringify(shuffle(items, s))),
      );
      expect(orders.size).toBe(5);
      expect(shuffle(items, 7)).not.toEqual(items);
   });

   it("handles empty and single lists", () => {
      expect(shuffle([], 1)).toEqual([]);
      expect(shuffle(["a"], 1)).toEqual(["a"]);
   });
});

describe("selects", () => {
   const unique = declare(
      '#(test) unique tags=["nightly"]',
      "dimension",
      "orders.order_id",
   );
   const rows = declare("#(test) rows.min=1", "source", "orders");
   const other = declare("#(test) rows.min=1", "source", "orders_archive");
   const query = declare(
      '#(test) expect.empty cases=[{ id="a" }]',
      "query",
      "q",
   );
   const model = "models/orders.malloy";

   it("a bare entry is a glob on the test's name", () => {
      expect(selects("orders.order_id.unique", unique, model)).toBe(true);
      expect(selects("orders.*", unique, model)).toBe(true);
      expect(selects("orders.*", rows, model)).toBe(true);
      expect(selects("orders.*", other, model)).toBe(false);
      expect(selects("*.unique", unique, model)).toBe(true);
      expect(selects("orders.rowz", rows, model)).toBe(false);
      expect(selects("order?.rows", rows, model)).toBe(true);
      // A dot is a dot, not any character.
      expect(selects("orders_rows", rows, model)).toBe(false);
      expect(selects("ordersXrows", rows, model)).toBe(false);
   });

   it("a case's brackets are literal", () => {
      expect(selects("q[a]", query, model)).toBe(true);
      expect(selects("q[*]", query, model)).toBe(true);
      expect(selects("q", query, model)).toBe(false);
   });

   it("tag: selects by tag", () => {
      expect(selects("tag:nightly", unique, model)).toBe(true);
      expect(selects("tag:nightly", rows, model)).toBe(false);
   });

   it("path: is a glob on the model's path", () => {
      expect(selects("path:models/*.malloy", unique, model)).toBe(true);
      expect(selects("path:models/orders.malloy", unique, model)).toBe(true);
      expect(selects("path:*.test.malloy", unique, model)).toBe(false);
      expect(selects("path:*.test.malloy", query, "orders.test.malloy")).toBe(
         true,
      );
   });

   it("source: selects a source and its fields, not a source with a longer name", () => {
      expect(selects("source:orders", rows, model)).toBe(true);
      expect(selects("source:orders", unique, model)).toBe(true);
      expect(selects("source:orders", other, model)).toBe(false);
      expect(selects("source:orders.order_id", unique, model)).toBe(true);
   });
});

describe("selects source:", () => {
   it("picks a named query over the source, by the model's own reading of it", () => {
      const query = declare("#(test) expect.empty", "query", "late_orders");
      const over = (name: string) =>
         name === "late_orders" ? "orders" : undefined;
      expect(selects("source:orders", query, "m.malloy", over)).toBe(true);
      expect(selects("source:customers", query, "m.malloy", over)).toBe(false);
      // Without the model's reading, a query names no source.
      expect(selects("source:orders", query, "m.malloy")).toBe(false);
   });
});
