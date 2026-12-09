// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `queryKey` is the identity a walk looks a query-shaped source up by. A
 * query-shaped source's query is the whole IR of the query it runs, and a
 * walk asks for it once per field it resolves, so each query object must be
 * serialized once, however often it is asked about.
 */

import { describe, expect, it, spyOn } from "bun:test";
import {
   queryKey,
   querySourceIDs,
   storedUpstreamResolver,
} from "./stored_upstream";

/** A query as Malloy's IR holds one: a struct it runs on, and its stages. */
const query = (table: string, filter = "amount") => ({
   structRef: { type: "table", tablePath: table, fields: [] },
   pipeline: [
      {
         type: "reduce",
         filterList: [
            { e: { node: "field", path: [filter] }, expressionType: "scalar" },
         ],
         queryFields: [{ type: "fieldref", path: ["region"] }],
      },
   ],
});

/** How many times `JSON.stringify` was called on `target`. */
function stringifyCalls(target: object, run: () => void): number {
   const spy = spyOn(JSON, "stringify");
   try {
      run();
      return spy.mock.calls.filter(([value]) => value === target).length;
   } finally {
      spy.mockRestore();
   }
}

describe("queryKey", () => {
   it("serializes one query object once, however often it is asked", () => {
      const q = query("orders");
      let first = "";
      const calls = stringifyCalls(q, () => {
         first = queryKey(q);
         for (let i = 0; i < 100; i++) expect(queryKey(q)).toBe(first);
      });
      expect(calls).toBe(1);
      expect(first).toMatch(/^[0-9a-f]{64}$/);
   });

   it("gives structurally equal queries the same key, and different ones different keys", () => {
      expect(queryKey(query("orders"))).toBe(queryKey(query("orders")));
      expect(queryKey(query("orders"))).not.toBe(queryKey(query("items")));
      expect(queryKey(query("orders", "amount"))).not.toBe(
         queryKey(query("orders", "cost")),
      );
   });

   it("keys a value that is not an object by its JSON, as before", () => {
      for (const value of [undefined, null, "orders", 42, true]) {
         expect(queryKey(value)).toBe(JSON.stringify(value) as string);
      }
      expect(queryKey("orders")).not.toBe(queryKey(42));
   });
});

describe("querySourceIDs and storedUpstreamResolver over queryKey", () => {
   // Two query-shaped sources that run the same query (distinct objects, as
   // two compiled definitions hold it), and a third that runs another.
   const modelDef = {
      contents: {
         first: {
            type: "query_result",
            sourceID: "first@m",
            query: query("t"),
         },
         second: {
            type: "query_result",
            sourceID: "second@m",
            query: query("t"),
         },
         other: {
            type: "query_result",
            sourceID: "other@m",
            query: query("u"),
         },
         plain: { type: "table", sourceID: "plain@m", tablePath: "t" },
      },
   };

   it("indexes the sources that share a query under one key, in model order", () => {
      const index = querySourceIDs(modelDef);
      expect(index.get(queryKey(query("t")))).toEqual(["first@m", "second@m"]);
      expect(index.get(queryKey(query("u")))).toEqual(["other@m"]);
      expect(index.size).toBe(2);
      expect(querySourceIDs(modelDef)).toBe(index);
   });

   it("resolves an owner carrying a shared query to the last stored source in model order", () => {
      // An extension of a query-shaped source carries its query unchanged.
      const owner = { sourceID: "ext@m", query: query("t") };
      const both = storedUpstreamResolver(
         modelDef,
         new Set(["first@m", "second@m"]),
      );
      expect(both(owner)).toBe("second@m");
      const firstOnly = storedUpstreamResolver(modelDef, new Set(["first@m"]));
      expect(firstOnly(owner)).toBe("first@m");
      const none = storedUpstreamResolver(modelDef, new Set(["other@m"]));
      expect(none(owner)).toBeUndefined();
   });

   it("serializes an owner's query once across every lookup of it", () => {
      const owner = { sourceID: "ext@m", query: query("t") };
      const resolve = storedUpstreamResolver(modelDef, new Set(["second@m"]));
      const calls = stringifyCalls(owner.query, () => {
         for (let i = 0; i < 50; i++) expect(resolve(owner)).toBe("second@m");
      });
      expect(calls).toBe(1);
   });
});
