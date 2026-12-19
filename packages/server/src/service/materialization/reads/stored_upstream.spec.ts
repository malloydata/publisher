// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { gateReads } from "./gate_reads";
import {
   queryKey,
   querySourceIDs,
   storedUpstreamResolver,
} from "./stored_upstream";

const RAW = {
   type: "table",
   sourceID: "raw@m",
   fields: [{ name: "category", type: "string" }],
};

const OTHER = { ...RAW, sourceID: "other@m" };

/** `raw -> { group_by: category, tenant is concat(category, '-x') }`. */
const STAGES = [
   {
      type: "reduce",
      queryFields: [
         { type: "fieldref", path: ["category"] },
         {
            name: "tenant",
            type: "string",
            e: {
               node: "function_call",
               name: "concat",
               kids: {
                  args: [
                     { node: "field", path: ["category"] },
                     { node: "stringLiteral", literal: "-x" },
                  ],
               },
            },
         },
      ],
   },
];

/** A query that counts each time its JSON is written. */
function countedQuery() {
   const written = { count: 0 };
   const body = { structRef: RAW, pipeline: STAGES };
   const query = {
      ...body,
      toJSON() {
         written.count++;
         return body;
      },
   };
   return { query, written };
}

/**
 * A stored query-shaped source and an extension that carries its query: the
 * same query object, as compiled IR holds an extension's.
 */
function storedAndExtension() {
   const { query, written } = countedQuery();
   const gated = {
      type: "query_result",
      sourceID: "gated@m",
      query,
      fields: [
         { name: "category", type: "string" },
         { name: "tenant", type: "string" },
      ],
   };
   const extension = { ...gated, sourceID: "extension@m" };
   const model = {
      contents: { gated, extension },
      givens: { "groups@m": { name: "GROUPS", type: { type: "string" } } },
   };
   return { extension, model, written };
}

const STORED = new Set(["gated@m"]);

describe("queryKey", () => {
   it("is one key for equal queries held by different objects", () => {
      const a = { structRef: RAW, pipeline: STAGES };
      const b = JSON.parse(JSON.stringify(a));
      expect(queryKey(a)).toBe(queryKey(b));
   });

   it("is another key for another query", () => {
      const a = { structRef: RAW, pipeline: STAGES };
      const b = { structRef: RAW, pipeline: [] };
      expect(queryKey(a)).not.toBe(queryKey(b));
   });

   it("is a copy's own once the copy is changed, as the gate graft changes one", () => {
      const a = { structRef: RAW, pipeline: STAGES };
      const before = queryKey(a);
      const copy = structuredClone(a);
      const stage = copy.pipeline[0] as { filterList?: unknown[] };
      stage.filterList = [{ code: "category = 'x'" }];
      expect(queryKey(copy)).not.toBe(before);
      expect(queryKey(a)).toBe(before);
   });

   it("is another key for the same stages over another source", () => {
      const a = { structRef: RAW, pipeline: STAGES };
      const b = { structRef: OTHER, pipeline: STAGES };
      expect(queryKey(a)).not.toBe(queryKey(b));
   });

   it("is a digest, not the query's JSON", () => {
      const a = { structRef: RAW, pipeline: STAGES };
      expect(queryKey(a)).toMatch(/^[A-Za-z0-9+/]{43}=$/);
   });

   it("finds a model's query-shaped source by an equal query in another object", () => {
      const { model } = storedAndExtension();
      const equal = JSON.parse(
         JSON.stringify({ structRef: RAW, pipeline: STAGES }),
      );
      expect(querySourceIDs(model).get(queryKey(equal))).toEqual([
         "gated@m",
         "extension@m",
      ]);
   });
});

describe("a source whose query is not a stored source's", () => {
   // The same stages over another table: not `gated`'s query.
   const unstored = () => {
      const { model } = storedAndExtension();
      const elsewhere = {
         type: "query_result",
         sourceID: "elsewhere@m",
         query: { structRef: OTHER, pipeline: STAGES },
         fields: [
            { name: "category", type: "string" },
            { name: "tenant", type: "string" },
         ],
      };
      return { elsewhere, model };
   };

   it("resolves to no stored upstream", () => {
      const { elsewhere, model } = unstored();
      expect(storedUpstreamResolver(model, STORED)(elsewhere)).toBeUndefined();
   });

   it("has its stage followed back, as one computed at read", () => {
      const { elsewhere, model } = unstored();
      const reads = gateReads(elsewhere, ["tenant in $GROUPS"], model, STORED);
      expect(reads.columns).toEqual([["tenant", "category"]]);
      expect(reads.entryPathsComplete).toBe(false);
   });
});

describe("a query's JSON is written once, however often a walk asks", () => {
   it("when a column's owner is resolved to its stored upstream", () => {
      const { extension, model, written } = storedAndExtension();
      const upstreamOf = storedUpstreamResolver(model, STORED);
      for (let i = 0; i < 100; i++) {
         expect(upstreamOf(extension)).toBe("gated@m");
      }
      expect(written.count).toBe(1);
   });

   it("when a gate's reads are walked through an extension of a stored source", () => {
      const { extension, model, written } = storedAndExtension();
      for (let i = 0; i < 100; i++) {
         const reads = gateReads(
            extension,
            ["tenant in $GROUPS"],
            model,
            STORED,
         );
         expect(reads.columns).toEqual([["tenant"]]);
         expect(reads.unresolved).toBe(false);
      }
      expect(written.count).toBe(1);
   });
});
