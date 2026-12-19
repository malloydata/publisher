// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeAll, describe, expect, it } from "bun:test";
import type { FixedConnectionMap } from "@malloydata/malloy";
import { preparedQueryView } from "../../governance/ir/prepared_query";
import {
   duckdbTestConnections,
   loadTestRuntime,
} from "../../../test_helpers/incremental_test_harness";
import {
   scanStruct,
   persistentStructs,
   relationReadsGiven,
} from "./persist_build_ids";

describe("a persisted source joined inside an array query's pipeline", () => {
   let connections: FixedConnectionMap;
   beforeAll(() => {
      ({ connections } = duckdbTestConnections());
   });

   const MODEL = `##! experimental { persistence array_queries }
#@ persist
source: base is duckdb.sql("""SELECT 'a' AS k, 1 AS v""") -> { select: * }
source: people is duckdb.sql("""SELECT 1 AS id, [{'sku': 'a', 'price': 1}] AS items""")
`;

   it("is found by the walk, beneath the arrayQuery expression that holds it, whatever or-chain the query also carries", async () => {
      const terms = Array.from({ length: 250 }, (_, i) => `id = ${i}`).join(
         " or ",
      );
      const { materializer } = loadTestRuntime(connections, MODEL);
      const prepared = await materializer
         .loadQuery(
            `run: people -> { where: ${terms}; select: id, s is items -> { extend: { join_one: b is base on sku = b.k } aggregate: x is b.v.max() } }`,
         )
         .getPreparedQuery();
      const view = preparedQueryView(prepared);
      const root =
         typeof view.structRef === "string"
            ? view.modelDef?.contents[view.structRef]
            : view.structRef;
      const { structs, tooDeep } = persistentStructs([root, view.pipeline]);
      expect(tooDeep).toBe(false);
      expect(
         structs.some((s) =>
            String((s as { sourceID?: unknown }).sourceID).startsWith("base@"),
         ),
      ).toBe(true);
   });
});

/** `depth` nested records, the innermost marked as given. */
function nested(depth: number, leaf: Record<string, unknown>): unknown {
   let node: unknown = leaf;
   for (let i = 0; i < depth; i++) node = { fields: [node] };
   return node;
}

describe("persistentStructs", () => {
   it("finds every struct marked persistent at any depth, each once", () => {
      const shared = { persistent: true, name: "base" };
      const root = {
         fields: [
            { join: "one", ...shared },
            { join: "two", fields: [shared] },
         ],
         pipeline: [{ structRef: shared }],
      };
      const { structs, tooDeep } = persistentStructs(root);
      expect(tooDeep).toBe(false);
      expect(structs).toHaveLength(2);
      expect(structs).toContain(shared);
   });

   it("says when it stopped at its depth limit, rather than reporting nothing", () => {
      const { structs, tooDeep } = persistentStructs(
         nested(150, { persistent: true }),
      );
      expect(tooDeep).toBe(true);
      expect(structs).toEqual([]);
   });

   it("does not walk expression trees: a deep `or` chain is not a deep struct", () => {
      let e: unknown = { node: "true" };
      for (let i = 0; i < 300; i++) {
         e = { node: "or", kids: { left: e, right: { node: "true" } } };
      }
      const root = {
         persistent: true,
         pipeline: [{ filterList: [{ node: "filterCondition", e }] }],
      };
      expect(persistentStructs(root)).toEqual({
         structs: [root],
         tooDeep: false,
      });
      expect(findsComposite(root)).toBe(false);
   });

   it("walks into an arrayQuery's pipeline under a deep or-chain, and a composite there", () => {
      const persisted = { persistent: true, name: "base" };
      let e: unknown = {
         node: "arrayQuery",
         kids: { array: { node: "field", path: ["items"] } },
         pipeline: [
            {
               extendSource: [
                  { join: "one", ...persisted },
                  { join: "one", type: "composite", sources: [] },
               ],
            },
         ],
      };
      for (let i = 0; i < 300; i++) {
         e = { node: "or", kids: { left: e, right: { node: "true" } } };
      }
      const root = {
         pipeline: [{ filterList: [{ node: "filterCondition", e }] }],
      };
      const { structs, tooDeep } = persistentStructs(root);
      expect(tooDeep).toBe(false);
      expect(structs).toHaveLength(1);
      expect(findsComposite(root)).toBe(true);
   });

   it("survives a cycle", () => {
      const a: Record<string, unknown> = { persistent: true };
      a.self = a;
      expect(persistentStructs(a).structs).toEqual([a]);
   });
});

/** Whether `node` holds a composite: undefined when the walk could not tell. */
function findsComposite(node: unknown): boolean | undefined {
   const { composite, tooDeep } = scanStruct(node);
   return composite ? true : tooDeep ? undefined : false;
}

describe("scanStruct's composite", () => {
   it("finds a composite source at any depth, inside a join included", () => {
      expect(findsComposite({ type: "table" })).toBe(false);
      expect(
         findsComposite({
            type: "table",
            fields: [{ join: "one", type: "composite", sources: [] }],
         }),
      ).toBe(true);
   });

   it("is undefined, not false, when it stopped at its depth limit", () => {
      expect(findsComposite(nested(150, { type: "table" }))).toBeUndefined();
      // A composite above the limit is still found.
      expect(findsComposite({ type: "composite", deep: nested(150, {}) })).toBe(
         true,
      );
   });
});

describe("relationReadsGiven", () => {
   it("reads a given in the relation's SQL segments or its query", () => {
      expect(relationReadsGiven({ selectSegments: [{ sql: "x" }] })).toBe(
         false,
      );
      expect(relationReadsGiven({ query: { givenUsage: [{ id: "G" }] } })).toBe(
         true,
      );
      expect(
         relationReadsGiven({ selectSegments: [{ e: { node: "given" } }] }),
      ).toBe(true);
   });
});
