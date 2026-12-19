// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A package's extracts in its build plan (docs/extracts.md, "The build
 * plan"): an entry per extract, keyed by its sourceID, carrying `extract`;
 * a refused one in `refusedSources`; each a node of its origin's graph after
 * the extracts it reads.
 */

import { describe, expect, it } from "bun:test";
import type { components } from "../../../api";
import {
   extractsInBuildOrder,
   type PlannedExtract,
} from "../domain/extract_generation";
import { withExtractPlan } from "./extract_plan";

const planned = (
   name: string,
   over: Partial<PlannedExtract> = {},
): PlannedExtract => ({
   sourceEntityId: `${name}__x0123456789abcdef`,
   sourceID: `${name}_extract@a.malloy`,
   target: `credible.${name}`,
   connection: "credible",
   table: `${name}`,
   address: `${name}__x0123456789abcdef`,
   queryName: `${name}_extract`,
   modelPath: "a.malloy",
   line: 0,
   destination: { name: "credible", schema: "extracts" },
   originConnection: "pg",
   originDialect: "postgres",
   sql: `SELECT id FROM ${name}`,
   columns: [{ name: "id", type: "number" }],
   upstreams: [],
   upstreamAddresses: {},
   exactCompare: ["name"],
   ...over,
});

const EMPTY: components["schemas"]["BuildPlan"] = {
   graphs: [{ connectionName: "pg", nodes: [[{ sourceID: "s@a.malloy" }]] }],
   sources: {},
   refusedSources: {},
};

describe("a package's extracts in its build plan", () => {
   it("plans each extract as a query-origin entry carrying extract, its freshness and its max", () => {
      const plan = withExtractPlan(EMPTY, [
         planned("orders", {
            freshnessWindow: "1h",
            freshnessWindowSeconds: 3600,
            freshnessMaxSeconds: 86400,
            incremental: { watermark: "id" },
         }),
      ]);
      expect(plan.sources["orders_extract@a.malloy"]).toEqual({
         name: "orders_extract",
         sourceID: "orders_extract@a.malloy",
         connectionName: "pg",
         dialect: "postgres",
         neverLive: true,
         origin: "query",
         sourceEntityId: "orders__x0123456789abcdef",
         sql: "SELECT id FROM orders",
         columns: [{ name: "id", type: "number" }],
         refresh: "incremental",
         // Resolved as every entry's: an extract's fallback is `refuse`,
         // fixed, and `neverLive` is derived from it (divergence 2).
         freshness: { window: "1h", fallback: "refuse" },
         freshnessMaxSeconds: 86400,
         modelPath: "a.malloy",
         extract: {
            target: "credible.orders",
            address: "orders__x0123456789abcdef",
            queryName: "orders_extract",
            modelPath: "a.malloy",
            exactCompare: ["name"],
         },
      });
      // Phases 3 and 4 have both landed: an extract's entry is never live.
      expect(plan.sources["orders_extract@a.malloy"].neverLive).toBe(true);
      expect(EMPTY.sources).toEqual({});
   });

   it("names a view target and a query-shaped source target in their own forms, with their own mechanisms", () => {
      const plan = withExtractPlan(EMPTY, [
         planned("by_acct", {
            sourceID: "base.by_acct@a.malloy",
            queryName: "base.by_acct",
            targetKind: "view",
            sourceName: "base",
            viewName: "by_acct",
         }),
         planned("sales", {
            sourceID: "sales@a.malloy",
            queryName: "sales",
            targetKind: "source",
            sourceName: "sales",
         }),
         planned("bad", {
            sourceID: "base.bad@a.malloy",
            queryName: "base.bad",
            targetKind: "view",
            sourceName: "base",
            viewName: "bad",
            refusal: { code: "extract-type-unmapped", message: "m" },
         }),
      ]);
      const view = plan.sources["base.by_acct@a.malloy"];
      expect(view.origin).toBe("view");
      expect(view.extract).toEqual({
         target: "credible.by_acct",
         address: "by_acct__x0123456789abcdef",
         sourceName: "base",
         viewName: "by_acct",
         modelPath: "a.malloy",
         exactCompare: ["name"],
      });
      const source = plan.sources["sales@a.malloy"];
      expect(source.origin).toBe("persist");
      expect(source.extract).toEqual({
         target: "credible.sales",
         address: "sales__x0123456789abcdef",
         sourceName: "sales",
         modelPath: "a.malloy",
         exactCompare: ["name"],
      });
      const refused = plan.refusedSources?.["base.bad@a.malloy"];
      expect(refused?.origin).toBe("view");
      expect(refused?.extractFinding?.location).toEqual({
         file: "a.malloy",
         line: 0,
         sourceName: "base",
         viewName: "bad",
      });
   });

   it("lists an extract refused at load in refusedSources, with its finding", () => {
      const plan = withExtractPlan(EMPTY, [
         planned("tagged", {
            refusal: {
               code: "extract-type-unmapped",
               message:
                  "tagged_extract.tags is json on pg; no DuckDB type holds it exactly",
               why: "an extract must hold every value exactly",
            },
         }),
      ]);
      expect(plan.sources).toEqual({});
      expect(plan.refusedSources?.["tagged_extract@a.malloy"]).toMatchObject({
         // Refused, it is still never live: its readers fail EXTRACT_REFUSED.
         neverLive: true,
         freshness: { fallback: "refuse" },
         reason: "extract_finding",
         tier: "extract",
         origin: "query",
         extractFinding: {
            code: "extract-type-unmapped",
            severity: "error",
            location: {
               file: "a.malloy",
               line: 0,
               queryName: "tagged_extract",
            },
            fix: [],
         },
      });
   });

   it("marks every extract entry neverLive: planned and refused, hand-written and generated from storage=", () => {
      const generatedFrom = {
         modelPath: "a.malloy",
         annotation: "persist" as const,
         queryName: "x",
      };
      const refusal = { code: "extract-type-unmapped", message: "m" };
      const plan = withExtractPlan(EMPTY, [
         planned("written"),
         planned("generated", { generatedFrom }),
         planned("written_refused", { refusal }),
         planned("generated_refused", { generatedFrom, refusal }),
      ]);
      expect(
         [
            plan.sources["written_extract@a.malloy"],
            plan.sources["generated_extract@a.malloy"],
            plan.refusedSources?.["written_refused_extract@a.malloy"],
            plan.refusedSources?.["generated_refused_extract@a.malloy"],
         ].map((entry) => entry?.neverLive),
      ).toEqual([true, true, true, true]);
   });

   it("places each extract in its origin's graph, after the extracts it reads", () => {
      const down = planned("down", {
         originConnection: "credible",
         originDialect: "duckdb",
         upstreams: ["credible.up"],
      });
      const plan = withExtractPlan(EMPTY, [down, planned("up")]);
      expect(plan.graphs).toEqual([
         {
            connectionName: "pg",
            nodes: [
               [
                  { sourceID: "s@a.malloy" },
                  { sourceID: "up_extract@a.malloy" },
               ],
            ],
         },
         {
            connectionName: "credible",
            nodes: [
               [
                  {
                     sourceID: "down_extract@a.malloy",
                     dependsOn: ["up_extract@a.malloy"],
                  },
               ],
            ],
         },
      ]);
   });

   it("levels a chain within one graph: each extract one level after the extracts of that graph it reads", () => {
      const onLake = { originConnection: "credible", originDialect: "duckdb" };
      const plan = withExtractPlan(EMPTY, [
         planned("c", { ...onLake, upstreams: ["credible.b"] }),
         planned("b", { ...onLake, upstreams: ["credible.a"] }),
         planned("a"),
         planned("side", onLake),
      ]);
      expect(plan.graphs).toEqual([
         {
            connectionName: "pg",
            nodes: [
               [{ sourceID: "s@a.malloy" }, { sourceID: "a_extract@a.malloy" }],
            ],
         },
         {
            connectionName: "credible",
            nodes: [
               [
                  {
                     sourceID: "b_extract@a.malloy",
                     dependsOn: ["a_extract@a.malloy"],
                  },
                  { sourceID: "side_extract@a.malloy" },
               ],
               [
                  {
                     sourceID: "c_extract@a.malloy",
                     dependsOn: ["b_extract@a.malloy"],
                  },
               ],
            ],
         },
      ]);
   });

   it("places an extract over a stored table one level after it, depending on it", () => {
      const plan = withExtractPlan(
         {
            graphs: [
               {
                  connectionName: "pg",
                  nodes: [
                     [{ sourceID: "base@a.malloy" }],
                     [{ sourceID: "m@a.malloy", dependsOn: ["base@a.malloy"] }],
                  ],
               },
            ],
            sources: {},
            refusedSources: {},
         },
         [
            planned("e", {
               storedUpstreams: [
                  {
                     sourceEntityId: "abc",
                     sourceID: "m@a.malloy",
                     label: "m",
                     origin: "materialize",
                  },
               ],
            }),
         ],
      );
      expect(plan.graphs[0].nodes).toEqual([
         [{ sourceID: "base@a.malloy" }],
         [{ sourceID: "m@a.malloy", dependsOn: ["base@a.malloy"] }],
         [{ sourceID: "e_extract@a.malloy", dependsOn: ["m@a.malloy"] }],
      ]);
   });

   it("orders a chain upstream first, whatever order it is declared in", () => {
      const order = extractsInBuildOrder([
         { target: "c.c", upstreams: ["c.b"] },
         { target: "c.b", upstreams: ["c.a"] },
         { target: "c.a", upstreams: [] },
         { target: "c.x", upstreams: ["c.x"] },
      ]);
      expect(order.map((p) => p.target)).toEqual(["c.a", "c.b", "c.c", "c.x"]);
   });
});
