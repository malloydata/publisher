// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   materializationDigest,
   materializationSummary,
   type MaterializationSummaryInput,
} from "./materialization_summary";
import type { BuildPlan } from "./domain/types";
import type { ServeVerdict } from "./serve/serve_verdict";

type Source = NonNullable<BuildPlan["sources"]>[string];

const source = (over: Partial<Source> & { name: string }): Source =>
   ({
      sourceID: `${over.name}@m.malloy`,
      connectionName: "warehouse",
      sourceEntityId: `addr_${over.name}`,
      sql: "select 1",
      columns: [],
      modelPath: "m.malloy",
      ...over,
   }) as Source;

const input = (
   partial: Partial<BuildPlan>,
   over: Partial<MaterializationSummaryInput> = {},
): MaterializationSummaryInput => ({
   plan: {
      plan: { graphs: [], sources: {}, ...partial } as BuildPlan,
      persistedViews: {},
      refusedRollups: {},
   },
   mode: "local",
   bound: { database: {} },
   ...over,
});

const verdict = (over: Partial<ServeVerdict>): ServeVerdict =>
   ({
      sourceName: "x",
      sourceID: "x@m.malloy",
      origin: "persist",
      tier: "database",
      verdict: "serves",
      message: "m",
      ...over,
   }) as ServeVerdict;

describe("materializationSummary", () => {
   it("names a simulated table as predicted, with what simulation states of it", () => {
      const orders = source({ name: "orders" });
      const summary = materializationSummary(
         input(
            { sources: { [orders.sourceID]: orders } },
            {
               mode: "simulated",
               verdicts: [verdict({ sourceID: orders.sourceID })],
               bound: {
                  database: {
                     addr_orders: {
                        tableName: "orders_t",
                        builtAt: "2026-11-29T00:00:00Z",
                     },
                  },
               },
               simulatedFacts: new Map([
                  [
                     "addr_orders",
                     [
                        {
                           fact: "freshness",
                           value: "host build times",
                           basis: "not_knowable_locally",
                        },
                     ],
                  ],
               ]),
            },
         ),
      );
      expect(summary?.items[0]?.mode).toBe("simulated");
      expect(summary?.items[0]?.facts).toEqual([
         { fact: "table", value: "orders_t", basis: "predicted" },
         { fact: "builtAt", value: "2026-11-29T00:00:00Z", basis: "predicted" },
         {
            fact: "freshness",
            value: "host build times",
            basis: "not_knowable_locally",
         },
      ]);
   });

   it("is undefined for a package that materializes nothing", () => {
      expect(materializationSummary(input({ sources: {} }))).toBeUndefined();
      expect(
         materializationSummary({
            ...input({}),
            plan: { plan: null, persistedViews: {}, refusedRollups: {} },
         }),
      ).toBeUndefined();
   });

   it("reads a served, bound database table as built, with its table facts", () => {
      const orders = source({ name: "orders" });
      const summary = materializationSummary(
         input(
            { sources: { [orders.sourceID]: orders } },
            {
               verdicts: [verdict({ sourceID: orders.sourceID })],
               bound: {
                  database: {
                     addr_orders: {
                        tableName: "orders_t",
                        builtAt: "2026-11-28T00:00:00Z",
                     },
                  },
               },
            },
         ),
      );
      expect(summary?.items[0]).toEqual({
         name: "orders",
         kind: "materialize",
         queries: ["orders"],
         sourceID: orders.sourceID,
         sourceEntityId: "addr_orders",
         modelPath: "m.malloy",
         tier: "database",
         destination: "warehouse",
         mode: "local",
         state: "bound",
         serves: "serves",
         message: "m",
         facts: [
            { fact: "table", value: "orders_t", basis: "exact" },
            { fact: "builtAt", value: "2026-11-28T00:00:00Z", basis: "exact" },
         ],
      });
      expect(summary?.counts).toEqual({
         bound: 1,
         awaiting_build: 0,
         not_buildable: 0,
         refused: 0,
         failed: 0,
      });
      // Built and served: nothing for a poll to act on.
      expect(materializationDigest(summary!).notServed).toEqual([]);
   });

   it("names a bound table's connection as its destination, and a live one's reason", () => {
      const orders = source({ name: "orders" });
      const summary = materializationSummary(
         input(
            { sources: { [orders.sourceID]: orders } },
            {
               verdicts: [
                  verdict({
                     sourceID: orders.sourceID,
                     verdict: "live",
                     reason: "unreachable",
                     fixes: ["Publish a source that reaches it."],
                  }),
               ],
               bound: {
                  database: { addr_orders: { tableName: "orders_t" } },
               },
            },
         ),
      );
      expect(summary?.items[0]).toMatchObject({
         tier: "database",
         destination: "warehouse",
         state: "bound",
         serves: "live",
         reason: "unreachable",
         fixes: ["Publish a source that reaches it."],
      });
      expect(materializationDigest(summary!).notServed).toEqual([
         {
            name: "orders",
            kind: "materialize",
            sourceID: orders.sourceID,
            modelPath: "m.malloy",
            tier: "database",
            state: "bound",
            serves: "live",
            reason: "unreachable",
         },
      ]);
   });

   it("lists a plan refusal as refused and not judged, with the refusal's code", () => {
      const summary = materializationSummary(
         input({
            sources: {},
            refusedSources: {
               "daily@m.malloy": {
                  name: "daily",
                  sourceID: "daily@m.malloy",
                  modelPath: "m.malloy",
                  tier: "database",
                  origin: "materialize",
                  reason: "free_parameter",
                  message: "reads a parameter",
               },
            },
         }),
      );
      expect(summary?.items[0]).toEqual({
         name: "daily",
         kind: "materialize",
         queries: ["daily"],
         sourceID: "daily@m.malloy",
         modelPath: "m.malloy",
         tier: "database",
         mode: "local",
         state: "refused",
         serves: "not_judged",
         reason: "free_parameter",
         message: "reads a parameter",
      });
   });

   it("lists a stored source refused over an extract's reader as refused and answered from the extract", () => {
      const refusal = {
         name: "recent",
         sourceID: "recent@m.malloy",
         modelPath: "m.malloy",
         tier: "database",
         origin: "materialize",
         reason: "extract_reader_stored",
         message: "reads an extract's reader",
      } as const;
      const summary = materializationSummary(
         input(
            { sources: {}, refusedSources: { "recent@m.malloy": refusal } },
            {
               verdicts: [
                  verdict({
                     sourceName: "recent",
                     sourceID: "recent@m.malloy",
                     verdict: "extract",
                     message: "answered from the extract",
                  }),
               ],
            },
         ),
      );
      expect(summary?.items[0]).toMatchObject({
         state: "refused",
         serves: "extract",
         reason: "extract_reader_stored",
      });
      // Not answered from a table of its own, so the digest names it, as
      // answered from the extract rather than live.
      expect(materializationDigest(summary!).notServed).toEqual([
         expect.objectContaining({ name: "recent", serves: "extract" }),
      ]);
   });

   it("lists a source the bind refuses as refused", () => {
      const orders = source({ name: "orders" });
      const summary = materializationSummary(
         input(
            { sources: { [orders.sourceID]: orders } },
            {
               verdicts: [
                  verdict({
                     sourceID: orders.sourceID,
                     verdict: "live",
                     reason: "refused",
                  }),
               ],
            },
         ),
      );
      expect(summary?.items[0]).toMatchObject({
         state: "refused",
         serves: "not_judged",
         reason: "refused",
      });
   });

   it("names a persisted view by its view and source, and a rollup by its base and grain", () => {
      const view = source({
         name: "orders__by_region__view",
         sourceID: "orders__by_region__view@m.persist-view.malloy",
         origin: "view",
      });
      const rollup = source({
         name: "orders__rollup_1",
         origin: "rollup",
         preaggregate: {
            baseSourceName: "orders",
            grainDimensions: ["region"],
         } as Source["preaggregate"],
      });
      const summary = materializationSummary({
         ...input({
            sources: { [view.sourceID]: view, [rollup.sourceID]: rollup },
         }),
         plan: {
            plan: {
               graphs: [],
               sources: { [view.sourceID]: view, [rollup.sourceID]: rollup },
            },
            persistedViews: {
               [view.sourceID]: { sourceName: "orders", viewName: "by_region" },
            },
            refusedRollups: {},
         },
      });
      expect(summary?.items[0]).toMatchObject({
         name: "by_region",
         kind: "view",
         source: "orders",
         queries: ["orders -> by_region"],
         serves: "not_judged",
      });
      expect(summary?.items[1]).toMatchObject({
         name: "orders__rollup_1",
         kind: "rollup",
         source: "orders",
         grain: ["region"],
         queries: ["orders"],
      });
   });

   it("reads a recorded failure as failed, ahead of a bound older table", () => {
      const orders = source({ name: "orders" });
      const summary = materializationSummary(
         input(
            { sources: { [orders.sourceID]: orders } },
            {
               verdicts: [verdict({ sourceID: orders.sourceID })],
               bound: {
                  database: { addr_orders: { tableName: "orders_t" } },
               },
               failures: { addr_orders: { reason: "out of disk" } },
            },
         ),
      );
      expect(summary?.items[0]).toMatchObject({
         state: "failed",
         serves: "serves",
         reason: "build_failed",
         message: "The last build of it failed: out of disk",
      });
   });

   it("reads an item awaiting its build as served after the build, and a failed one with nothing bound as live", () => {
      const orders = source({ name: "orders" });
      const awaiting = verdict({
         sourceID: orders.sourceID,
         verdict: "awaiting_build",
      });
      const plan = { sources: { [orders.sourceID]: orders } };
      expect(
         materializationSummary(input(plan, { verdicts: [awaiting] }))
            ?.items[0],
      ).toMatchObject({ state: "awaiting_build", serves: "after_build" });
      expect(
         materializationSummary(
            input(plan, {
               verdicts: [awaiting],
               notFound: new Set([orders.sourceID]),
            }),
         )?.items[0],
      ).toMatchObject({
         state: "awaiting_build",
         serves: "after_build",
         message: expect.stringMatching(
            /orders.*publish the version again and build it/s,
         ),
      });
      expect(
         materializationSummary(
            input(plan, {
               verdicts: [awaiting],
               failures: { addr_orders: { reason: "boom" } },
            }),
         )?.items[0],
      ).toMatchObject({ state: "failed", serves: "live" });
   });

   it("counts an item a build skips as not_buildable, never awaiting_build", () => {
      for (const reason of [
         "connection_cannot_hold_table",
         "materialization_off",
      ] as const) {
         const orders = source({ name: "orders" });
         const summary = materializationSummary(
            input(
               { sources: { [orders.sourceID]: orders } },
               {
                  verdicts: [
                     verdict({
                        sourceID: orders.sourceID,
                        verdict: "live",
                        reason,
                     }),
                  ],
               },
            ),
         );
         expect(summary?.items[0]).toMatchObject({
            state: "not_buildable",
            serves: "live",
            reason,
         });
         expect(summary?.counts.not_buildable).toBe(1);
      }
      // A live verdict a build does not decide (nothing reaches it) still builds.
      const orders = source({ name: "orders" });
      expect(
         materializationSummary(
            input(
               { sources: { [orders.sourceID]: orders } },
               {
                  verdicts: [
                     verdict({
                        sourceID: orders.sourceID,
                        verdict: "live",
                        reason: "unreachable",
                     }),
                  ],
               },
            ),
         )?.items[0],
      ).toMatchObject({ state: "awaiting_build", serves: "live" });
   });

   it("names in the digest only the items its caller may see, and counts the rest", () => {
      const a = source({ name: "a" });
      const b = source({ name: "b" });
      const summary = materializationSummary(
         input({ sources: { [a.sourceID]: a, [b.sourceID]: b } }),
      )!;
      const digest = materializationDigest(
         summary,
         (item) => item.name === "a",
      );
      expect(digest.notServed.map((item) => item.name)).toEqual(["a"]);
      expect(digest.hiddenNotServed).toBe(1);
      expect(digest.counts.awaiting_build).toBe(2);
   });
});
