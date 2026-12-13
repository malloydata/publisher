// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { contractFor } from "../../../test_helpers/contract_fixture";
import { describe, expect, it } from "bun:test";
import {
   compiledWith,
   fakeSource,
} from "../../../test_helpers/materialization_test_fixtures";
import type { BuildPlan, ManifestEntry } from "../domain/types";
import {
   declaredFreshnessIndex,
   pastDeclaredWindow,
   stampDataAsOf,
   stampDeclaredFreshness,
} from "./freshness_stamp";
import { deriveSelfInstructions } from "./run_instructions";

/**
 * A standalone run's freshness stamping: each table's declared window and
 * fallback on its entry, anchored at the instant its data is as of, so a
 * standalone server ages a table as a host's manifest would have it aged.
 */

const STARTED = new Date("2026-11-16T12:00:00.000Z");

/** A plan whose sources declare `freshness`, with `dependsOn` edges. */
function planOf(
   sources: Record<
      string,
      {
         address: string;
         freshness?: {
            window?: string;
            fallback?: "live" | "refuse";
         };
         dependsOn?: string[];
      }
   >,
): Pick<BuildPlan, "sources" | "graphs"> {
   return {
      sources: Object.fromEntries(
         Object.entries(sources).map(([sourceID, s]) => [
            sourceID,
            {
               name: sourceID,
               sourceID,
               sourceEntityId: s.address,
               freshness: s.freshness ?? null,
            },
         ]),
      ) as unknown as BuildPlan["sources"],
      graphs: [
         {
            connectionName: "duckdb",
            nodes: [
               Object.entries(sources).map(([sourceID, s]) => ({
                  sourceID,
                  dependsOn: s.dependsOn ?? [],
               })),
            ],
         },
      ],
   };
}

function entry(address: string, extra: Partial<ManifestEntry> = {}) {
   return {
      sourceEntityId: address,
      physicalTableName: `t_${address}`,
      connectionName: "duckdb",
      ...extra,
   } as ManifestEntry;
}

describe("declaredFreshnessIndex", () => {
   it("reads each table's declared window in seconds and its fallback", () => {
      const index = declaredFreshnessIndex(
         planOf({
            a: {
               address: "A",
               freshness: { window: "2h", fallback: "refuse" },
            },
            b: { address: "B" },
         }),
      );
      expect(index.factsAt("A")).toEqual({
         freshnessWindowSeconds: 7200,
         freshnessFallback: "refuse",
      });
      expect(index.factsAt("B")).toBeUndefined();
   });

   it("gives a table two sources share the narrowest window, and refuse only when every one says it", () => {
      const index = declaredFreshnessIndex(
         planOf({
            a: {
               address: "A",
               freshness: { window: "1d", fallback: "refuse" },
            },
            b: { address: "A", freshness: { window: "30m", fallback: "live" } },
         }),
      );
      expect(index.factsAt("A")).toEqual({
         freshnessWindowSeconds: 1800,
         freshnessFallback: "live",
      });
   });

   it("names the tables a table is built from, by content address", () => {
      const index = declaredFreshnessIndex(
         planOf({
            base: { address: "A" },
            down: { address: "B", dependsOn: ["base"] },
         }),
      );
      expect(index.upstreamsOf("B")).toEqual(["A"]);
      expect(index.upstreamsOf("A")).toEqual([]);
   });
});

describe("pastDeclaredWindow", () => {
   const facts = { freshnessWindowSeconds: 3600 };
   it("is past only when the anchor is older than the window", () => {
      const inside = new Date(STARTED.getTime() - 1800_000).toISOString();
      const outside = new Date(STARTED.getTime() - 7200_000).toISOString();
      expect(pastDeclaredWindow({ dataAsOf: inside }, facts, STARTED)).toBe(
         false,
      );
      expect(pastDeclaredWindow({ dataAsOf: outside }, facts, STARTED)).toBe(
         true,
      );
   });

   it("is past for a windowed table with no anchor, and never without a window", () => {
      expect(pastDeclaredWindow({}, facts, STARTED)).toBe(true);
      expect(pastDeclaredWindow({}, undefined, STARTED)).toBe(false);
      expect(
         pastDeclaredWindow({}, { freshnessFallback: "live" }, STARTED),
      ).toBe(false);
   });
});

describe("stampDeclaredFreshness", () => {
   it("stamps a built table with its declaration, anchored at the run's start", () => {
      const index = declaredFreshnessIndex(
         planOf({ a: { address: "A", freshness: { window: "24h" } } }),
      );
      const stamped = stampDeclaredFreshness(
         { A: entry("A") },
         index,
         new Set(),
         STARTED,
      );
      expect(stamped.A).toEqual({
         ...entry("A"),
         dataAsOf: STARTED.toISOString(),
         freshnessWindowSeconds: 86_400,
      });
   });

   it("keeps a carried table's anchor and gives it the window declared now", () => {
      const earlier = "2026-11-16T10:00:00.000Z";
      const index = declaredFreshnessIndex(
         planOf({
            a: {
               address: "A",
               freshness: { window: "3h", fallback: "refuse" },
            },
         }),
      );
      const stamped = stampDeclaredFreshness(
         {
            A: entry("A", {
               dataAsOf: earlier,
               freshnessWindowSeconds: 60,
               freshnessFallback: "live",
            }),
         },
         index,
         new Set(["A"]),
         STARTED,
      );
      expect(stamped.A).toMatchObject({
         dataAsOf: earlier,
         freshnessWindowSeconds: 10_800,
         freshnessFallback: "refuse",
      });
   });

   it("anchors a table built over a carried one at the older anchor", () => {
      const earlier = "2026-11-16T09:30:00.000Z";
      const index = declaredFreshnessIndex(
         planOf({
            base: { address: "A", freshness: { window: "24h" } },
            mid: { address: "B", dependsOn: ["base"] },
            down: {
               address: "C",
               freshness: { window: "24h" },
               dependsOn: ["mid"],
            },
         }),
      );
      const stamped = stampDeclaredFreshness(
         {
            A: entry("A", {
               dataAsOf: earlier,
               freshnessWindowSeconds: 86_400,
            }),
            B: entry("B"),
            C: entry("C"),
         },
         index,
         new Set(["A"]),
         STARTED,
      );
      // Through an undeclared table, which itself carries no facts but its
      // anchor.
      expect(stamped.B).toEqual(entry("B", { dataAsOf: earlier }));
      expect(stamped.C.dataAsOf).toBe(earlier);
   });

   it("anchors a windowed table built over a carried table of unknown age at the epoch, never at the run's start", () => {
      const index = declaredFreshnessIndex(
         planOf({
            base: { address: "A" },
            down: {
               address: "B",
               freshness: { window: "1h" },
               dependsOn: ["base"],
            },
         }),
      );
      const stamped = stampDeclaredFreshness(
         { A: entry("A"), B: entry("B") },
         index,
         new Set(["A"]),
         STARTED,
      );
      expect(stamped.B.dataAsOf).toBe(new Date(0).toISOString());
   });

   it("anchors a rollup at its base's anchor when it read the base's table", () => {
      const earlier = "2026-11-16T11:00:00.000Z";
      const index = declaredFreshnessIndex(
         planOf({
            base: { address: "A", freshness: { window: "1d" } },
            rollup: { address: "R", freshness: { window: "2h" } },
         }),
      );
      const stamped = stampDeclaredFreshness(
         { A: entry("A", { dataAsOf: earlier }), R: entry("R") },
         index,
         new Set(["A"]),
         STARTED,
         new Map([["R", ["A"]]]),
      );
      expect(stamped.R.dataAsOf).toBe(earlier);
   });

   it("clears the facts of a table that no longer declares any", () => {
      const index = declaredFreshnessIndex(planOf({ a: { address: "A" } }));
      const stamped = stampDeclaredFreshness(
         {
            A: entry("A", {
               dataAsOf: "2026-11-16T10:00:00.000Z",
               freshnessWindowSeconds: 60,
               freshnessFallback: "live",
            }),
         },
         index,
         new Set(["A"]),
         STARTED,
      );
      expect(stamped.A).toEqual(
         entry("A", { dataAsOf: "2026-11-16T10:00:00.000Z" }),
      );
   });

   it("anchors every database entry whether or not it declares a window, keeping a carried one's anchor", () => {
      const index = declaredFreshnessIndex(
         planOf({ a: { address: "A" }, b: { address: "B" } }),
      );
      const stamped = stampDeclaredFreshness(
         {
            A: entry("A"),
            B: entry("B", { dataAsOf: "2026-11-16T10:00:00.000Z" }),
         },
         index,
         new Set(["B"]),
         STARTED,
      );
      expect(stamped.A).toEqual(
         entry("A", { dataAsOf: STARTED.toISOString() }),
      );
      expect(stamped.B).toEqual(
         entry("B", { dataAsOf: "2026-11-16T10:00:00.000Z" }),
      );
   });

   it("keeps the anchor of a table an earlier run built, so a later extract over it reads its age", () => {
      // The first run builds A, which declares nothing and no extract reads
      // yet; the next run carries it unchanged.
      const index = declaredFreshnessIndex(planOf({ a: { address: "A" } }));
      const first = stampDeclaredFreshness(
         { A: entry("A") },
         index,
         new Set(),
         STARTED,
      );
      const later = new Date("2026-11-17T12:00:00.000Z");
      const next = stampDeclaredFreshness(first, index, new Set(["A"]), later);
      expect(next.A.dataAsOf).toBe(STARTED.toISOString());
   });

   it("anchors a carried entry with no anchor at the epoch, never newer than its data", () => {
      const index = declaredFreshnessIndex(planOf({ a: { address: "A" } }));
      const stamped = stampDeclaredFreshness(
         { A: entry("A") },
         index,
         new Set(["A"]),
         STARTED,
      );
      expect(stamped.A.dataAsOf).toBe("1970-01-01T00:00:00.000Z");
   });
});

describe("a standalone run's carry-forward", () => {
   const compiled = compiledWith(
      {
         s1: fakeSource({ name: "s1", sourceEntityId: "b1aaaaaaaaaaaaaa" }),
         s2: fakeSource({ name: "s2", sourceEntityId: "b2bbbbbbbbbbbbbb" }),
      },
      [["s1", "s2"]],
   );
   const prior = (address: string, name: string, dataAsOf?: string) => ({
      sourceEntityId: address,
      physicalTableName: name,
      contract: contractFor(),
      connectionName: "duckdb",
      ...(dataAsOf ? { dataAsOf } : {}),
   });

   it("rebuilds a table past its declared window and carries the rest", () => {
      const old = new Date(STARTED.getTime() - 7200_000).toISOString();
      const recent = new Date(STARTED.getTime() - 60_000).toISOString();
      const index = declaredFreshnessIndex(
         planOf({
            s1: { address: "b1aaaaaaaaaaaaaa", freshness: { window: "1h" } },
            s2: { address: "b2bbbbbbbbbbbbbb", freshness: { window: "1h" } },
         }),
      );
      const { instructions, carried } = deriveSelfInstructions(
         compiled,
         undefined,
         {
            b1aaaaaaaaaaaaaa: prior("b1aaaaaaaaaaaaaa", "s1", old),
            b2bbbbbbbbbbbbbb: prior("b2bbbbbbbbbbbbbb", "s2", recent),
         },
         undefined,
         undefined,
         {
            pastWindow: (address, p) =>
               pastDeclaredWindow(p, index.factsAt(address), STARTED),
         },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([
         "b1aaaaaaaaaaaaaa",
      ]);
      expect(Object.keys(carried)).toEqual(["b2bbbbbbbbbbbbbb"]);
   });

   it("carries every unchanged table when none declares a window", () => {
      const { instructions, carried } = deriveSelfInstructions(
         compiled,
         undefined,
         {
            b1aaaaaaaaaaaaaa: prior("b1aaaaaaaaaaaaaa", "s1"),
            b2bbbbbbbbbbbbbb: prior("b2bbbbbbbbbbbbbb", "s2"),
         },
         undefined,
         undefined,
         {
            pastWindow: (address, p) =>
               pastDeclaredWindow(
                  p,
                  declaredFreshnessIndex(
                     planOf({
                        s1: { address: "b1aaaaaaaaaaaaaa" },
                        s2: { address: "b2bbbbbbbbbbbbbb" },
                     }),
                  ).factsAt(address),
                  STARTED,
               ),
         },
      );
      expect(instructions).toEqual([]);
      expect(Object.keys(carried).sort()).toEqual([
         "b1aaaaaaaaaaaaaa",
         "b2bbbbbbbbbbbbbb",
      ]);
   });

   it("never carries a table stored as of its build: its build reads the current time", () => {
      const nowReading = compiledWith(
         {
            s1: fakeSource({
               name: "s1",
               sourceEntityId: "b1aaaaaaaaaaaaaa",
               sourceDef: {
                  type: "query_source",
                  query: {
                     structRef: { type: "table", fields: [] },
                     pipeline: [
                        {
                           type: "project",
                           filterList: [
                              {
                                 node: "filterCondition",
                                 code: "ts > now",
                                 e: {
                                    node: ">",
                                    kids: {
                                       left: { node: "field", path: ["ts"] },
                                       right: { node: "now" },
                                    },
                                 },
                              },
                           ],
                        },
                     ],
                  },
               },
            }),
            s2: fakeSource({ name: "s2", sourceEntityId: "b2bbbbbbbbbbbbbb" }),
         },
         [["s1", "s2"]],
      );
      const { instructions, carried } = deriveSelfInstructions(
         {
            ...nowReading,
            asOfBuild: { s1: { name: "s1", reads: [] } },
            // No access decision reads it, so the gate builds it.
            accessReads: [],
         },
         undefined,
         {
            b1aaaaaaaaaaaaaa: prior("b1aaaaaaaaaaaaaa", "s1"),
            b2bbbbbbbbbbbbbb: prior("b2bbbbbbbbbbbbbb", "s2"),
         },
      );
      expect(instructions.map((i) => i.sourceEntityId)).toEqual([
         "b1aaaaaaaaaaaaaa",
      ]);
      expect(Object.keys(carried)).toEqual(["b2bbbbbbbbbbbbbb"]);
   });
});

describe("an extract's entry, stamped by the one rule (divergence 5)", () => {
   it("carries its window, its fixed refuse fallback and its declared max, and keeps its own dataAsOf", () => {
      const index = declaredFreshnessIndex(planOf({}), [
         {
            sourceEntityId: "X",
            freshnessWindow: "1h",
            freshnessMaxSeconds: 7200,
         },
      ]);
      const built = {
         ...entry("X"),
         extract: {
            target: "lake.x",
            address: "X",
            generation: 1,
            snapshot: 1,
         },
         dataAsOf: "2026-11-15T00:00:00.000Z",
      } as ManifestEntry;
      const stamped = stampDeclaredFreshness(
         { X: built },
         index,
         new Set(),
         STARTED,
      );
      expect(stamped.X).toEqual({
         ...built,
         freshnessWindowSeconds: 3600,
         freshnessFallback: "refuse",
         freshnessMaxSeconds: 7200,
      });
   });
});

describe("stampDataAsOf", () => {
   it("stamps a host's run's database entries with their anchor and nothing else", () => {
      const index = declaredFreshnessIndex(
         planOf({
            a: { address: "A", freshness: { window: "1h" } },
            b: { address: "B" },
         }),
      );
      const extract = {
         ...entry("X"),
         extract: {
            target: "lake.x",
            address: "X",
            generation: 1,
            snapshot: 1,
         },
         dataAsOf: "2026-11-15T00:00:00.000Z",
      } as ManifestEntry;
      const stamped = stampDataAsOf(
         {
            A: entry("A"),
            B: entry("B", { dataAsOf: "2026-11-16T10:00:00.000Z" }),
            X: extract,
         },
         index,
         new Set(["B"]),
         STARTED,
      );
      expect(stamped.A).toEqual(
         entry("A", { dataAsOf: STARTED.toISOString() }),
      );
      expect(stamped.B).toEqual(
         entry("B", { dataAsOf: "2026-11-16T10:00:00.000Z" }),
      );
      expect(stamped.X).toBe(extract);
   });

   it("anchors a carried entry whose host reference names no anchor at the epoch", () => {
      // Never newer than its data: a `refuse` table over it reads as expired
      // and refuses, rather than serve rows of unknown age as fresh.
      const stamped = stampDataAsOf(
         { A: entry("A") },
         declaredFreshnessIndex(planOf({ a: { address: "A" } })),
         new Set(["A"]),
         STARTED,
      );
      expect(stamped.A.dataAsOf).toBe("1970-01-01T00:00:00.000Z");
   });
});

describe("a failed build's error entry", () => {
   // It describes no table, so it carries no anchor; a binder skips it.
   const failed = entry("A", { error: "the build failed" });
   const index = declaredFreshnessIndex(
      planOf({ a: { address: "A", freshness: { window: "1h" } } }),
   );

   it("is not stamped by a standalone run", () => {
      const stamped = stampDeclaredFreshness(
         { A: failed },
         index,
         new Set(),
         STARTED,
      );
      expect(stamped.A.dataAsOf).toBeUndefined();
      expect(stamped.A.freshnessWindowSeconds).toBeUndefined();
   });

   it("is not stamped by a host's run", () => {
      const stamped = stampDataAsOf({ A: failed }, index, new Set(), STARTED);
      expect(stamped.A.dataAsOf).toBeUndefined();
   });
});
