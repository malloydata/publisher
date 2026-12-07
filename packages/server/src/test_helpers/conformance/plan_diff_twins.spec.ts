// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The twins that prove E11 and E12: the text rewriters, and the comparisons
 * a plan-diff makes against each twin's plan.
 */

import { describe, expect, it } from "bun:test";
import {
   incrementalTwinRows,
   rollupTwinDifferences,
   strippedBaseRows,
} from "./plan_diff";
import {
   incrementalTwinText,
   preaggregateStrippedText,
   rollupTwinText,
} from "./plan_diff_twins";
import type { PlanSnapshot, SnapshotSource } from "./plan_snapshot";

const ADDR = "a".repeat(64);

function source(over: Partial<SnapshotSource> = {}): SnapshotSource {
   return {
      name: "s",
      origin: "persist",
      kind: "persist",
      modelPath: "m.malloy",
      sourceEntityId: ADDR,
      compilerKey: ADDR,
      sql: "SELECT 1",
      annotationFields: {},
      freshness: null,
      refresh: null,
      dependsOn: [],
      ...over,
   };
}

function snapshot(over: Partial<PlanSnapshot> = {}): PlanSnapshot {
   return {
      publisherVersion: "0.0.0",
      persistLeg: "v2",
      loadFailed: false,
      planUnavailable: false,
      sources: {},
      refused: {},
      omittedSources: [],
      omittedFiles: [],
      findings: [],
      ...over,
   };
}

describe("rollupTwinText", () => {
   it("writes each #@ preaggregate line as its #(rollup) line, keys kept", () => {
      expect(
         rollupTwinText(
            [
               '  #@ preaggregate grain=["region", "order_date"] storage="lake"',
               '  #@ persist preaggregate grain="c"',
               '  #@ preaggregate grain="c" freshness=1h',
               "  measure: total is amount.sum()",
               '#@ persist name="x"',
            ].join("\n"),
         ),
      ).toBe(
         [
            '  #(rollup) grain=["region", "order_date"] storage="lake"',
            '  #(rollup) persist grain=["c"]',
            '  #(rollup) grain=["c"] freshness=1h',
            "  measure: total is amount.sum()",
            '#@ persist name="x"',
         ].join("\n"),
      );
   });

   it("has no twin for a clearing line or the nested form", () => {
      expect(
         rollupTwinText('#@ preaggregate grain="a"\n#@ -preaggregate'),
      ).toBe(undefined);
      expect(rollupTwinText('#@ preaggregate { grain="a" }')).toBe(undefined);
   });
});

describe("incrementalTwinText", () => {
   it("drops the incremental keys above the named sources only", () => {
      const text = [
         '#@ persist refresh="incremental" storage=lake merge_key="a"',
         "source: q(p::number) is t -> { group_by: a }",
         '#@ persist refresh="incremental" watermark="a"',
         "source: r is t -> { group_by: a }",
      ].join("\n");
      expect(incrementalTwinText(text, new Set(["q"]))).toBe(
         [
            "#@ persist storage=lake",
            "source: q(p::number) is t -> { group_by: a }",
            '#@ persist refresh="incremental" watermark="a"',
            "source: r is t -> { group_by: a }",
         ].join("\n"),
      );
   });
});

describe("the twin comparisons", () => {
   const rollup = source({
      name: "orders__rollup__region__1",
      origin: "rollup",
   });
   const deprecation = {
      code: "deprecated-preaggregate-annotation",
      subject: "orders",
      message: "Measure `total` uses `#@ preaggregate`",
      tier: "deprecated",
   };

   it("E11: proven when the candidate plans as its #(rollup) twin, the deprecation warning aside", () => {
      const twin = snapshot({ sources: { "r@<pkg>/m.malloy": rollup } });
      const candidate = snapshot({
         sources: { "r@<pkg>/m.malloy": rollup },
         findings: [deprecation],
      });
      expect(rollupTwinDifferences(twin, candidate)).toEqual([]);
      // An extra grain the twin does not plan is a difference.
      const extra = rollupTwinDifferences(twin, {
         ...candidate,
         sources: {
            ...candidate.sources,
            "x@<pkg>/m.malloy": source({
               name: "orders__rollup__category__2",
               origin: "rollup",
            }),
         },
      });
      expect(extra.map((r) => [r.sourceID, r.class])).toEqual([
         ["x@<pkg>/m.malloy", "unexpected"],
      ]);
   });

   it("E12: every other source is still compared with the base's plan", () => {
      const base = snapshot({
         persistLeg: "v1",
         sources: { "other@<pkg>/m.malloy": source({ name: "other" }) },
         refused: {
            "q@<pkg>/m.malloy": { name: "q", reason: "free_parameter" },
         },
      });
      const same = snapshot({
         sources: { "other@<pkg>/m.malloy": source({ name: "other" }) },
         refused: {
            "q@<pkg>/m.malloy": { name: "q", reason: "free_parameter" },
         },
      });
      expect(incrementalTwinRows(base, same)).toEqual([]);
      const moved = snapshot({
         ...same,
         sources: {
            "other@<pkg>/m.malloy": source({ name: "other", sql: "SELECT 2" }),
         },
      });
      expect(incrementalTwinRows(base, moved).map((r) => r.sourceID)).toEqual([
         "other@<pkg>/m.malloy",
      ]);
   });
});

describe("E11's base twin: a base that failed only on the dropped rules", () => {
   it("drops every #@ preaggregate line, and no other", () => {
      expect(
         preaggregateStrippedText(
            [
               '#@ persist name="t"',
               "source: q is t -> { group_by: a }",
               "source: o is t extend {",
               '  #@ preaggregate grain="a" storage="la\\"ke"',
               "  #@ -preaggregate",
               '  #@ persist preaggregate grain="a"',
               "  measure: total is amount.sum()",
               "}",
            ].join("\n"),
         ),
      ).toBe(
         [
            '#@ persist name="t"',
            "source: q is t -> { group_by: a }",
            "source: o is t extend {",
            "  measure: total is amount.sum()",
            "}",
         ].join("\n"),
      );
   });

   const persist = source({ name: "q" });
   const rollup = source({
      name: "orders__rollup__region__1",
      origin: "rollup",
   });
   const deprecation = {
      code: "deprecated-preaggregate-annotation",
      subject: "orders",
      message: "Measure `total` uses `#@ preaggregate`",
      tier: "deprecated",
   };
   const baseTwin = snapshot({
      persistLeg: "v1",
      sources: { "q@<pkg>/m.malloy": persist },
   });
   const candidate = snapshot({
      sources: { "q@<pkg>/m.malloy": persist, "r@<pkg>/m.malloy": rollup },
      findings: [deprecation],
      preaggregateMeasures: ["orders.total"],
   });

   it("compares every source but a rollup, the deprecation warning aside", () => {
      expect(strippedBaseRows(baseTwin, candidate)).toEqual([]);
      // A base left with nothing to plan has no build plan: no sources.
      const empty = snapshot({ persistLeg: "v1", planUnavailable: true });
      const onlyRollup = snapshot({
         sources: { "r@<pkg>/m.malloy": rollup },
         findings: [deprecation],
         preaggregateMeasures: ["orders.total"],
      });
      expect(strippedBaseRows(empty, onlyRollup)).toEqual([]);
      // A rollup's placement advisory, raised on its base, is the rollup
      // twin's too.
      const advised = snapshot({
         ...onlyRollup,
         sources: {
            "r@<pkg>/m.malloy": source({
               name: "orders__rollup__region__1",
               origin: "rollup",
               rollupOf: { base: "orders", grain: ["region"] },
            }),
         },
         findings: [
            ...onlyRollup.findings,
            {
               code: "materialization-storage-mode",
               subject: "orders",
               message:
                  'Measures of `orders` pre-aggregated at grain (region) declare storage="lake"',
               tier: "warn",
            },
         ],
      });
      expect(strippedBaseRows(empty, advised)).toEqual([]);
      // A storage= base's own advisory of the same code, on its own name,
      // is still compared: it is not its rollup's.
      const advisory = (message: string) => ({
         code: "materialization-storage-mode",
         subject: "orders",
         message,
         tier: "warn",
      });
      const own = 'Source `orders` declares storage="lake"';
      const baseOwn = snapshot({
         ...empty,
         findings: [advisory(own)],
      });
      const changedOwn = snapshot({
         ...advised,
         findings: [
            ...advised.findings,
            advisory('Source `orders` declares storage="lake2"'),
         ],
      });
      expect(
         strippedBaseRows(baseOwn, changedOwn).map((r) => r.detail),
      ).toEqual([
         expect.stringContaining(
            `finding on the base only: [materialization-storage-mode] ${own}`,
         ),
         expect.stringContaining('declares storage="lake2"'),
      ]);
      expect(strippedBaseRows(empty, candidate).map((r) => r.sourceID)).toEqual(
         ["q@<pkg>/m.malloy"],
      );
   });

   it("a non-rollup source that moved surfaces as unexpected", () => {
      const moved = strippedBaseRows(baseTwin, {
         ...candidate,
         sources: {
            ...candidate.sources,
            "q@<pkg>/m.malloy": source({ name: "q", sql: "SELECT 2" }),
         },
      });
      expect(moved.map((r) => [r.sourceID, r.class])).toEqual([
         ["q@<pkg>/m.malloy", "unexpected"],
      ]);
      // And one the candidate alone plans.
      const added = strippedBaseRows(baseTwin, {
         ...candidate,
         sources: {
            ...candidate.sources,
            "x@<pkg>/m.malloy": source({ name: "x" }),
         },
      });
      expect(added.map((r) => r.sourceID)).toEqual(["x@<pkg>/m.malloy"]);
   });
});
