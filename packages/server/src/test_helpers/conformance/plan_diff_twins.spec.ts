// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The twins that prove E11 and E12: the text rewriters, and the comparisons
 * a plan-diff makes against each twin's plan.
 */

import { describe, expect, it } from "bun:test";
import { incrementalTwinRows, rollupTwinDifferences } from "./plan_diff";
import { incrementalTwinText, rollupTwinText } from "./plan_diff_twins";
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
               '  #@ preaggregate grain="region, order_date" storage="lake"',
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
