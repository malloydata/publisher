// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { QueryMaterializer } from "@malloydata/malloy";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { resetMaterializationTelemetryForTesting } from "../../materialization_metrics";
import {
   startMetricsHarness,
   type MetricsHarness,
} from "../../test_helpers/metrics_harness";
import {
   recordRouteDenied,
   recordVariantRouting,
   routeQuery,
   type Variant,
} from "./query_router";

const runnable = (name: string) => ({ name }) as unknown as QueryMaterializer;

function variant(
   kind: Variant["kind"],
   outcome: "answers" | "misses" | "inapplicable",
   calls: string[],
): Variant<string> {
   return {
      kind,
      applicable: outcome !== "inapplicable",
      attempt: async () => {
         calls.push(`attempt:${kind}`);
         if (outcome === "misses") throw new Error(`${kind} cannot answer`);
         return { runnable: runnable(kind), extra: `${kind}-extra` };
      },
      onSkip: () => {
         calls.push(`skip:${kind}`);
      },
   };
}

describe("routeQuery", () => {
   it("takes the first candidate that answers, and tries nothing after it", async () => {
      const calls: string[] = [];
      const decision = await routeQuery(
         [
            variant("served", "answers", calls),
            variant("rollup", "answers", calls),
         ],
         async () => false,
      );
      expect(decision).toMatchObject({
         served: "variant",
         kind: "served",
         extra: "served-extra",
      });
      expect(calls).toEqual(["attempt:served"]);
      expect(decision.considered).toEqual([
         { kind: "served", outcome: "used" },
      ]);
   });

   it("falls through a miss to the next candidate, recording why", async () => {
      const calls: string[] = [];
      const decision = await routeQuery(
         [
            variant("served", "misses", calls),
            variant("rollup", "answers", calls),
         ],
         async () => false,
      );
      expect(decision).toMatchObject({ served: "variant", kind: "rollup" });
      expect(calls).toEqual([
         "attempt:served",
         "skip:served",
         "attempt:rollup",
      ]);
      expect(decision.considered).toEqual([
         {
            kind: "served",
            outcome: "skipped",
            reason: "does_not_answer",
            detail: "served cannot answer",
         },
         { kind: "rollup", outcome: "used" },
      ]);
   });

   it("answers live when no candidate answers", async () => {
      const calls: string[] = [];
      const decision = await routeQuery(
         [
            variant("served", "misses", calls),
            variant("rollup", "misses", calls),
         ],
         async () => false,
      );
      expect(decision.served).toBe("live");
      expect(decision.considered.map((c) => c.reason)).toEqual([
         "does_not_answer",
         "does_not_answer",
      ]);
   });

   it("skips every candidate behind a row-level gate without compiling any", async () => {
      const calls: string[] = [];
      const decision = await routeQuery(
         [
            variant("served", "answers", calls),
            variant("rollup", "answers", calls),
         ],
         async () => true,
      );
      expect(decision.served).toBe("live");
      expect(calls).toEqual([]);
      expect(decision.considered.map((c) => c.reason)).toEqual([
         "row_level_gate",
         "row_level_gate",
      ]);
   });

   it("lets a candidate that keeps the contracts past an entry-point gate only", async () => {
      for (const [veto, expected] of [
         ["entry_point", ["row_level_gate", undefined]],
         [true, ["row_level_gate", "row_level_gate"]],
      ] as const) {
         const calls: string[] = [];
         const decision = await routeQuery(
            [
               variant("served", "answers", calls),
               { ...variant("served", "answers", calls), keepsContracts: true },
            ],
            async () => veto,
         );
         expect(decision.considered.map((c) => c.reason)).toEqual([
            ...expected,
         ]);
         expect(decision.served).toBe(veto === true ? "live" : "variant");
      }
   });

   it("narrows keeping the contracts per answer: an answer the candidate does not keep them for is skipped past an entry-point gate", async () => {
      const narrowed = (keeps: boolean) => ({
         ...variant("served", "answers", []),
         keepsContracts: true,
         keepsContractsFor: (extra: string) =>
            keeps && extra === "served-extra",
      });
      const skipped = await routeQuery(
         [narrowed(false), variant("rollup", "answers", [])],
         async () => "entry_point",
      );
      expect(skipped.served).toBe("live");
      expect(skipped.considered).toEqual([
         { kind: "served", outcome: "skipped", reason: "row_level_gate" },
         { kind: "rollup", outcome: "skipped", reason: "row_level_gate" },
      ]);
      const kept = await routeQuery(
         [narrowed(true)],
         async () => "entry_point",
      );
      expect(kept.served === "variant" && kept.pastEntryPointGate).toBe(true);
      // Ungated, the narrowing is never asked: every answer is used.
      const ungated = await routeQuery([narrowed(false)], async () => false);
      expect(ungated.served).toBe("variant");
   });

   it("marks an answer let past an entry-point gate, so governing it re-proves the gate", async () => {
      const served = {
         ...variant("served", "answers", []),
         keepsContracts: true,
      };
      const past = await routeQuery([served], async () => "entry_point");
      expect(past.served === "variant" && past.pastEntryPointGate).toBe(true);
      const ungated = await routeQuery([served], async () => false);
      expect(ungated.served === "variant" && ungated.pastEntryPointGate).toBe(
         undefined,
      );
   });

   it("asks about the gate once when a candidate applies, and never when none does", async () => {
      let asked = 0;
      const gate = async () => {
         asked++;
         return false;
      };
      await routeQuery(
         [variant("served", "misses", []), variant("rollup", "answers", [])],
         gate,
      );
      expect(asked).toBe(1);
      // An inapplicable candidate cannot route, so the gate's answer is moot.
      await routeQuery([variant("rollup", "inapplicable", [])], gate);
      expect(asked).toBe(1);
      const none = await routeQuery<string>([], gate);
      expect(asked).toBe(1);
      expect(none).toEqual({ served: "live", considered: [] });
   });

   it("skips an inapplicable candidate without attempting it", async () => {
      const calls: string[] = [];
      const decision = await routeQuery(
         [variant("rollup", "inapplicable", calls)],
         async () => false,
      );
      expect(calls).toEqual([]);
      expect(decision.considered).toEqual([
         { kind: "rollup", outcome: "skipped", reason: "not_applicable" },
      ]);
   });

   it("records a candidate's own explanation of its skip, and survives one that throws", async () => {
      const explained: Variant<string> = {
         ...variant("served", "misses", []),
         explain: () => ({ code: "rollup_missing_field", callerDetail: "x" }),
      };
      const broken: Variant<string> = {
         ...variant("rollup", "misses", []),
         explain: () => {
            throw new Error("boom");
         },
      };
      const decision = await routeQuery([explained, broken], async () => false);
      expect(decision.considered).toEqual([
         {
            kind: "served",
            outcome: "skipped",
            reason: "does_not_answer",
            detail: "served cannot answer",
            code: "rollup_missing_field",
            callerDetail: "x",
         },
         {
            kind: "rollup",
            outcome: "skipped",
            reason: "does_not_answer",
            detail: "rollup cannot answer",
         },
      ]);
   });
});

describe("routeQuery metrics", () => {
   let harness: MetricsHarness;
   beforeEach(async () => {
      harness = await startMetricsHarness();
      resetMaterializationTelemetryForTesting();
   });
   afterEach(async () => {
      resetMaterializationTelemetryForTesting();
      await harness.shutdown();
   });

   const count = (labels: Record<string, string>) =>
      harness.collectCounter("publisher_query_route_total", labels);

   it("times the choice by the leg that answered, and only when a leg applied", async () => {
      const duration = (leg: string) =>
         harness.collectHistogram("publisher_query_route_duration_ms", { leg });
      await routeQuery(
         [variant("served", "misses", []), variant("rollup", "answers", [])],
         async () => false,
      );
      await routeQuery([variant("view", "misses", [])], async () => false);
      await routeQuery(
         [variant("view", "inapplicable", [])],
         async () => false,
      );
      expect((await duration("rollup")).count).toBe(1);
      expect((await duration("live")).count).toBe(1);
      expect(
         (await harness.collectHistogram("publisher_query_route_duration_ms"))
            .count,
      ).toBe(2);
   });

   it("counts each candidate by leg, outcome and public reason", async () => {
      await routeQuery(
         [variant("served", "misses", []), variant("rollup", "answers", [])],
         async () => false,
      );
      // Unexplained, as the path report reads it.
      expect(
         await count({
            leg: "served",
            outcome: "skipped",
            reason: "MISSING_FIELD",
         }),
      ).toBe(1);
      expect(
         await count({ leg: "rollup", outcome: "used", reason: "NONE" }),
      ).toBe(1);
      expect(await count({ leg: "live" })).toBe(0);
   });

   it("counts an explained decline by its code's SkipReason", async () => {
      await routeQuery(
         [
            {
               ...variant("rollup", "misses", []),
               explain: () => ({ code: "rollup_grain_too_coarse" }),
            },
         ],
         async () => false,
      );
      expect(
         await count({
            leg: "rollup",
            outcome: "skipped",
            reason: "GRAIN_TOO_COARSE",
         }),
      ).toBe(1);
      expect(
         await count({ leg: "live", outcome: "used", reason: "NONE" }),
      ).toBe(1);
   });

   it("counts a chosen leg governance refused as denied", async () => {
      recordRouteDenied("rollup");
      expect(
         await count({ leg: "rollup", outcome: "denied", reason: "NONE" }),
      ).toBe(1);
      expect(await count({ leg: "live" })).toBe(0);
   });

   it("counts a chosen variant whose run failed as fallback READ_FAILED, answered live", async () => {
      const decision = await routeQuery(
         [variant("served", "answers", [])],
         async () => false,
         { recordMetrics: false },
      );
      recordVariantRouting(decision.considered, true);
      expect(
         await count({ leg: "served", outcome: "used", reason: "NONE" }),
      ).toBe(0);
      expect(
         await count({
            leg: "served",
            outcome: "fallback",
            reason: "READ_FAILED",
         }),
      ).toBe(1);
      expect(
         await count({ leg: "live", outcome: "used", reason: "NONE" }),
      ).toBe(1);
   });

   it("counts a query whose run read an extract as extract used, in place of live, beside the legs it considered", async () => {
      const missed = await routeQuery(
         [variant("served", "misses", [])],
         async () => false,
         { recordMetrics: false },
      );
      recordVariantRouting(missed.considered, false, true);
      recordVariantRouting([], false, true);
      const answered = await routeQuery(
         [variant("served", "answers", [])],
         async () => false,
         { recordMetrics: false },
      );
      recordVariantRouting(answered.considered, false, true);
      expect(
         await count({ leg: "extract", outcome: "used", reason: "NONE" }),
      ).toBe(3);
      expect(
         await count({ leg: "served", outcome: "used", reason: "NONE" }),
      ).toBe(1);
      expect(
         await count({
            leg: "served",
            outcome: "skipped",
            reason: "MISSING_FIELD",
         }),
      ).toBe(1);
      expect(await count({ leg: "live" })).toBe(0);
   });

   it("counts a mixed answer whose chosen leg failed at run time as fallback, extract used and live used", async () => {
      const decision = await routeQuery(
         [variant("served", "answers", [])],
         async () => false,
         { recordMetrics: false },
      );
      recordVariantRouting(decision.considered, true, true);
      expect(
         await count({
            leg: "served",
            outcome: "fallback",
            reason: "READ_FAILED",
         }),
      ).toBe(1);
      expect(
         await count({ leg: "extract", outcome: "used", reason: "NONE" }),
      ).toBe(1);
      expect(
         await count({ leg: "live", outcome: "used", reason: "NONE" }),
      ).toBe(1);
   });

   it("counts a gated skip as ROW_LEVEL_GATE, nothing for an inapplicable leg or a hypothetical route", async () => {
      await routeQuery([variant("rollup", "answers", [])], async () => true);
      await routeQuery([variant("rollup", "answers", [])], async () => false, {
         recordMetrics: false,
      });
      await routeQuery(
         [variant("view", "inapplicable", [])],
         async () => false,
      );
      expect(
         await count({
            leg: "rollup",
            outcome: "skipped",
            reason: "ROW_LEVEL_GATE",
         }),
      ).toBe(1);
      expect(
         await count({ leg: "rollup", outcome: "used", reason: "NONE" }),
      ).toBe(0);
      expect(await count({ leg: "view" })).toBe(0);
   });
});
