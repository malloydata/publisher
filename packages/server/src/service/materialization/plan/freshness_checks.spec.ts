// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   durationText,
   freshnessCheckFindings,
   resolveIndexFreshness,
} from "./freshness_checks";
import type { BuildPlan } from "../domain/types";

type Entry = NonNullable<BuildPlan["sources"]>[string];

function entry(name: string, extra: Partial<Entry> = {}): Entry {
   return {
      name,
      sourceID: `${name}@m`,
      connectionName: "duckdb",
      sourceEntityId: `addr-${name}`,
      sql: "SELECT 1",
      columns: [],
      modelPath: "m.malloy",
      ...extra,
   } as Entry;
}

function plan(...entries: Entry[]): BuildPlan {
   return {
      graphs: [],
      sources: Object.fromEntries(entries.map((e) => [e.sourceID, e])),
   } as unknown as BuildPlan;
}

describe("the chain rule (R1)", () => {
   const p = plan(
      entry("input", { freshness: { window: "24h" } }),
      entry("rollup_reader", {
         freshness: { window: "1h" },
         preaggregate: {
            baseSourceName: "fact",
            grainDimensions: ["d"],
            measures: ["m"],
         },
      }),
   );
   it("a rollup's join is a structural link: a warning that is never enforced", () => {
      const found = freshnessCheckFindings({
         plan: p,
         facts: {
            declared: {},
            follows: {},
            links: {
               "rollup_reader@m": [{ upstream: "input@m", certain: false }],
            },
            extensions: [],
         },
      });
      expect(found).toEqual([
         expect.objectContaining({
            code: "freshness-reader-fresher-than-input",
            enforceable: false,
         }),
      ]);
      // The same message a certain link carries.
      const certain = freshnessCheckFindings({
         plan: p,
         facts: {
            declared: {},
            follows: {},
            links: {
               "rollup_reader@m": [{ upstream: "input@m", certain: true }],
            },
            extensions: [],
         },
      });
      expect(certain[0].message).toBe(found[0].message);
      expect(certain[0].enforceable).toBe(true);
   });

   it("checks nothing the plan omits or refuses, and nothing under a failed plan", () => {
      const facts = {
         declared: {},
         follows: {},
         links: { "rollup_reader@m": [{ upstream: "gone@m", certain: true }] },
         extensions: [],
      };
      expect(freshnessCheckFindings({ plan: p, facts })).toEqual([]);
      expect(freshnessCheckFindings({ plan: null, facts })).toEqual([]);
   });
});

describe("one table, one freshness", () => {
   it("compares after resolution: 24h and 1d agree, no fallback agrees with live, stale_ok with refuse", () => {
      const shared = { sourceEntityId: "same" };
      expect(
         freshnessCheckFindings({
            plan: plan(
               entry("a", { ...shared, freshness: { window: "24h" } }),
               entry("b", {
                  ...shared,
                  freshness: { window: "1d", fallback: "live" },
               }),
               entry("c", {
                  ...shared,
                  freshness: { window: "1d" },
                  freshnessMaxSeconds: 172_800,
               }),
            ),
         }),
      ).toEqual([]);
      expect(
         freshnessCheckFindings({
            plan: plan(
               entry("a", { ...shared, freshness: { fallback: "refuse" } }),
               entry("b", { ...shared, freshness: { fallback: "stale_ok" } }),
            ),
         }),
      ).toEqual([]);
      expect(
         freshnessCheckFindings({
            plan: plan(
               entry("a", { ...shared, freshness: { window: "1h" } }),
               entry("b", {
                  ...shared,
                  freshness: { window: "1h" },
                  freshnessMaxSeconds: 3 * 3600,
               }),
            ),
         }).map((f) => f.code),
      ).toEqual(["freshness-shared-table-mismatch"]);
   });
});

describe("resolveIndexFreshness", () => {
   it("follows a stored table; else own window, else the package default, else the schedule", () => {
      expect(
         resolveIndexFreshness({
            stored: true,
            window: "1h",
            packageWindow: "24h",
         }),
      ).toEqual({ follows: "table" });
      expect(
         resolveIndexFreshness({
            stored: false,
            window: "1h",
            packageWindow: "24h",
         }),
      ).toEqual({ window: "1h", origin: "index" });
      expect(
         resolveIndexFreshness({
            stored: false,
            packageWindow: "24h",
            schedule: "0 2 * * *",
         }),
      ).toEqual({ window: "24h", origin: "package" });
      expect(
         resolveIndexFreshness({ stored: false, schedule: "0 2 * * *" }),
      ).toEqual({ schedule: "0 2 * * *" });
      expect(resolveIndexFreshness({ stored: false })).toBeUndefined();
   });
});

describe("durationText", () => {
   it("names a duration in its largest whole unit", () => {
      expect(durationText(604_800)).toBe("1w");
      expect(durationText(72_000)).toBe("20h");
      expect(durationText(90)).toBe("90s");
   });
});
