// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";

import type { FreshnessAwareManifestEntry } from "./types";
import {
   declaredFreshnessFacts,
   effectiveFreshnessMax,
   expiresAt,
   FRESHNESS_MAX_PROBLEM,
   freshnessBoundSeconds,
   freshnessFallbackProblem,
   freshnessKeyProblem,
   freshnessOf,
   freshnessWindowSeconds,
   isFreshnessFallback,
   maxShorterThanWindow,
   refusesPastBound,
   stampFreshnessMax,
} from "./freshness";

// A fixed "now" so age math is deterministic.
const NOW = new Date("2026-07-07T12:00:00.000Z");
const NOW_MS = NOW.getTime();

/** dataAsOf `ageSeconds` before NOW. */
function asOf(ageSeconds: number): string {
   return new Date(NOW_MS - ageSeconds * 1000).toISOString();
}

describe("freshnessOf", () => {
   it("serves the table when un-gated (no window)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(1_000_000),
      };
      expect(freshnessOf(entry, NOW)).toBe("fresh");
   });

   it("serves the table when a window is declared but no dataAsOf anchor", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         freshnessWindowSeconds: 3600,
         freshnessFallback: "live",
      };
      expect(freshnessOf(entry, NOW)).toBe("fresh");
   });

   it("serves the table when fresh (age within window)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(1800),
         freshnessWindowSeconds: 3600,
         freshnessFallback: "live",
      };
      expect(freshnessOf(entry, NOW)).toBe("fresh");
   });

   it("serves the table at the exact window boundary (age == window)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(3600),
         freshnessWindowSeconds: 3600,
         freshnessFallback: "live",
      };
      expect(freshnessOf(entry, NOW)).toBe("fresh");
   });

   it("keeps a table past its window and within its bound, stale, whatever its fallback", () => {
      for (const freshnessFallback of [
         "live",
         "refuse",
         "stale_ok",
         undefined,
      ] as const) {
         const entry: FreshnessAwareManifestEntry = {
            tableName: "t",
            dataAsOf: asOf(7000),
            freshnessWindowSeconds: 3600,
            ...(freshnessFallback ? { freshnessFallback } : {}),
         };
         expect(freshnessOf(entry, NOW)).toBe("stale");
      }
   });

   it("takes a default bound of twice the window: stale up to it, expired past it", () => {
      const at = (age: number) =>
         freshnessOf(
            { dataAsOf: asOf(age), freshnessWindowSeconds: 3600 },
            NOW,
         );
      expect(freshnessBoundSeconds({ freshnessWindowSeconds: 3600 })).toBe(
         7200,
      );
      expect(at(3601)).toBe("stale");
      expect(at(7200)).toBe("stale");
      expect(at(7201)).toBe("expired");
   });

   it("bounds by freshness.max when one is given, and expires past it", () => {
      const facts = (age: number) => ({
         dataAsOf: asOf(age),
         freshnessWindowSeconds: 3600,
         freshnessMaxSeconds: 5400,
      });
      expect(freshnessOf(facts(5400), NOW)).toBe("stale");
      expect(freshnessOf(facts(5401), NOW)).toBe("expired");
      expect(expiresAt(facts(0))).toBe(NOW_MS + 5400 * 1000 + 1);
   });

   it("expires a table with a max and no window, and never one with neither", () => {
      expect(
         freshnessOf({ dataAsOf: asOf(100), freshnessMaxSeconds: 60 }, NOW),
      ).toBe("expired");
      expect(
         freshnessOf({ dataAsOf: asOf(50), freshnessMaxSeconds: 60 }, NOW),
      ).toBe("fresh");
      expect(expiresAt({ dataAsOf: asOf(0) })).toBeUndefined();
   });
});

describe("effectiveFreshnessMax: the declaration owns the bound", () => {
   it("takes the declaration's max, and a host's only to tighten it", () => {
      expect(effectiveFreshnessMax(3600, undefined, 600)).toBe(3600);
      expect(effectiveFreshnessMax(3600, 1800, 600)).toBe(1800);
      // A looser host value is clamped to the declaration's.
      expect(effectiveFreshnessMax(3600, 9000, 600)).toBe(3600);
   });

   it("with no declared max, clamps a host's value to the default bound", () => {
      expect(effectiveFreshnessMax(undefined, 900, 600)).toBe(900);
      expect(effectiveFreshnessMax(undefined, 5000, 600)).toBe(1200);
      expect(effectiveFreshnessMax(undefined, undefined, 600)).toBeUndefined();
   });

   it("with no declared max, holds the bound to twice the declared window, never a host's wider one", () => {
      const wide: {
         freshnessWindowSeconds?: number;
         freshnessMaxSeconds?: number;
      } = { freshnessWindowSeconds: 86_400 };
      expect(stampFreshnessMax(wide, undefined, 3600)).toEqual({
         freshnessWindowSeconds: 86_400,
         freshnessMaxSeconds: 7200,
      });
      const none: { freshnessMaxSeconds?: number } = {};
      expect(stampFreshnessMax(none, undefined, 3600)).toEqual({
         freshnessMaxSeconds: 7200,
      });
      // A host's tighter window stands, its own default bound.
      const tighter = { freshnessWindowSeconds: 600 };
      expect(stampFreshnessMax(tighter, undefined, 3600)).toBe(tighter);
      // A host's max is clamped to twice the declared window.
      expect(
         stampFreshnessMax(
            { freshnessWindowSeconds: 86_400, freshnessMaxSeconds: 86_400 },
            undefined,
            3600,
         ).freshnessMaxSeconds,
      ).toBe(7200);
   });

   it("stamps the effective max on an entry, one rule for every kind", () => {
      expect(
         stampFreshnessMax(
            { freshnessWindowSeconds: 600, freshnessMaxSeconds: 9000 },
            3600,
         ),
      ).toEqual({ freshnessWindowSeconds: 600, freshnessMaxSeconds: 3600 });
      const plain = { freshnessWindowSeconds: 600 };
      expect(stampFreshnessMax(plain, undefined)).toBe(plain);
   });
});

describe("refusesPastBound", () => {
   it("is true for refuse and the retired stale_ok, false for live or none", () => {
      expect(refusesPastBound("refuse")).toBe(true);
      expect(refusesPastBound("stale_ok")).toBe(true);
      expect(refusesPastBound("live")).toBe(false);
      expect(refusesPastBound(undefined)).toBe(false);
   });
});

describe("freshness.fallback values", () => {
   it("accepts live and refuse, and still reads the retired stale_ok", () => {
      for (const value of ["live", "refuse", "stale_ok"]) {
         expect(isFreshnessFallback(value)).toBe(true);
         expect(freshnessFallbackProblem(value)).toBeUndefined();
      }
   });

   it("refuses the retired fail by name, and any other value", () => {
      expect(isFreshnessFallback("fail")).toBe(false);
      expect(freshnessFallbackProblem("fail")).toBe(
         '`freshness.fallback="fail"` is no longer supported: remove it, or use "live" or "refuse"',
      );
      expect(freshnessFallbackProblem("never")).toBe(
         "has a freshness.fallback= that is not one of live, refuse",
      );
   });
});

describe("freshness.max values", () => {
   it("reads a positive duration and refuses one shorter than the window", () => {
      expect(freshnessKeyProblem("max", "48h")).toBeUndefined();
      expect(freshnessKeyProblem("max", "0h")).toBe(FRESHNESS_MAX_PROBLEM);
      expect(maxShorterThanWindow("2h", "1h")).toContain(
         "shorter than its freshness.window=",
      );
      expect(maxShorterThanWindow("1h", "1h")).toBeUndefined();
   });
});

describe("freshnessWindowSeconds", () => {
   it("reads a whole number and one unit", () => {
      expect(freshnessWindowSeconds("90s")).toBe(90);
      expect(freshnessWindowSeconds("30m")).toBe(1800);
      expect(freshnessWindowSeconds("24h")).toBe(86_400);
      expect(freshnessWindowSeconds(" 7d ")).toBe(604_800);
      expect(freshnessWindowSeconds("2w")).toBe(1_209_600);
   });

   it("reads nothing else", () => {
      for (const text of [
         "",
         "24",
         "h",
         "1.5h",
         "-1h",
         "0h",
         "1 day",
         "PT1H",
         "1h30m",
      ]) {
         expect(freshnessWindowSeconds(text)).toBeUndefined();
      }
   });
});

describe("declaredFreshnessFacts", () => {
   it("holds a shared table to the tighter of one source's max and twice another's window", () => {
      expect(
         declaredFreshnessFacts([{ window: "1h" }, { window: "1h", max: "6h" }])
            ?.freshnessMaxSeconds,
      ).toBe(7200);
      expect(
         declaredFreshnessFacts([{ window: "4h" }, { window: "1h", max: "6h" }])
            ?.freshnessMaxSeconds,
      ).toBe(6 * 3600);
      // None declares a max: the default bound, twice the narrowest window.
      expect(
         declaredFreshnessFacts([{ window: "1h" }, { window: "2h" }])
            ?.freshnessMaxSeconds,
      ).toBeUndefined();
   });

   it("is undefined when nothing is declared", () => {
      expect(declaredFreshnessFacts([])).toBeUndefined();
      expect(declaredFreshnessFacts([null, undefined, {}])).toBeUndefined();
   });

   it("stamps the retired stale_ok as refuse", () => {
      expect(
         declaredFreshnessFacts([{ window: "a while", fallback: "stale_ok" }]),
      ).toEqual({ freshnessFallback: "refuse" });
   });

   it("lets the strictest win across sharers: one refuse refuses for every source on the table", () => {
      expect(
         declaredFreshnessFacts([{ fallback: "refuse" }, { fallback: "live" }]),
      ).toEqual({ freshnessFallback: "refuse" });
      expect(
         declaredFreshnessFacts([{ fallback: "live" }, { fallback: "live" }]),
      ).toEqual({ freshnessFallback: "live" });
   });

   it("refuses beside a sharer with no fallback, or none at all", () => {
      expect(
         declaredFreshnessFacts([{ window: "5s" }, { fallback: "refuse" }]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "refuse" });
      expect(
         declaredFreshnessFacts([null, { window: "5s", fallback: "refuse" }]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "refuse" });
      expect(
         declaredFreshnessFacts([
            { window: "5s", fallback: "refuse" },
            { fallback: "stale_ok" },
         ]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "refuse" });
   });

   it("stamps the narrowest declared max", () => {
      expect(
         declaredFreshnessFacts([
            { window: "1h", max: "6h" },
            { window: "2h", max: "3h" },
         ]),
      ).toEqual({
         freshnessWindowSeconds: 3600,
         freshnessMaxSeconds: 10_800,
      });
   });
});
