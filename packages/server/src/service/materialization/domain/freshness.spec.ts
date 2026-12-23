// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";

import type { FreshnessAwareManifestEntry } from "./types";
import {
   declaredFreshnessFacts,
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
   withDeclaredFreshness,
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

   it("reads a window with a missing or unparseable dataAsOf as expired, whatever its fallback", () => {
      for (const freshnessFallback of ["live", "refuse", undefined] as const) {
         for (const dataAsOf of [undefined, "not a date"]) {
            const entry: FreshnessAwareManifestEntry = {
               tableName: "t",
               freshnessWindowSeconds: 3600,
               ...(dataAsOf !== undefined ? { dataAsOf } : {}),
               ...(freshnessFallback ? { freshnessFallback } : {}),
            };
            expect(freshnessOf(entry, NOW)).toBe("expired");
            // expiresAt agrees: it has always been expired.
            expect(expiresAt(entry)).toBe(0);
         }
      }
      // A max and no window: the same.
      expect(freshnessOf({ freshnessMaxSeconds: 60 }, NOW)).toBe("expired");
      expect(expiresAt({ freshnessMaxSeconds: 60 })).toBe(0);
   });

   it("reads a missing dataAsOf as expired under a bound longer than the time since the epoch", () => {
      // 3000 weeks is about 57 years: aged from the epoch, such a table
      // would still read fresh. With no anchor its age is unknown, so it is
      // expired whatever the bound.
      const longSeconds = 3000 * 7 * 24 * 3600;
      for (const entry of [
         { tableName: "t", freshnessWindowSeconds: longSeconds },
         { tableName: "t", freshnessMaxSeconds: longSeconds },
         {
            tableName: "t",
            freshnessWindowSeconds: longSeconds,
            freshnessFallback: "refuse" as const,
         },
      ]) {
         expect(freshnessOf(entry, NOW)).toBe("expired");
         expect(expiresAt(entry)).toBe(0);
      }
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
      for (const freshnessFallback of ["live", "refuse", undefined] as const) {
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

describe("withDeclaredFreshness: the declaration alone decides", () => {
   it("replaces every fact an entry carried with the declared ones", () => {
      // A host's wider window, looser max and live fallback are not read.
      expect(
         withDeclaredFreshness(
            {
               tableName: "t",
               freshnessWindowSeconds: 86_400,
               freshnessMaxSeconds: 999_999,
               freshnessFallback: "live",
            } as FreshnessAwareManifestEntry,
            {
               freshnessWindowSeconds: 3600,
               freshnessFallback: "refuse",
            },
         ),
      ).toEqual({
         tableName: "t",
         freshnessWindowSeconds: 3600,
         freshnessFallback: "refuse",
      });
      // Nor a tighter one: the bound is twice the declared window.
      const held = withDeclaredFreshness(
         {
            tableName: "t",
            freshnessWindowSeconds: 60,
            freshnessMaxSeconds: 60,
         } as FreshnessAwareManifestEntry,
         { freshnessWindowSeconds: 3600 },
      );
      expect(held).toEqual({ tableName: "t", freshnessWindowSeconds: 3600 });
      expect(freshnessBoundSeconds(held)).toBe(7200);
   });

   it("leaves a table whose declarations give nothing un-gated", () => {
      expect(
         withDeclaredFreshness(
            {
               tableName: "t",
               freshnessWindowSeconds: 600,
               freshnessFallback: "refuse",
            } as FreshnessAwareManifestEntry,
            undefined,
         ),
      ).toEqual({ tableName: "t" });
   });

   it("keeps a declared max, and the same object when nothing changes", () => {
      const declared = {
         freshnessWindowSeconds: 600,
         freshnessMaxSeconds: 3600,
      };
      const plain: FreshnessAwareManifestEntry = { tableName: "t" };
      expect(withDeclaredFreshness(plain, declared)).toEqual({
         tableName: "t",
         ...declared,
      });
      const already = { tableName: "t", ...declared };
      expect(withDeclaredFreshness(already, declared)).toBe(already);
   });
});

describe("refusesPastBound", () => {
   it("is true for refuse, false for live or none", () => {
      expect(refusesPastBound("refuse")).toBe(true);
      expect(refusesPastBound("live")).toBe(false);
      expect(refusesPastBound(undefined)).toBe(false);
   });
});

describe("freshness.fallback values", () => {
   it("accepts live and refuse", () => {
      for (const value of ["live", "refuse"]) {
         expect(isFreshnessFallback(value)).toBe(true);
         expect(freshnessFallbackProblem(value)).toBeUndefined();
      }
   });

   it("refuses the retired fail and stale_ok by name, and any other value", () => {
      expect(isFreshnessFallback("fail")).toBe(false);
      expect(isFreshnessFallback("stale_ok")).toBe(false);
      expect(freshnessFallbackProblem("stale_ok")).toContain(
         '`freshness.fallback="stale_ok"` is no longer supported: write freshness.fallback="refuse"',
      );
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

   it("reads a space between the number and its unit, as 0.28 did (a publisher.json window included)", () => {
      expect(freshnessWindowSeconds("24 h")).toBe(86_400);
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
   // One table, one declaration (docs/freshness.md, §3.4): nothing folds
   // the declarations of several sources on one table any more.
   it("stamps one declaration's window, max and fallback", () => {
      expect(
         declaredFreshnessFacts({ window: "1h", max: "6h", fallback: "live" }),
      ).toEqual({
         freshnessWindowSeconds: 3600,
         freshnessMaxSeconds: 6 * 3600,
         freshnessFallback: "live",
      });
      // No max: the default bound, twice the window, is the reader's.
      expect(
         declaredFreshnessFacts({ window: "1h" })?.freshnessMaxSeconds,
      ).toBeUndefined();
   });

   it("is undefined when nothing is declared", () => {
      expect(declaredFreshnessFacts(null)).toBeUndefined();
      expect(declaredFreshnessFacts(undefined)).toBeUndefined();
      expect(declaredFreshnessFacts({})).toBeUndefined();
   });

   it("stamps a declared refuse", () => {
      expect(
         declaredFreshnessFacts({ window: "a while", fallback: "refuse" }),
      ).toEqual({ freshnessFallback: "refuse" });
   });
});
