// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";

import type { FreshnessAwareManifestEntry } from "./types";
import {
   declaredFreshnessFacts,
   freshnessOf,
   freshnessWindowSeconds,
   stopsReadAt,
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

   it("drops a stale entry with fallback live (=> serve live)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(7200),
         freshnessWindowSeconds: 3600,
         freshnessFallback: "live",
      };
      expect(freshnessOf(entry, NOW)).toBe("stale");
   });

   it("keeps a stale entry with fallback stale_ok (=> serve the stale table)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(7200),
         freshnessWindowSeconds: 3600,
         freshnessFallback: "stale_ok",
      };
      expect(freshnessOf(entry, NOW)).toBe("stale_ok");
   });

   it("marks a stale entry with fallback fail as refusing (=> refuse the query)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(7200),
         freshnessWindowSeconds: 3600,
         freshnessFallback: "fail",
      };
      expect(freshnessOf(entry, NOW)).toBe("stale_fail");
   });

   it("keeps every fallback fresh inside its window", () => {
      for (const fallback of ["live", "stale_ok", "fail"] as const) {
         const entry: FreshnessAwareManifestEntry = {
            tableName: "t",
            dataAsOf: asOf(1800),
            freshnessWindowSeconds: 3600,
            freshnessFallback: fallback,
         };
         expect(freshnessOf(entry, NOW)).toBe("fresh");
      }
   });

   it("drops a stale entry with no declared fallback (=> serve live)", () => {
      const entry: FreshnessAwareManifestEntry = {
         tableName: "t",
         dataAsOf: asOf(7200),
         freshnessWindowSeconds: 3600,
      };
      expect(freshnessOf(entry, NOW)).toBe("stale");
   });
});

describe("stopsReadAt", () => {
   const facts = (fallback: "live" | "stale_ok" | "fail") => ({
      dataAsOf: asOf(0),
      freshnessWindowSeconds: 60,
      freshnessFallback: fallback,
   });

   it("stops reading a live table the instant its window lapses", () => {
      expect(stopsReadAt(facts("live"))).toBe(NOW_MS + 60_000 + 1);
   });

   it("never stops reading a stale_ok table, nor a fail one, which refuses its queries instead", () => {
      expect(stopsReadAt(facts("stale_ok"))).toBeUndefined();
      expect(stopsReadAt(facts("fail"))).toBeUndefined();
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
   it("is undefined when nothing is declared", () => {
      expect(declaredFreshnessFacts([])).toBeUndefined();
      expect(declaredFreshnessFacts([null, undefined, {}])).toBeUndefined();
   });

   it("keeps a declared fallback when the window does not read", () => {
      expect(
         declaredFreshnessFacts([{ window: "a while", fallback: "stale_ok" }]),
      ).toEqual({ freshnessFallback: "stale_ok" });
   });

   it("prefers live, then fail, over stale_ok across sharers", () => {
      expect(
         declaredFreshnessFacts([
            { fallback: "stale_ok" },
            { fallback: "fail" },
         ]),
      ).toEqual({ freshnessFallback: "fail" });
      expect(
         declaredFreshnessFacts([{ fallback: "fail" }, { fallback: "live" }]),
      ).toEqual({ freshnessFallback: "live" });
   });

   it("counts a sharer with no fallback as live, so stale_ok never loosens it", () => {
      // A window and no fallback, beside stale_ok: no stale serving.
      expect(
         declaredFreshnessFacts([{ window: "5s" }, { fallback: "stale_ok" }]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "live" });
      // No declaration at all, beside a window and stale_ok: the same.
      expect(
         declaredFreshnessFacts([null, { window: "5s", fallback: "stale_ok" }]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "live" });
      // stale_ok holds only when every sharer says it.
      expect(
         declaredFreshnessFacts([
            { window: "5s", fallback: "stale_ok" },
            { fallback: "stale_ok" },
         ]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "stale_ok" });
      // An explicit fail keeps its place before live's default.
      expect(
         declaredFreshnessFacts([
            { fallback: "fail" },
            { fallback: "stale_ok" },
            {},
         ]),
      ).toEqual({ freshnessFallback: "live" });
      expect(
         declaredFreshnessFacts([{ window: "5s" }, { fallback: "fail" }]),
      ).toEqual({ freshnessWindowSeconds: 5, freshnessFallback: "fail" });
   });
});
