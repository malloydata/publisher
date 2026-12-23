// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What status reports of each stored table's freshness (freshness design
 * v1): its window and origin, its state, when it is next due, and why its
 * last refresh was skipped.
 */

import { describe, expect, it } from "bun:test";
import { tableFreshnessStatus } from "./freshness_status";

const NOW = new Date("2026-12-13T12:00:00.000Z");
const hoursAgo = (h: number) =>
   new Date(NOW.getTime() - h * 3600_000).toISOString();

/** A bound table with a 1h window (bound 2h), its data `age` hours old. */
const bound = (age: number) => ({
   tableName: "t",
   dataAsOf: hoursAgo(age),
   freshnessWindowSeconds: 3600,
});

describe("a stored table's freshness status", () => {
   it("is fresh inside its window, due when its data is a window old", () => {
      expect(
         tableFreshnessStatus({ window: "1h", bound: bound(0.5), now: NOW }),
      ).toEqual({
         freshnessWindow: "1h",
         freshnessOrigin: "table",
         freshnessState: "fresh",
         nextDueAt: "2026-12-13T12:30:00.000Z",
      });
   });

   it("is stale past its window and inside its bound, already due", () => {
      const status = tableFreshnessStatus({
         window: "1h",
         bound: bound(1.5),
         now: NOW,
      });
      expect(status.freshnessState).toBe("stale");
      expect(status.nextDueAt).toBe("2026-12-13T11:30:00.000Z");
   });

   it("is due now when bound with no dataAsOf, or one that does not parse, as serving reads it expired", () => {
      for (const dataAsOf of [undefined, "not a time"]) {
         const entry = {
            tableName: "t",
            freshnessWindowSeconds: 3600,
            ...(dataAsOf !== undefined ? { dataAsOf } : {}),
         };
         const status = tableFreshnessStatus({
            window: "1h",
            bound: entry,
            now: NOW,
         });
         expect(status.freshnessState).toBe("expired");
         expect(status.nextDueAt).toBe(NOW.toISOString());
         // Under a schedule, too: a table never built here is due now.
         expect(
            tableFreshnessStatus({
               schedule: "0 6 * * *",
               bound: entry,
               now: NOW,
            }).nextDueAt,
         ).toBe(NOW.toISOString());
      }
   });

   it("is never due when simulated, by its window or the schedule", () => {
      for (const due of [{ window: "1h" }, { schedule: "0 6 * * *" }]) {
         expect(
            tableFreshnessStatus({
               ...due,
               simulated: true,
               bound: { tableName: "t", dataAsOf: hoursAgo(3) },
               now: NOW,
            }),
         ).toEqual({
            ...(due.window
               ? { freshnessWindow: "1h", freshnessOrigin: "table" as const }
               : {}),
            freshnessState: "fresh",
         });
      }
   });

   it("is expired past its bound", () => {
      expect(
         tableFreshnessStatus({ window: "1h", bound: bound(3), now: NOW })
            .freshnessState,
      ).toBe("expired");
   });

   it("names the table as its window's origin when its own declaration writes the package default's window", () => {
      expect(
         tableFreshnessStatus({
            window: "24h",
            ownWindow: "24h",
            packageWindow: "1d",
            now: NOW,
         }),
      ).toEqual({ freshnessWindow: "24h", freshnessOrigin: "table" });
   });

   it("names the table as its window's origin when no declaration writes it and it is not the package default's (an extension's folded keys)", () => {
      expect(
         tableFreshnessStatus({ window: "1h", packageWindow: "24h", now: NOW }),
      ).toEqual({ freshnessWindow: "1h", freshnessOrigin: "table" });
   });

   it("names the package default as its window's origin", () => {
      expect(
         tableFreshnessStatus({
            window: "1d",
            packageWindow: "24h",
            now: NOW,
         }),
      ).toEqual({ freshnessWindow: "1d", freshnessOrigin: "package" });
   });

   it("is due at the schedule's next fire under a schedule, with no window", () => {
      expect(
         tableFreshnessStatus({
            schedule: "0 6 * * *",
            bound: { tableName: "t", dataAsOf: hoursAgo(1) },
            now: NOW,
         }),
      ).toEqual({
         freshnessState: "fresh",
         nextDueAt: "2026-12-14T06:00:00.000Z",
      });
   });

   it("stays past due under a schedule when a fire was missed, until a run builds it", () => {
      // Built two days ago; the 06:00 fire after that was missed.
      expect(
         tableFreshnessStatus({
            schedule: "0 6 * * *",
            bound: {
               tableName: "t",
               builtAt: "2026-12-11T12:00:00.000Z",
               dataAsOf: "2026-12-11T12:00:00.000Z",
            },
            now: NOW,
         }).nextDueAt,
      ).toBe("2026-12-12T06:00:00.000Z");
   });

   it("is never due with no window and no schedule, and reports its last skip", () => {
      expect(
         tableFreshnessStatus({
            bound: { tableName: "t", dataAsOf: hoursAgo(100) },
            skipReason: "inputs_unchanged",
            now: NOW,
         }),
      ).toEqual({
         freshnessState: "fresh",
         lastSkipReason: "inputs_unchanged",
      });
   });
});
