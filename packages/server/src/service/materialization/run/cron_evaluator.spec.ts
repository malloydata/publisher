// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import { CronExpressionParser } from "cron-parser";
import { CronEvaluator } from "./cron_evaluator";

describe("CronEvaluator", () => {
   const cron = new CronEvaluator();

   describe("isValid", () => {
      it("accepts 5-field UNIX crons", () => {
         expect(cron.isValid("0 6 * * *")).toBe(true);
         expect(cron.isValid("*/15 * * * *")).toBe(true);
         expect(cron.isValid("0 0 1 1 *")).toBe(true);
      });

      it("rejects a 6-field (seconds) cron — the contract is 5-field", () => {
         expect(cron.isValid("0 0 6 * * *")).toBe(false);
      });

      it("rejects garbage and empty input", () => {
         expect(cron.isValid("not a cron")).toBe(false);
         expect(cron.isValid("")).toBe(false);
         expect(cron.isValid("* * *")).toBe(false);
         // Out-of-range field.
         expect(cron.isValid("99 * * * *")).toBe(false);
      });

      it("rejects cron-parser / Quartz extensions the UNIX parser lacks", () => {
         // These parse under cron-parser but the control plane's cron-utils
         // UNIX parser rejects them — pinning the grammar keeps a cron from
         // validating locally yet silently never arming in production.
         expect(cron.isValid("0 6 L * *")).toBe(false); // last day of month
         expect(cron.isValid("0 6 15W * *")).toBe(false); // nearest weekday
         expect(cron.isValid("0 6 * * 1#2")).toBe(false); // 2nd Monday
         expect(cron.isValid("0 0 ? * *")).toBe(false); // Quartz no-specific
         expect(cron.isValid("0 6 LW * *")).toBe(false); // last weekday
      });

      it("accepts UNIX month/day names (not mistaken for extensions)", () => {
         expect(cron.isValid("0 6 * JUL *")).toBe(true); // JUL contains 'L'
         expect(cron.isValid("0 6 * * WED")).toBe(true); // WED contains 'W'
         expect(cron.isValid("0 6 * * THU")).toBe(true); // THU contains 'H'
         expect(cron.isValid("0 6 * * MON-FRI")).toBe(true);
      });
   });

   describe("nextAfter (UTC, strictly after)", () => {
      it("returns the next daily fire", () => {
         const from = new Date("2026-07-13T00:00:00Z");
         expect(cron.nextAfter("0 6 * * *", from).toISOString()).toBe(
            "2026-07-13T06:00:00.000Z",
         );
      });

      it("rolls to the next day when the fire time has passed", () => {
         const from = new Date("2026-07-13T07:00:00Z");
         expect(cron.nextAfter("0 6 * * *", from).toISOString()).toBe(
            "2026-07-14T06:00:00.000Z",
         );
      });

      it("advances strictly past a `from` that lands exactly on a fire", () => {
         const from = new Date("2026-07-13T06:00:00Z");
         // Strictly after: the 06:00 instant itself is excluded.
         expect(cron.nextAfter("0 6 * * *", from).toISOString()).toBe(
            "2026-07-14T06:00:00.000Z",
         );
      });

      it("steps every 15 minutes", () => {
         const from = new Date("2026-07-13T09:07:00Z");
         expect(cron.nextAfter("*/15 * * * *", from).toISOString()).toBe(
            "2026-07-13T09:15:00.000Z",
         );
      });

      it("throws on an invalid cron (callers guard with isValid)", () => {
         expect(() => cron.nextAfter("nope", new Date())).toThrow();
      });
   });
});

describe("longestGapSeconds", () => {
   const cron = new CronEvaluator();
   it("reads a daily, a weekly and an uneven schedule", () => {
      expect(cron.longestGapSeconds("0 2 * * *")).toBe(86_400);
      expect(cron.longestGapSeconds("0 0 * * 0")).toBe(604_800);
      // 02:00 and 06:00: the long gap is overnight, 20h.
      expect(cron.longestGapSeconds("0 2,6 * * *")).toBe(20 * 3600);
      expect(cron.longestGapSeconds("not a cron")).toBeUndefined();
   });

   it("stops at the first gap past stopAbove", () => {
      expect(cron.longestGapSeconds("0 0 * * 0", 3600)).toBe(604_800);
   });

   it("answers a gap within one day past stopAbove, for a schedule that fires more than once a day", () => {
      expect(cron.longestGapSeconds("0 * * * *", 1800)).toBe(3600);
      expect(cron.longestGapSeconds("0 0,12 * * *", 21_600)).toBe(43_200);
   });

   it("answers undefined under stopAbove for a schedule whose days never fire", () => {
      // February 31st: the times of day alone would pass stopAbove.
      expect(cron.longestGapSeconds("0 0,12 31 2 *", 3600)).toBeUndefined();
   });

   it("reads the gap past a run of frequent firings: every minute of January to March waits 275 days for the next January", () => {
      // Firing by firing, 50,000 firings end in February, and the longest
      // gap read is a minute.
      expect(cron.longestGapSeconds("* * * 1-3 *", 3600)).toBe(
         275 * 86_400 + 60,
      );
      expect(cron.longestGapSeconds("* * * 1-3 *")).toBe(275 * 86_400 + 60);
   });

   it("reads a day of month and a day of week as either, as the parser does", () => {
      // The 1st of the month, or any Monday: never more than a week apart.
      expect(cron.longestGapSeconds("0 0 1 * MON")).toBe(604_800);
      // February 29th only: four years apart, read across two leap days.
      expect(cron.longestGapSeconds("0 0 29 2 *")).toBe(1461 * 86_400);
   });

   it("reads an every-minute schedule by its days, not its firings", () => {
      // Counted in steps, not timed: a shared runner's clock is no measure.
      // Nine years of days is about 3,300 steps; firing by firing it walked
      // 50,000.
      const original = CronExpressionParser.parse.bind(CronExpressionParser);
      let steps = 0;
      const parse = spyOn(CronExpressionParser, "parse").mockImplementation(
         (expr, options) => {
            const parsed = original(expr, options);
            const next = parsed.next.bind(parsed);
            parsed.next = () => {
               steps++;
               return next();
            };
            return parsed;
         },
      );
      try {
         expect(cron.longestGapSeconds("* * * * *", 3600)).toBe(60);
      } finally {
         parse.mockRestore();
      }
      expect(steps).toBeGreaterThan(0);
      expect(steps).toBeLessThan(4000);
   });

   it("is undefined for a cron that never fires", () => {
      expect(cron.longestGapSeconds("0 0 29 2 *")).toBeDefined();
      expect(cron.longestGapSeconds("0 0 31 2 *")).toBeUndefined();
   });
});
