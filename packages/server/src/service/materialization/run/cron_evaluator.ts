// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Evaluate a 5-field UNIX cron expression, in UTC, for the standalone
 * materialization scheduler. Mirrors the control plane's `CronEvaluator`
 * semantics (5-field, UTC, "strictly after") so a given `materialization.schedule`
 * fires at the same instants whether the publisher runs standalone or the control
 * plane drives it.
 *
 * Thin wrapper over `cron-parser` that pins three policies:
 *   - **exactly 5 fields** — `cron-parser` also accepts an optional leading
 *     seconds field (6 fields); the manifest contract is 5-field UNIX cron, so a
 *     6-field expression is rejected rather than silently reinterpreted.
 *   - **plain UNIX grammar** — `cron-parser` accepts extensions (`L` last,
 *     `W` nearest-weekday, `#` nth-weekday, `?` Quartz no-specific) that the
 *     control plane's `cron-utils` UNIX parser rejects. Without this pin, an
 *     expression like `0 6 L * *` would validate and fire locally but, after
 *     publish, silently never arm in production. Month/day names (JAN, MON-FRI)
 *     are still allowed.
 *   - **UTC** — schedules are absolute, never tied to the server's local zone.
 */
import { CronExpressionParser } from "cron-parser";

/** Valid 3-letter month and day-of-week names in UNIX cron. */
const UNIX_CRON_NAMES = new Set([
   "JAN",
   "FEB",
   "MAR",
   "APR",
   "MAY",
   "JUN",
   "JUL",
   "AUG",
   "SEP",
   "OCT",
   "NOV",
   "DEC",
   "SUN",
   "MON",
   "TUE",
   "WED",
   "THU",
   "FRI",
   "SAT",
]);

/**
 * How many years {@link CronEvaluator.longestGapSeconds} scans: two leap
 * days apart, so a cron that fires on February 29th is seen twice.
 */
const LONGEST_GAP_YEARS = 9;

export class CronEvaluator {
   /** True when `expr` is a syntactically valid 5-field UNIX cron. */
   isValid(expr: string): boolean {
      if (!this.hasFiveFields(expr) || !this.isPlainUnixGrammar(expr)) {
         return false;
      }
      try {
         CronExpressionParser.parse(expr, { tz: "UTC" });
         return true;
      } catch {
         return false;
      }
   }

   /**
    * The next fire instant strictly after `from` (UTC). Throws when `expr` is
    * not a valid 5-field cron — callers guard with {@link isValid} (the
    * scheduler skips + logs an invalid cron rather than letting it throw in the
    * tick).
    */
   nextAfter(expr: string, from: Date): Date {
      if (!this.hasFiveFields(expr) || !this.isPlainUnixGrammar(expr)) {
         throw new Error(
            `Expected a 5-field UNIX cron, got: ${JSON.stringify(expr)}`,
         );
      }
      return CronExpressionParser.parse(expr, {
         currentDate: from,
         tz: "UTC",
      })
         .next()
         .toDate();
   }

   /**
    * The longest gap, in seconds, between consecutive firings of `expr`,
    * over `LONGEST_GAP_YEARS` years from a fixed instant. Read day by day,
    * never firing by firing, so it is complete and cheap for any cron (a
    * cron that fires every minute walks its days, not its 500,000 firings a
    * year): the days that fire come from the cron's own day fields (day of
    * month, month, day of week, matched by the parser, so the either-or rule
    * of a day of month beside a day of week is the parser's), and the
    * times of day from its minute and hour fields, the same on every day
    * that fires (UTC has no daylight saving). The longest gap is the
    * longest within one day, or the longest from the last firing of one
    * day that fires to the first of the next. Scanning stops early at the
    * first gap longer than `stopAbove`, since that gap already answers the
    * caller. Undefined when `expr` is not valid or fires fewer than twice.
    */
   longestGapSeconds(expr: string, stopAbove?: number): number | undefined {
      if (!this.isValid(expr)) return undefined;
      const fields = expr.trim().split(/\s+/);
      const parsed = CronExpressionParser.parse(expr, { tz: "UTC" }).fields;
      const times = [
         ...new Set(
            parsed.hour.values.flatMap((h) =>
               parsed.minute.values.map(
                  (m) => Number(h) * 3600 + Number(m) * 60,
               ),
            ),
         ),
      ].sort((a, b) => a - b);
      if (times.length === 0) return undefined;
      let longest: number | undefined;
      for (let i = 1; i < times.length; i++) {
         const gap = times[i] - times[i - 1];
         if (longest === undefined || gap > longest) longest = gap;
      }
      const first = times[0];
      const last = times[times.length - 1];
      // The days that fire: the cron's day fields at midnight.
      const days = CronExpressionParser.parse(
         `0 0 ${fields[2]} ${fields[3]} ${fields[4]}`,
         {
            currentDate: new Date(Date.UTC(2027, 0, 1) - 1000),
            endDate: new Date(Date.UTC(2027 + LONGEST_GAP_YEARS, 0, 1)),
            tz: "UTC",
         },
      );
      let previousDay: number | undefined;
      let firingDays = 0;
      while (days.hasNext()) {
         const day = days.next().toDate().getTime() / 1000;
         firingDays++;
         if (previousDay !== undefined) {
            const gap = day - previousDay + first - last;
            if (longest === undefined || gap > longest) longest = gap;
         }
         previousDay = day;
         // Stop only once a day is known to fire: a gap within one day says
         // nothing for a cron whose day fields never match (`0 0,12 31 2 *`).
         if (
            stopAbove !== undefined &&
            longest !== undefined &&
            longest > stopAbove
         ) {
            break;
         }
      }
      if (firingDays === 0) return undefined;
      // One day that fires, at one time of day: fewer than two firings.
      if (firingDays === 1 && times.length === 1) return undefined;
      return longest;
   }

   /** Whitespace-split field count is exactly 5. */
   private hasFiveFields(expr: string): boolean {
      return typeof expr === "string" && expr.trim().split(/\s+/).length === 5;
   }

   /**
    * Reject cron-parser / Quartz extensions absent from plain UNIX cron: `#`
    * and `?` (never part of a name), and any alphabetic token that is not a
    * UNIX month/day name — which catches `L`, `W`, `LW`, `L-3`, `15W`, etc.
    * while still allowing named fields like `JUL` or `MON-FRI`.
    */
   private isPlainUnixGrammar(expr: string): boolean {
      for (const field of expr.trim().split(/\s+/)) {
         if (/[#?]/.test(field)) return false;
         for (const token of field.split(/[,\-/]/)) {
            if (token === "" || token === "*") continue;
            if (
               /[A-Za-z]/.test(token) &&
               !UNIX_CRON_NAMES.has(token.toUpperCase())
            ) {
               return false;
            }
         }
      }
      return true;
   }
}
