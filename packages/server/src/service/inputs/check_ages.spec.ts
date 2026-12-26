// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   checkAges,
   checkNeed,
   type CheckAges,
   type InputAge,
} from "./check_ages";

const MINUTE = 60_000;
const NOW = new Date("2030-01-01T12:00:00.000Z");
const ago = (minutes: number) => new Date(NOW.getTime() - minutes * MINUTE);

const AGES: CheckAges = { freshMs: 15 * MINUTE, overdueMs: 60 * MINUTE };
const LONG: CheckAges = { freshMs: 60 * MINUTE, overdueMs: 120 * MINUTE };

const need = (
   input: InputAge,
   connection: { ages?: CheckAges; since?: Date } = {},
) =>
   checkNeed(input, { ages: undefined, since: ago(1000), ...connection }, NOW);

/** Bound, its last check finished. */
const bound = (minutes: number): InputAge => ({
   state: "bound",
   checkedAt: ago(minutes),
   lastAttempt: ago(minutes),
});

describe("checkAges", () => {
   const warehouse = {
      intervalMs: 15 * MINUTE,
      measured: true,
      needsCompute: false,
      idle: false,
   };

   it("is the interval, and an hour until a read waits", () => {
      expect(checkAges(warehouse)).toEqual(AGES);
   });

   it("is twice the interval until a read waits, from an hour up", () => {
      expect(checkAges({ ...warehouse, intervalMs: 180 * MINUTE })).toEqual({
         freshMs: 180 * MINUTE,
         overdueMs: 360 * MINUTE,
      });
   });

   it("is at least an hour where only checks would keep a warehouse running", () => {
      const compute = { ...warehouse, needsCompute: true };
      expect(checkAges(compute)).toEqual(AGES);
      expect(checkAges({ ...compute, idle: true })).toEqual(LONG);
      expect(
         checkAges({ ...compute, idle: true, intervalMs: 180 * MINUTE })
            ?.freshMs,
      ).toBe(180 * MINUTE);
   });

   it("is off at interval 0, and on a database not measured, whatever is set", () => {
      expect(checkAges({ ...warehouse, intervalMs: 0 })).toBeUndefined();
      expect(checkAges({ ...warehouse, measured: false })).toBeUndefined();
   });
});

describe("a read of a bound input", () => {
   it("goes on while the last check is fresh", () => {
      expect(need(bound(14), { ages: AGES })).toBe("none");
      expect(need(bound(15), { ages: AGES })).toBe("none");
   });

   it("starts a check beside it after that, for an hour", () => {
      expect(need(bound(16), { ages: AGES })).toBe("beside");
      expect(need(bound(60), { ages: AGES })).toBe("beside");
   });

   it("waits for one when the last is overdue", () => {
      expect(need(bound(61), { ages: AGES })).toBe("wait");
      expect(need(bound(120), { ages: AGES })).toBe("wait");
   });

   it("starts none again so soon after one that did not finish", () => {
      const tried = (checked: number, attempt: number): InputAge => ({
         ...bound(checked),
         lastAttempt: ago(attempt),
      });
      expect(need(tried(40, 10), { ages: AGES })).toBe("none");
      expect(need(tried(40, 16), { ages: AGES })).toBe("beside");
      expect(need(tried(120, 59), { ages: AGES })).toBe("none");
      expect(need(tried(120, 61), { ages: AGES })).toBe("wait");
   });

   it("waits once for a database that gives no answer, and then asks beside", () => {
      const failed = (attempt: number): InputAge => ({
         ...bound(500),
         lastAttempt: ago(attempt),
         unfinished: true,
      });
      expect(need(failed(59), { ages: AGES })).toBe("none");
      expect(need(failed(61), { ages: AGES })).toBe("beside");
      const wake = { last: ago(61), failed: true };
      expect(need({ ...failed(61), mayWake: wake }, { ages: AGES })).toBe(
         "beside",
      );
      // The one that failed might start no warehouse; the last that might did not fail.
      expect(
         need(
            { ...failed(61), mayWake: { ...wake, failed: false } },
            { ages: AGES },
         ),
      ).toBe("wait");
   });

   it("goes by the last check that might start a warehouse, once overdue, where this one may", () => {
      const overdue = { ...bound(200), lastAttempt: ago(5) };
      expect(need(overdue, { ages: AGES })).toBe("none");
      expect(
         need({ ...overdue, mayWake: { last: undefined } }, { ages: AGES }),
      ).toBe("wait");
      expect(
         need({ ...overdue, mayWake: { last: ago(70) } }, { ages: AGES }),
      ).toBe("wait");
      expect(
         need({ ...overdue, mayWake: { last: ago(50) } }, { ages: AGES }),
      ).toBe("none");
      // Before that, each attempt counts.
      const due = { ...bound(40), lastAttempt: ago(5) };
      expect(
         need({ ...due, mayWake: { last: undefined } }, { ages: AGES }),
      ).toBe("none");
   });

   it("keeps the longer ages of its connection", () => {
      expect(need(bound(40), { ages: LONG })).toBe("none");
      expect(need(bound(90), { ages: LONG })).toBe("beside");
      expect(need(bound(121), { ages: LONG })).toBe("wait");
   });
});

describe("a read of an input that is waiting or broken", () => {
   const inputs: InputAge[] = [
      { state: "waiting" },
      { ...bound(2), state: "broken" },
      { ...bound(500), state: "broken" },
   ];

   it("waits for a check, however fresh the last", () => {
      for (const input of inputs) {
         expect(need(input, { ages: AGES })).toBe("wait");
      }
   });

   it("starts none within a minute of the last that covered it, finished or not", () => {
      for (const input of inputs) {
         const tried = (minutes: number) =>
            need({ ...input, lastAttempt: ago(minutes) }, { ages: AGES });
         expect(tried(0.5)).toBe("none");
         expect(tried(1.1)).toBe("wait");
      }
   });
});

describe("a read where age starts no check", () => {
   it("never waits, and starts one check after a load or an edit", () => {
      const inputs: InputAge[] = [
         { state: "waiting" },
         { ...bound(500), state: "broken" },
         bound(500),
      ];
      for (const input of inputs) {
         expect(need(input, { since: ago(5) })).toBe("beside");
         expect(
            need({ ...input, lastAttempt: ago(4) }, { since: ago(5) }),
         ).toBe("none");
      }
   });
});

describe("a repeat where age starts no check", () => {
   const mayWake = {};
   it("comes once an hour for a broken input and a failed check, beside a query that runs there", () => {
      for (const input of [
         { state: "broken" },
         { state: "waiting" },
         { state: "bound", unfinished: true },
      ] as InputAge[]) {
         const tried = (minutes: number, runs = true) =>
            need({
               ...input,
               lastAttempt: ago(minutes),
               ...(runs ? { mayWake } : {}),
            });
         expect(tried(59)).toBe("none");
         expect(tried(61)).toBe("beside");
         expect(tried(61, false)).toBe("none");
      }
   });

   it("comes never for a bound one", () => {
      expect(need({ ...bound(500), mayWake })).toBe("none");
   });
});
