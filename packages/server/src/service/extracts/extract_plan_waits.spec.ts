// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it, jest } from "bun:test";
import {
   DEFAULT_DESCRIBE_TIMEOUT_MS,
   DescribeTimeoutError,
} from "./describe_timeout";
import {
   ExtractPlanWaits,
   LateExtracts,
   NotAskedYetError,
} from "./extract_plan_waits";
import type { ExtractDeclaration } from "./extract_scan";

const WAIT = DEFAULT_DESCRIBE_TIMEOUT_MS;
const never = () => new Promise<never>(() => {});

const extract = (queryName: string, readsConnections: string[], more = {}) =>
   ({ queryName, readsConnections, ...more }) as ExtractDeclaration;

/** The outcome of `wait`, once `ms` have passed: its value, or why it gave up. */
async function after<T>(ms: number, wait: Promise<T>) {
   const outcome = wait.catch((error: unknown) => error);
   jest.advanceTimersByTime(ms);
   return outcome;
}

describe("ExtractPlanWaits", () => {
   let reads: LateExtracts;
   let comparisons: LateExtracts;
   const newPlan = () =>
      new ExtractPlanWaits(
         (d) => new Set(d.readsConnections),
         reads,
         comparisons,
      );
   const answers = async () => "answered";
   /** The names of the late ones, in the order in which `plan` asks them. */
   const late = (plan: ExtractPlanWaits, all: ExtractDeclaration[]) =>
      [...plan.lateOnes(all)].map((d) => d.queryName);
   /** What a read of `d` that never ends comes to, its limit passed. */
   const silence = (plan: ExtractPlanWaits, d: ExtractDeclaration) =>
      after(WAIT, plan.ownRead(d, never));
   beforeEach(() => {
      jest.useFakeTimers();
      reads = new LateExtracts();
      comparisons = new LateExtracts();
   });
   afterEach(() => {
      jest.useRealTimers();
   });

   it("waits once for a silent connection, and starts nothing else on it", async () => {
      const plan = newPlan();
      expect(await silence(plan, extract("a", ["down"]))).toBeInstanceOf(
         DescribeTimeoutError,
      );
      const read = jest.fn(answers);
      expect(
         await after(0, plan.ownRead(extract("b", ["down"]), read)),
      ).toBeInstanceOf(DescribeTimeoutError);
      expect(read).not.toHaveBeenCalled();
      expect(await plan.ownRead(extract("c", ["up"]), read)).toBe("answered");
   });

   it("gives up one extract alone where its connection answers others", async () => {
      const [stuck, other] = [extract("a", ["pg"]), extract("b", ["pg"])];
      const plan = newPlan();
      await plan.ownRead(other, answers);
      await silence(plan, stuck);
      expect(await plan.ownRead(other, answers)).toBe("answered");
      expect(await after(0, plan.ownRead(stuck, answers))).toBeInstanceOf(
         DescribeTimeoutError,
      );
   });

   it("keeps nothing from the others in the plans after the one that found a late extract", async () => {
      const [stuck, other] = [extract("a", ["pg"]), extract("b", ["pg"])];
      await silence(newPlan(), stuck);
      for (let n = 0; n < 3; n++) {
         const plan = newPlan();
         expect(late(plan, [stuck, other])).toEqual(n ? ["a"] : ["b", "a"]);
         expect(await plan.ownRead(other, answers)).toBe("answered");
         await silence(plan, stuck);
      }
   });

   it("waits for late extracts out of their own share, each in its turn", async () => {
      const downs = ["a", "b", "c"].map((n) => extract(n, [`down_${n}`]));
      for (const d of downs) await silence(newPlan(), d);
      const first: string[] = [];
      for (let n = 0; n < 3; n++) {
         const plan = newPlan();
         const [next, ...rest] = [...plan.lateOnes(downs)];
         first.push(next.queryName);
         await silence(plan, next);
         for (const d of rest) {
            expect(await after(0, plan.ownRead(d, never))).toBeInstanceOf(
               DescribeTimeoutError,
            );
         }
         expect(await plan.ownRead(extract("up", ["up"]), answers)).toBe(
            "answered",
         );
      }
      expect(first).toEqual(["a", "b", "c"]);
   });

   it("takes every extract of a connection that was silent as late, until it answers one", async () => {
      const down = ["a", "b", "c"].map((n) => extract(n, ["down"]));
      const well = extract("well", ["up"]);
      await silence(newPlan(), down[0]);
      const plan = newPlan();
      expect(late(plan, [...down, well])).toEqual(["b", "c", "a"]);
      expect(plan.meetsSilence([well])).toBe(false);
      expect(plan.meetsSilence([well, down[1]])).toBe(true);
      // Out of the late ones' share: two others can still wait.
      await silence(plan, down[1]);
      for (const n of ["x", "y"]) {
         expect(await silence(plan, extract(n, [n]))).not.toBeInstanceOf(
            NotAskedYetError,
         );
      }

      const back = newPlan();
      expect(late(back, down)).toEqual(["c", "a", "b"]);
      await back.ownRead(down[2], answers);
      expect(late(newPlan(), [...down, well])).toEqual(["a", "b"]);
   });

   it("takes an answer to an extract of several connections as one of each", async () => {
      const [stuck, both] = [extract("a", ["pg"]), extract("b", ["pg", "up"])];
      await silence(newPlan(), stuck);
      expect(newPlan().meetsSilence([both])).toBe(true);
      await newPlan().ownRead(both, answers);
      expect(newPlan().meetsSilence([both])).toBe(false);
   });

   it("compares last what is in a file with an extract of a silent connection", async () => {
      const at = (name: string, on: string, modelPath: string) =>
         extract(name, [on], { modelPath });
      const down = at("a", "down", "a.malloy");
      const all = [down, at("b", "up", "a.malloy"), at("c", "up", "c.malloy")];
      const compared = () =>
         newPlan()
            .toCompare(all, (d) => d, all)
            .map((d) => d.queryName);
      expect(compared()).toEqual(["a", "b", "c"]);
      await silence(newPlan(), down);
      expect(compared()).toEqual(["c", "a", "b"]);
      await newPlan().ownRead(down, answers);
      expect(compared()).toEqual(["a", "b", "c"]);
   });

   it("gives each silent connection its turn", async () => {
      const all = ["p", "q"].flatMap((on) =>
         [1, 2, 3].map((n) => extract(`${on}${n}`, [on])),
      );
      await silence(newPlan(), all[0]);
      await silence(newPlan(), all[3]);
      const asked: string[] = [];
      for (let n = 0; n < 4; n++) {
         const plan = newPlan();
         const [first] = plan.lateOnes(all);
         asked.push(first.queryName);
         await silence(plan, first);
      }
      expect(asked).toEqual(["p2", "q2", "p3", "q3"]);
   });

   it("knows nothing of a connection that was edited since it was silent", async () => {
      let config = {};
      reads = new LateExtracts(() => config);
      const [a, b] = [extract("a", ["pg"]), extract("b", ["pg"])];
      await silence(newPlan(), a);
      expect(newPlan().meetsSilence([b])).toBe(true);
      config = {};
      expect(newPlan().meetsSilence([b])).toBe(false);
      expect(late(newPlan(), [b])).toEqual([]);
   });

   it("takes an extract that answers again as any other", async () => {
      const [d, up] = [extract("a", ["pg"]), extract("b", ["up"])];
      await silence(newPlan(), d);
      expect(late(newPlan(), [d, up])).toEqual(["a"]);
      await newPlan().ownRead(d, answers);
      expect(late(newPlan(), [d, up])).toEqual([]);
   });

   it("compares none whose file declares an extract on a silent connection", async () => {
      const plan = newPlan();
      const [down, up] = [extract("a", ["down"]), extract("b", ["up"])];
      await silence(plan, down);
      expect(() => plan.comparison(up, [down])).toThrow(DescribeTimeoutError);
      expect(plan.comparison(up, []).ms).toBe(WAIT);
   });

   it("reads an extract whose comparison ran out", async () => {
      const plan = newPlan();
      const d = extract("a", ["up"]);
      await after(WAIT, plan.comparison(d, []).bound("a", never()));
      expect(() => plan.comparison(d, [])).toThrow(DescribeTimeoutError);
      expect(await plan.ownRead(d, answers)).toBe("answered");
      expect(reads.has(d)).toBe(false);
      expect(comparisons.has(d)).toBe(true);
   });

   it("calls no connection silent when it cannot tell which one is", async () => {
      for (const d of [
         extract("two", ["up", "down"]),
         extract("copy", ["lake"], { copies: ["lake.a"] }),
      ]) {
         const plan = newPlan();
         await silence(plan, d);
         for (const name of d.readsConnections) {
            expect(await plan.ownRead(extract(name, [name]), answers)).toBe(
               "answered",
            );
         }
      }
   });

   it("ends a plan's silent waits at one limit, whatever they wait for", async () => {
      const late = Array.from({ length: 9 }, (_, n) =>
         extract(`late${n}`, [`down${n}`]),
      );
      for (const d of late) await silence(newPlan(), d);
      const plan = newPlan();
      let waited = 0;
      const wait = async (start: () => Promise<unknown>) => {
         const before = Date.now();
         let isOver = false;
         const over = start()
            .catch(() => undefined)
            .then(() => (isOver = true));
         for (let i = 0; i < 20; i++) await Promise.resolve();
         if (!isOver) jest.advanceTimersByTime(WAIT);
         await over;
         waited += Date.now() - before;
      };
      for (let n = 0; n < 9; n++) {
         await wait(() => plan.ownRead(extract(`new${n}`, [`c${n}`]), never));
         await wait(() => plan.ownRead(late[n], never));
         await wait(async () =>
            plan.comparison(extract(`q${n}`, ["up"]), []).bound("q", never()),
         );
         await wait(async () => plan.texts().bound("texts", never()));
      }
      expect(waited).toBe(120_000);
   });

   it("counts nothing of the time that a database takes to answer", async () => {
      const plan = newPlan();
      for (let n = 0; n < 10; n++) {
         const slow = () =>
            new Promise((done) => setTimeout(() => done("answered"), WAIT - 1));
         expect(
            await after(WAIT - 1, plan.ownRead(extract(`q${n}`, ["up"]), slow)),
         ).toBe("answered");
      }
   });
});
