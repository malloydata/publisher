// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { beforeEach, describe, expect, it } from "bun:test";
import { resetInstrumentsForTesting } from "../../telemetry";
import { HeldClock, settled } from "../../test_helpers/check_clock";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import {
   statementAbortSignal,
   withStatementAbort,
} from "../connections/statement_cancel";
import { backgroundWorkInFlight } from "../core/background_work";
import { currentSessionScope, withSessionScope } from "../sessions/scope";
import { ConnectionChecks, endedInTime } from "./connection_checks";
import type { InputName, Reading } from "./read_inputs";

const table = (asked: string): InputName => ({
   connectionName: "wh",
   kind: "table",
   asked,
});
const [A, B, C] = ["a", "b", "c"].map(table);
const READ: Reading = { columns: [] };

let clock: HeldClock;

/** Each read a check made, ended by the test. */
let reads: {
   asked: string[];
   inputs: readonly InputName[];
   end: (r?: Reading, of?: readonly InputName[]) => void;
   fail: () => void;
   /** The signals that would stop it. */
   signals: unknown[];
}[];
let records: { startedAt: number; identity: string; asked: string[] }[];
let readings: Reading[];
let identity: string | undefined;
let broken: InputName[];
/** What the store says is gone, by an earlier check. */
let gone: InputName[];
/** The columns that the loaded versions read of each. */
let columnsOf: Record<string, string[]>;
let checks: ConnectionChecks;

beforeEach(() => {
   clock = new HeldClock();
   reads = [];
   records = [];
   readings = [];
   identity = "one";
   broken = [];
   gone = [];
   columnsOf = {};
   checks = new ConnectionChecks(
      {
         identity: () =>
            identity === undefined
               ? undefined
               : { value: identity, lasting: true },
         read: (inputs) => {
            const { promise, resolve, reject } =
               Promise.withResolvers<Reading[]>();
            reads.push({
               asked: inputs.map((i) => i.asked),
               inputs,
               end: (r = READ, of = inputs) =>
                  resolve(
                     inputs.map((i) =>
                        of.some((o) => o.asked === i.asked) ? r : READ,
                     ),
                  ),
               fail: () => reject(new Error("no session, password=hunter2")),
               signals: [
                  currentSessionScope()?.signal,
                  currentSessionScope()?.waitSignal,
                  statementAbortSignal(),
               ].filter((s) => s !== undefined),
            });
            return promise;
         },
         record: async (check, found) => {
            records.push({
               startedAt: check.startedAt.getTime(),
               identity: check.identity.value,
               asked: found.map((f) => f.input.asked),
            });
            readings.push(...found.map((f) => f.reading));
         },
         broken: () => broken,
         checkedAt: () => undefined,
         columns: ({ asked }) =>
            (columnsOf[asked] ?? []).map((name) => ({ name })),
         lacksMore: ({ asked }, reading) =>
            "gone" in reading && !gone.some((g) => g.asked === asked),
      },
      clock,
   );
});

describe("one check at a time", () => {
   it("is shared by twenty reads of one input", async () => {
      const waits = Array.from({ length: 20 }, () => checks.check([A]));
      expect(reads).toHaveLength(1);
      reads[0].end();
      await Promise.all(waits);
      expect(records).toEqual([
         { startedAt: 0, identity: "one", asked: ["a"] },
      ]);
      expect(reads).toHaveLength(1);
   });

   it("counts as work of the server until it ends, whoever waits for it", async () => {
      const before = backgroundWorkInFlight();
      const first = checks.check([A]);
      const next = checks.check([B]);
      expect(backgroundWorkInFlight()).toBe(before + 1);
      reads[0].end();
      await first;
      expect(backgroundWorkInFlight()).toBe(before + 1);
      reads[1].fail();
      await next;
      expect(backgroundWorkInFlight()).toBe(before);
   });

   it("puts what the running one does not cover into one that follows, for all", async () => {
      const first = checks.check([A]);
      const second = checks.check([B]);
      const third = checks.check([A, C]);
      expect(reads.map((r) => r.asked)).toEqual([["a"]]);
      clock.ms = 7;
      reads[0].end();
      await first;
      expect(reads.map((r) => r.asked)).toEqual([["a"], ["b", "a", "c"]]);
      reads[1].end();
      await Promise.all([second, third]);
      expect(records.map((r) => r.startedAt)).toEqual([0, 7]);
   });

   it("is not stopped with the query or build that started it, nor is the one after it", async () => {
      const { signal } = new AbortController();
      const byOne = (input: InputName) =>
         withSessionScope({ signal, waitSignal: signal }, () =>
            withStatementAbort(signal, () => checks.check([input])),
         );
      const waits = [byOne(A), byOne(B), checks.check([A])];
      reads[0].end();
      await waits[0];
      reads[1].end();
      await Promise.all(waits);
      expect(reads.map((r) => r.signals)).toEqual([[], []]);
   });

   it("is joined only by a caller that accepts its start", async () => {
      clock.ms = 10;
      const ends: string[] = [];
      const wait = (name: string, notBefore: number) =>
         checks.check([A], new Date(notBefore)).then(() => ends.push(name));
      const waits = [wait("starts it", 10), wait("accepts it", 10)];
      clock.ms = 20;
      waits.push(wait("wants a later one", 20));
      reads[0].end();
      await settled();
      expect(ends).toEqual(["starts it", "accepts it"]);
      expect(reads).toHaveLength(2);
      reads[1].end();
      await Promise.all(waits);
      expect(ends).toHaveLength(3);
   });
});

describe("what a check covers", () => {
   it("is what was read since the last one started, and what is broken", async () => {
      checks.noteRead(B);
      checks.noteRead(B);
      const first = checks.check([A]);
      checks.noteRead(C);
      reads[0].end();
      await first;
      broken = [B];
      const second = checks.check([]);
      reads[1].end();
      await second;
      broken = [];
      const third = checks.check([A]);
      reads[2].end();
      await third;
      expect(records.map((r) => r.asked)).toEqual([
         ["a", "b"],
         ["b", "c"],
         ["a"],
      ]);
   });
});

describe("a check that ends otherwise", () => {
   it("drops what it read when the connection's identity changed", async () => {
      const check = checks.check([A]);
      identity = "two";
      reads[0].end();
      await check;
      expect(records).toEqual([]);
   });

   it("drops it when the connection was removed, and reads none that is", async () => {
      const check = checks.check([A]);
      identity = undefined;
      reads[0].end();
      await check;
      await checks.check([A]);
      expect(records).toEqual([]);
      expect(reads).toHaveLength(1);
   });

   it("counts what it could not read, and times itself", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      const done = checks.check([A, B]);
      clock.ms = 2_000;
      reads[0].end({ notFinished: true } as unknown as Reading, [A]);
      await done;
      expect(
         await harness.collectCounter("publisher_input_check_incomplete_total"),
      ).toBe(1);
      const TIME = "publisher_input_check_duration_seconds";
      expect(await harness.collectAttributes(TIME)).toEqual([
         { trigger: "recheck" },
      ]);
      await harness.shutdown();
   });

   it("records that nothing finished when the read fails, with no secret, and goes on", async () => {
      const first = checks.check([A, B]);
      const second = checks.check([C]);
      reads[0].fail();
      await first;
      expect(readings).toHaveLength(2);
      expect(JSON.stringify(readings)).toContain("notFinished");
      expect(JSON.stringify(readings)).not.toContain("hunter2");
      reads[1].end();
      await second;
      expect(records).toHaveLength(2);
   });

   it("ends, and lets the next start, when nothing can be recorded", async () => {
      let tried = 0;
      const refusing = new ConnectionChecks(
         {
            identity: () => ({ value: "one", lasting: true }),
            read: async () => [READ],
            record: async () => {
               tried++;
               throw new Error("the store is away");
            },
            broken: () => [],
            checkedAt: () => undefined,
            columns: () => [],
            lacksMore: () => false,
         },
         clock,
      );
      await refusing.check([A]);
      await refusing.check([A]);
      expect(tried).toBe(2);
   });
});

describe("the wait of a read", () => {
   it("ends with the check, and leaves no timer", async () => {
      const wait = endedInTime(checks.check([A]), clock);
      await clock.pass(4_999);
      reads[0].end();
      expect(await wait).toBe(true);
      expect(clock.timers).toEqual([]);
   });

   it("ends after 5 seconds when the check hangs, which goes on alone", async () => {
      const waits = [1, 2].map(() => endedInTime(checks.check([A]), clock));
      await clock.pass(5_000);
      expect(await Promise.all(waits)).toEqual([false, false]);
      expect(reads).toHaveLength(1);
      reads[0].end();
      await settled();
      expect(records).toHaveLength(1);
   });
});

describe("an input that a read finds gone", () => {
   const GONE: Reading = { gone: true };
   const asked = () => records.map((r) => r.asked);

   it("is recorded only when a read 3 seconds later finds it gone too", async () => {
      for (const [second, recorded] of [
         [GONE, GONE],
         [READ, READ],
         [{ notFinished: "timed out" }, { notFinished: "timed out" }],
      ] as const) {
         records = [];
         readings = [];
         reads = [];
         let ended = false;
         void checks.check([A]).then(() => (ended = true));
         reads[0].end(GONE);
         await settled();
         await clock.pass(2_999);
         expect(reads).toHaveLength(1);
         expect(readings).toEqual([]);
         expect(ended).toBe(false);
         await clock.pass(1);
         expect(reads).toHaveLength(2);
         reads[1].end(second);
         await settled();
         expect(ended).toBe(true);
         expect(readings).toEqual([recorded]);
         expect(clock.timers).toEqual([]);
      }
   });

   it("holds up neither the others of its check nor another check", async () => {
      const both = checks.check([A, B]);
      const other = checks.check([B]);
      reads[0].end(GONE, [A]);
      await other;
      expect(asked()).toEqual([["b"]]);
      const third = checks.check([C]);
      expect(reads[1].asked).toEqual(["c"]);
      reads[1].end();
      await third;
      expect(asked()).toEqual([["b"], ["c"]]);
      await clock.pass(3_000);
      reads[2].end(GONE);
      await both;
      expect(asked()).toEqual([["b"], ["c"], ["a"]]);
   });

   it("is read no sooner for being asked for, nor believed for being read again too soon", async () => {
      const first = checks.check([A]);
      reads[0].end(GONE);
      await settled();
      const again = checks.check([A]);
      expect(reads).toHaveLength(1);
      // A build does ask again, and learns nothing yet.
      await clock.pass(1_000);
      const build = checks.check([A], clock.now());
      reads[1].end(GONE);
      await settled();
      expect(records.flatMap((r) => r.asked)).toEqual([]);
      await clock.pass(2_000);
      reads[2].end(GONE);
      await Promise.all([first, again, build]);
      expect(records.at(-1)).toMatchObject({ startedAt: 3_000, asked: ["a"] });
   });

   it("is believed at once where the last check found it gone", async () => {
      gone = [A];
      const check = checks.check([A]);
      reads[0].end(GONE);
      await check;
      expect(readings).toEqual([GONE]);
      expect(clock.timers).toEqual([]);
   });

   it("lets its callers go when the connection is removed meanwhile", async () => {
      const check = checks.check([A]);
      reads[0].end(GONE);
      await settled();
      identity = undefined;
      await clock.pass(3_000);
      await check;
      expect(reads).toHaveLength(1);
   });

   it("is read twice of the new place when the connection is edited meanwhile", async () => {
      const check = checks.check([A]);
      reads[0].end(GONE);
      await settled();
      identity = "two";
      await clock.pass(3_000);
      reads[1].end(GONE);
      await settled();
      expect(readings).toEqual([]);
      await clock.pass(3_000);
      reads[2].end(GONE);
      await check;
      expect(readings).toEqual([GONE]);
   });

   it("is settled though the second read has to wait for a check that began before it was due", async () => {
      const first = checks.check([A]);
      reads[0].end(GONE);
      await settled();
      await clock.pass(2_000);
      const build = checks.check([A], clock.now());
      await clock.pass(1_000);
      reads[1].end(GONE);
      await settled();
      expect(readings).toEqual([]);
      reads[2].end(GONE);
      await Promise.all([first, build]);
      expect(readings).toEqual([GONE]);
   });
});

describe("a check that could stop the others for good", () => {
   it("ends after a minute when its read never does", async () => {
      const hung = checks.check([A]);
      const next = checks.check([B]);
      await clock.pass(60_000);
      await hung;
      expect(readings).toEqual([
         { notFinished: "no answer within 60 seconds" },
      ]);
      expect(reads[1].asked).toEqual(["b"]);
      reads[1].end();
      await next;
   });

   it("goes on with what is waited for when the broken inputs cannot be told", async () => {
      const first = checks.check([A]);
      const next = checks.check([B]);
      broken = null as never;
      reads[0].end();
      await first;
      expect(reads[1].asked).toEqual(["b"]);
      reads[1].end();
      await next;
   });
});

describe("what a check asks of an input", () => {
   const of = (columns: string[], mayWakeCompute?: true): InputName => ({
      ...A,
      columns: columns.map((name) => ({ name })),
      ...(mayWakeCompute ? { mayWakeCompute } : {}),
   });
   const asked = () => reads.map((r) => r.inputs[0]);

   it("is what every loaded version reads of it", async () => {
      columnsOf = { a: ["id", "total"] };
      const check = checks.check([of(["day"])]);
      expect(asked()).toEqual([of(["day", "id", "total"])]);
      reads[0].end();
      await check;
   });

   it("serves only who needs no more: a new column, or a warehouse to start, goes into the next", async () => {
      const waits = [checks.check([of(["id"])])];
      for (const more of [of(["id"]), of(["total"]), of(["id"], true)]) {
         waits.push(checks.check([more]));
      }
      expect(reads).toHaveLength(1);
      reads[0].end();
      await settled();
      expect(asked()).toEqual([of(["id"]), of(["total", "id"], true)]);
      reads[1].end();
      await Promise.all(waits);
      expect(reads).toHaveLength(2);
   });

   it("is asked again by the second read, with what callers wanted meanwhile", async () => {
      const first = checks.check([of(["id"], true)]);
      reads[0].end({ gone: true });
      await settled();
      const second = checks.check([of(["total"])]);
      await clock.pass(3_000);
      expect(asked()[1]).toEqual(of(["id", "total"], true));
      reads[1].end();
      await Promise.all([first, second]);
   });
});

describe("what a capture read", () => {
   const from = (at: number, value = "one") => ({
      startedAt: new Date(at),
      identity: { value, lasting: true },
   });

   it("is recorded with its own start, and of no other place", async () => {
      clock.ms = 9;
      await checks.take(from(4), [{ input: A, reading: READ }]);
      await checks.take(from(5, "two"), [{ input: B, reading: READ }]);
      expect(records).toEqual([
         { startedAt: 4, identity: "one", asked: ["a"] },
      ]);
      expect(reads).toEqual([]);
   });

   it("is read again before it is believed that an input is gone", async () => {
      await checks.take(from(0), [
         { input: A, reading: { gone: true } },
         { input: B, reading: READ },
      ]);
      expect(records.map((r) => r.asked)).toEqual([["b"]]);
      await clock.pass(3_000);
      expect(reads.map((r) => r.asked)).toEqual([["a"]]);
      reads[0].end({ gone: true });
      await settled();
      expect(records.map((r) => r.asked)).toEqual([["b"], ["a"]]);
   });
});

describe("a quiet connection", () => {
   it("is one that no query or build used, whatever was checked", async () => {
      expect(checks.isQuiet(15)).toBe(true);
      checks.noteUse();
      clock.ms = 15;
      expect(checks.isQuiet(15)).toBe(false);
      clock.ms = 16;
      const check = checks.check([A]);
      reads[0].end();
      await check;
      expect(checks.isQuiet(15)).toBe(true);
   });

   it("stays so until the check that its first read started has ended", async () => {
      expect(checks.isQuiet(15)).toBe(true);
      checks.noteUse();
      const check = checks.check([A]);
      expect(checks.isQuiet(15)).toBe(true);
      reads[0].end();
      await check;
      expect(checks.isQuiet(15)).toBe(false);
   });
});
