// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The periodic flush of DuckDB's allocator: at most one an interval while
// queries run, one a whole interval after they stop, nothing on an idle
// server, and never in the way of a query, a close or an exit.
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterEach, describe, expect, it } from "bun:test";
import { logger } from "../../logger";
import { createIsolatedBuildSession } from "../materialization/run/materialization_build_session";
import {
   hardCloseWhenIdle,
   installDuckDBHardClose,
   onDuckDBActivity,
} from "./duckdb_hard_close";
import {
   allocatorFlusher,
   DUCKDB_FLUSH_INTERVAL_MS,
   startPeriodicDuckDBFlush,
} from "./duckdb_memory_release";

/** A clock whose timers run only as it is moved. */
function fakeClock() {
   let now = 0;
   const timers = new Set<{ at: number; run: () => void; unref: boolean }>();
   return {
      timers,
      setTimer: (run: () => void, ms: number) => {
         const timer = { at: now + ms, run, unref: false };
         timers.add(timer);
         return {
            unref: () => {
               timer.unref = true;
            },
            cancel: () => {
               timers.delete(timer);
            },
         };
      },
      /** Move on by `ms`, running what falls due, each flush to its end. */
      async advance(ms: number) {
         const until = now + ms;
         for (;;) {
            const due = [...timers]
               .filter((t) => t.at <= until)
               .sort((a, b) => a.at - b.at)[0];
            if (!due) break;
            now = due.at;
            timers.delete(due);
            due.run();
            await settle();
         }
         now = until;
      },
      now: () => now,
   };
}

/** Let every callback already queued run. */
const settle = () => new Promise((resolve) => setImmediate(resolve));

const stops: Array<() => void> = [];
afterEach(() => {
   for (const stop of stops.splice(0)) stop();
});

function start(flush?: () => Promise<void>) {
   const clock = fakeClock();
   const flushes: number[] = [];
   let query = () => {};
   const stop = startPeriodicDuckDBFlush({
      flush:
         flush === undefined
            ? async () => {
                 flushes.push(clock.now());
              }
            : () => {
                 flushes.push(clock.now());
                 return flush();
              },
      onActivity: (listener) => {
         query = listener;
         return () => {
            query = () => {};
         };
      },
      setTimer: clock.setTimer,
   });
   stops.push(stop);
   return { clock, flushes, stop, query: () => query() };
}

const EVERY = DUCKDB_FLUSH_INTERVAL_MS;

describe("the periodic flush of DuckDB's allocator", () => {
   it("sets no timer and flushes nothing until a query runs", async () => {
      const { clock, flushes } = start();
      expect(clock.timers.size).toBe(0);
      await clock.advance(10 * EVERY);
      expect(flushes).toEqual([]);
   });

   it("flushes once an interval while queries run, however many there are", async () => {
      const { clock, flushes, query } = start();
      for (let i = 0; i < 40; i++) {
         query();
         query();
         await clock.advance(EVERY / 10);
      }
      expect(flushes).toEqual([EVERY, 2 * EVERY, 3 * EVERY, 4 * EVERY]);
   });

   it("flushes a whole interval after the last query, then leaves no timer", async () => {
      const { clock, flushes, query } = start();
      query();
      await clock.advance(EVERY - 1);
      // Just before the first flush, which is too soon to catch what it frees.
      query();
      await clock.advance(20 * EVERY);
      expect(flushes).toEqual([EVERY, 2 * EVERY]);
      expect(clock.timers.size).toBe(0);
   });

   it("starts again with the next query", async () => {
      const { clock, flushes, query } = start();
      query();
      await clock.advance(10 * EVERY);
      query();
      await clock.advance(10 * EVERY);
      expect(flushes).toEqual([EVERY, 2 * EVERY, 11 * EVERY, 12 * EVERY]);
   });

   it("starts no flush while a slow one runs, and waits an interval after it", async () => {
      let finish = () => {};
      const { clock, flushes, query } = start(
         () => new Promise<void>((resolve) => (finish = resolve)),
      );
      query();
      await clock.advance(EVERY);
      query();
      await clock.advance(5 * EVERY);
      expect(flushes).toEqual([EVERY]);
      finish();
      await settle();
      await clock.advance(EVERY);
      expect(flushes).toEqual([EVERY, 7 * EVERY]);
   });

   it("goes on after a flush that fails, and warns once until one works", async () => {
      const warned: unknown[] = [];
      const warn = logger.warn;
      logger.warn = ((message: unknown) => {
         warned.push(message);
         return logger;
      }) as typeof logger.warn;
      try {
         let fails = true;
         const { clock, flushes, query } = start(async () => {
            if (fails) throw new Error("no flush");
         });
         query();
         await clock.advance(3 * EVERY);
         expect(flushes.length).toBe(2);
         expect(warned.length).toBe(1);
         fails = false;
         query();
         await clock.advance(3 * EVERY);
         fails = true;
         query();
         await clock.advance(3 * EVERY);
         expect(warned.length).toBe(2);
      } finally {
         logger.warn = warn;
      }
   });

   it("keeps no process alive: every timer is unref'd", async () => {
      const { clock, query } = start();
      query();
      expect([...clock.timers].map((t) => t.unref)).toEqual([true]);
      await clock.advance(EVERY);
      expect([...clock.timers].map((t) => t.unref)).toEqual([true]);
   });

   it("stops at once: no timer, no later flush, and nothing waits for one running", async () => {
      const { clock, flushes, query, stop } = start(
         () => new Promise<void>(() => {}),
      );
      query();
      await clock.advance(EVERY);
      query();
      stop();
      query();
      await clock.advance(10 * EVERY);
      expect(flushes).toEqual([EVERY]);
      expect(clock.timers.size).toBe(0);
   });
});

describe("a flush shared", () => {
   it("runs one at a time: whoever asks while one runs gets that one", async () => {
      let finish = () => {};
      let statements = 0;
      const flush = allocatorFlusher(async () => ({
         run: () => {
            statements++;
            return new Promise<void>((resolve) => (finish = resolve));
         },
      }));
      const periodic = flush();
      const governor = flush();
      await settle();
      expect(statements).toBe(1);
      finish();
      await Promise.all([periodic, governor]);
      const next = flush();
      await settle();
      expect(statements).toBe(2);
      finish();
      await next;
   });

   it("fails for everyone who shared it, and the next one runs", async () => {
      let fails = true;
      const flush = allocatorFlusher(async () => ({
         run: async () => {
            if (fails) throw new Error("no flush");
         },
      }));
      const both = await Promise.allSettled([flush(), flush()]);
      expect(both.map((r) => r.status)).toEqual(["rejected", "rejected"]);
      fails = false;
      await flush();
   });
});

describe("what counts as DuckDB activity", () => {
   installDuckDBHardClose();

   function heard() {
      let calls = 0;
      stops.push(onDuckDBActivity(() => calls++));
      return () => calls;
   }

   it("hears a query start and settle, failed ones included", async () => {
      const calls = heard();
      const connection = new DuckDBConnection("activity");
      try {
         await connection.runSQL("SELECT 1");
         const afterOne = calls();
         expect(afterOne).toBeGreaterThanOrEqual(2);
         await expect(connection.runSQL("SELECT nope")).rejects.toThrow();
         expect(calls()).toBeGreaterThanOrEqual(afterOne + 2);
      } finally {
         await connection.close();
         hardCloseWhenIdle(connection);
      }
   });

   it("hears a stream, whose rows a query route reads", async () => {
      const connection = new DuckDBConnection("activity_stream");
      try {
         await connection.runSQL("SELECT 1");
         const calls = heard();
         for await (const row of connection.runSQLStream("SELECT 1 AS n")) {
            expect(row).toBeDefined();
         }
         expect(calls()).toBeGreaterThanOrEqual(2);
      } finally {
         await connection.close();
         hardCloseWhenIdle(connection);
      }
   });

   it("hears a build's own session", async () => {
      const calls = heard();
      const { session, dispose } = createIsolatedBuildSession("activity_build");
      try {
         await session.runSQL("SELECT 1");
         expect(calls()).toBeGreaterThanOrEqual(2);
      } finally {
         await dispose();
      }
   });

   it("fails no query when a listener throws", async () => {
      stops.push(
         onDuckDBActivity(() => {
            throw new Error("listener");
         }),
      );
      const connection = new DuckDBConnection("activity_throw");
      try {
         expect((await connection.runSQL("SELECT 1 AS n")).rows).toEqual([
            { n: 1 },
         ]);
      } finally {
         await connection.close();
         hardCloseWhenIdle(connection);
      }
   });

   it("delays no query and no hard close while a flush hangs", async () => {
      const clock = fakeClock();
      let flushing = false;
      stops.push(
         startPeriodicDuckDBFlush({
            flush: () => {
               flushing = true;
               return new Promise<void>(() => {});
            },
            onActivity: onDuckDBActivity,
            setTimer: clock.setTimer,
         }),
      );
      const connection = new DuckDBConnection("activity_hang");
      await connection.runSQL("SELECT 1");
      await clock.advance(EVERY);
      expect(flushing).toBe(true);
      expect((await connection.runSQL("SELECT 2 AS n")).rows).toEqual([
         { n: 2 },
      ]);
      await connection.close();
      hardCloseWhenIdle(connection);
   });
});
