// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The stall watchdog on a DuckDB stream's fetches: a fetch that returns no
 * rows for `duckdb.streamStallTimeoutMs` is interrupted through DuckDB's own
 * interrupt, fails retryably, and leaves its connection serving the next
 * statement. The stall is forced on a real connection: its first fetch waits
 * for the interrupt and then fetches for real. The livelock itself is not
 * reproducible on demand (about 2 in 12,000 streams under a 1-CPU quota).
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   DuckDBStreamStalledError,
   errorReason,
   internalErrorToHttpError,
} from "../../errors";
import { classifyBuildError } from "../materialization/run/build_failure_class";
import { handleOf } from "../../test_helpers/duckdb_fatal_fake";
import { installSettings } from "../../test_helpers/settings_env";
import { installDuckDBStatementGate } from "./duckdb_statement_gate";

installDuckDBStatementGate();

type Result = { fetchChunk(): Promise<{ rowCount: number } | null> };
type Native = {
   interrupt(): void;
   stream(sql: string): Promise<Result>;
};

/**
 * Make the next stream `connection` opens hold its first fetch: until the
 * handle is interrupted (`until: "interrupt"`), or for `ms`. Then the real
 * fetch runs. Answers how many times the handle was interrupted.
 */
function holdFirstFetch(
   connection: DuckDBConnection,
   hold: { until: "interrupt" } | { ms: number },
): { interrupts: () => number } {
   const native = handleOf(connection) as unknown as Native;
   const { stream, interrupt } = native;
   let interrupts = 0;
   let interrupted!: () => void;
   const onInterrupt = new Promise<void>((resolve) => (interrupted = resolve));
   native.interrupt = () => {
      interrupts++;
      interrupted();
      interrupt.call(native);
   };
   native.stream = async (sql) => {
      native.stream = stream;
      const result = await stream.call(native, sql);
      const fetchChunk = result.fetchChunk.bind(result);
      result.fetchChunk = async () => {
         result.fetchChunk = fetchChunk;
         await ("ms" in hold
            ? new Promise((r) => setTimeout(r, hold.ms))
            : onInterrupt);
         return fetchChunk();
      };
      return result;
   };
   return { interrupts: () => interrupts };
}

/** Make every fetch of the next stream `connection` opens take `ms` before it fetches. */
function slowEveryFetch(
   connection: DuckDBConnection,
   ms: number,
): { interrupts: () => number; fetches: () => number } {
   const native = handleOf(connection) as unknown as Native;
   const { stream, interrupt } = native;
   let interrupts = 0;
   let fetches = 0;
   native.interrupt = () => {
      interrupts++;
      interrupt.call(native);
   };
   native.stream = async (sql) => {
      native.stream = stream;
      const result = await stream.call(native, sql);
      const fetchChunk = result.fetchChunk.bind(result);
      result.fetchChunk = async () => {
         fetches++;
         await new Promise((r) => setTimeout(r, ms));
         return fetchChunk();
      };
      return result;
   };
   return { interrupts: () => interrupts, fetches: () => fetches };
}

async function drain(connection: DuckDBConnection, sql: string) {
   let n = 0;
   for await (const _row of connection.runSQLStream(sql, { rowLimit: 1e6 })) {
      n++;
   }
   return n;
}

describe("a DuckDB stream whose fetch stalls", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "stream-stall-"));
   let connection: DuckDBConnection;
   let restore: (() => void) | undefined;

   const withStallMs = (ms: string) => {
      restore = installSettings({
         env: { PUBLISHER_DUCKDB_STREAM_STALL_TIMEOUT_MS: ms },
      }).restore;
   };

   beforeAll(async () => {
      connection = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      await connection.runSQL("SELECT 1");
   });
   afterEach(() => {
      restore?.();
      restore = undefined;
   });
   afterAll(async () => {
      await connection.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("is interrupted, fails retryably, and the next statement on its connection answers", async () => {
      withStallMs("200");
      const probe = holdFirstFetch(connection, { until: "interrupt" });
      const started = Date.now();
      const failure = await drain(
         connection,
         "SELECT i FROM range(300000) r(i)",
      ).catch((e: unknown) => e);
      expect(failure).toBeInstanceOf(DuckDBStreamStalledError);
      // The watchdog's, then the drain's: this fetch returned a buffered
      // chunk as the interrupt landed, so the result was still open.
      expect(probe.interrupts()).toBe(2);
      expect(Date.now() - started).toBeLessThan(10_000);
      const next = await connection.runSQL("SELECT 42 AS x");
      expect(next.rows).toEqual([{ x: 42 }]);
   });

   it("hands the connection to a statement queued behind it", async () => {
      withStallMs("200");
      holdFirstFetch(connection, { until: "interrupt" });
      const stream = drain(connection, "SELECT i FROM range(1000) r(i)").catch(
         (e: unknown) => e,
      );
      // Queued on the gate the stalled stream holds.
      const queued = connection.runSQL("SELECT 7 AS x");
      expect(await stream).toBeInstanceOf(DuckDBStreamStalledError);
      expect((await queued).rows).toEqual([{ x: 7 }]);
   });

   it("leaves a fetch slower than the bound, but within it, alone", async () => {
      withStallMs("2000");
      const probe = holdFirstFetch(connection, { ms: 300 });
      expect(await drain(connection, "SELECT i FROM range(5000) r(i)")).toBe(
         5000,
      );
      expect(probe.interrupts()).toBe(0);
   });

   it("times each fetch on its own, so a slow stream that keeps returning rows runs past the bound", async () => {
      // Each fetch stays far inside the bound, so a loaded machine's slower
      // fetches do not reach it, and the stream runs well past it in all.
      withStallMs("1000");
      const probe = slowEveryFetch(connection, 150);
      const started = Date.now();
      // Ten chunks of 2048 rows and the empty end: eleven fetches of 150 ms.
      expect(await drain(connection, "SELECT i FROM range(20480) r(i)")).toBe(
         20480,
      );
      expect(Date.now() - started).toBeGreaterThan(1000);
      expect(probe.fetches()).toBeGreaterThan(7);
      expect(probe.interrupts()).toBe(0);
   });

   it("passes a fatal error its interrupted fetch answers through unchanged, for the hard close to judge", async () => {
      withStallMs("200");
      const own = new DuckDBConnection({
         name: "fatal-after-stall",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      try {
         await own.runSQL("SELECT 1");
         const native = handleOf(own) as unknown as Native;
         const { stream, interrupt } = native;
         let interrupted!: () => void;
         const onInterrupt = new Promise<void>((r) => (interrupted = r));
         native.interrupt = () => {
            interrupted();
            interrupt.call(native);
         };
         native.stream = async (sql) => {
            native.stream = stream;
            const result = await stream.call(native, sql);
            result.fetchChunk = async () => {
               await onInterrupt;
               throw new Error("INTERNAL Error: injected after the stall");
            };
            return result;
         };
         const failure = await drain(own, "SELECT i FROM range(10) r(i)").catch(
            (e: unknown) => e,
         );
         expect(failure).not.toBeInstanceOf(DuckDBStreamStalledError);
         expect(String(failure)).toContain(
            "INTERNAL Error: injected after the stall",
         );
      } finally {
         await own.close();
      }
   });

   it("is off at 0", async () => {
      withStallMs("0");
      const probe = holdFirstFetch(connection, { ms: 300 });
      expect(await drain(connection, "SELECT i FROM range(5000) r(i)")).toBe(
         5000,
      );
      expect(probe.interrupts()).toBe(0);
   });

   it("answers a 503 DUCKDB_STREAM_STALLED with Retry-After, which a build retries", () => {
      const error = new DuckDBStreamStalledError(600_000);
      const answer = internalErrorToHttpError(error, { log: false });
      expect(answer.status).toBe(503);
      expect(answer.headers).toEqual({ "Retry-After": "5" });
      expect(answer.json.reason).toBe("DUCKDB_STREAM_STALLED");
      expect(errorReason(error)).toBe("DUCKDB_STREAM_STALLED");
      expect(classifyBuildError(error)).toBe(true);
      expect(error.message).toBe(
         "A DuckDB stream returned no rows for 600 s, so its statement was interrupted. Retry it; if this repeats, a slow read is outlasting duckdb.streamStallTimeoutMs, which the operator can raise or turn off.",
      );
   });
});
