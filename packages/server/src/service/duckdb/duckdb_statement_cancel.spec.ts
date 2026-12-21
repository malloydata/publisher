// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A DuckDB statement whose signal aborts is interrupted, not left to finish:
 * db-duckdb's `runSQL` ignores `abortSignal`, so without the statement gate's
 * interrupt a slow statement aborted at 100 ms answers when it is done. Each
 * case runs a real slow `range()` scan.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { QueryCancelledError, QueryTimeoutError } from "../../errors";
import { runWithQueryTimeout } from "../query/query_timeout";
import { resetInstrumentsForTesting } from "../../telemetry";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { streamSqlWithBudget } from "../../controller/stream_helpers";
// Every DuckDB patch the server installs (instance sharing among them), as
// in production and in a CI shard that loads it first.
import "../connections/connection";
import { installDuckDBStatementGate } from "./duckdb_statement_gate";
import { withStatementAbort } from "../connections/statement_cancel";

installDuckDBStatementGate();

/** Seconds of work at any thread count; an interrupt ends it in milliseconds. */
const SLOW =
   "SELECT count(*) AS n FROM range(40000000000) t(i) WHERE i % 7 = 3";
const ALL = { rowLimit: 100_000 };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** `run`'s outcome and how long it took, or "still running" after `boundMs` so a regression fails instead of hanging the file. */
async function settle(
   run: Promise<unknown>,
   boundMs = 3000,
): Promise<{ outcome: unknown; ms: number }> {
   const started = performance.now();
   const outcome = await Promise.race([
      run.then(
         (value) => ({ resolved: value }),
         (error: unknown) => ({ rejected: error }),
      ),
      sleep(boundMs).then(() => "still running"),
   ]);
   return { outcome, ms: performance.now() - started };
}

describe("a DuckDB statement whose signal aborts", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "statement-cancel-"));
   let connection: DuckDBConnection;

   beforeAll(async () => {
      connection = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      await connection.runSQL("SELECT 1", ALL);
   });
   afterAll(async () => {
      await connection.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("is interrupted: runSQL settles in under a second with the abort, the gate is released, and the next statement runs", async () => {
      const ac = new AbortController();
      setTimeout(() => ac.abort(new Error("client disconnected")), 100);
      const { outcome, ms } = await settle(
         connection.runSQL(SLOW, { ...ALL, abortSignal: ac.signal }),
      );
      expect(outcome).toEqual({ rejected: expect.any(QueryCancelledError) });
      const error = (outcome as { rejected: Error }).rejected;
      expect(error.message).toContain("client disconnected");
      // DuckDB's own failure is kept as the cause.
      expect(String((error.cause as Error).message)).toContain("INTERRUPT");
      expect(ms).toBeLessThan(1000);
      // Bounded: a gate left held would park this forever.
      const next = await settle(connection.runSQL("SELECT 42 AS x", ALL), 1000);
      expect(next.outcome).toEqual({
         resolved: { rows: [{ x: 42 }], totalRows: 1 },
      });
   });

   it("is answered as the abort even when it finished first: never rows after the abort", async () => {
      const ac = new AbortController();
      // The native run finishes, then the signal aborts, before the gate
      // hands the rows back: the statement completed, the answer must not.
      const handle = (
         connection as unknown as {
            connection: { run: (sql: string) => Promise<unknown> };
         }
      ).connection;
      const run = handle.run;
      let finished = false;
      handle.run = async function (this: unknown, sql: string) {
         const result = await run.call(this, sql);
         finished = true;
         ac.abort(new Error("late"));
         return result;
      };
      try {
         await expect(
            connection.runSQL("SELECT 1 AS x", {
               ...ALL,
               abortSignal: ac.signal,
            }),
         ).rejects.toBeInstanceOf(QueryCancelledError);
      } finally {
         handle.run = run;
      }
      expect(finished).toBe(true);
      expect((await connection.runSQL("SELECT 2 AS y", ALL)).rows).toEqual([
         { y: 2 },
      ]);
   });

   it("is interrupted while a stream waits for its first chunk, and the stream ends", async () => {
      const ac = new AbortController();
      setTimeout(() => ac.abort(), 100);
      const { outcome, ms } = await settle(
         (async () => {
            let rows = 0;
            for await (const _row of connection.runSQLStream(SLOW, {
               ...ALL,
               abortSignal: ac.signal,
            })) {
               rows++;
            }
            return rows;
         })(),
      );
      // db-duckdb's contract for an aborted stream: a quiet end.
      expect(outcome).toEqual({ resolved: 0 });
      expect(ms).toBeLessThan(1000);
      expect((await connection.runSQL("SELECT 3 AS z", ALL)).rows).toEqual([
         { z: 3 },
      ]);
   });

   it("answers the raw SQL stream path with the abort, not a short result", async () => {
      const ac = new AbortController();
      setTimeout(() => ac.abort(new Error("client disconnected")), 100);
      const { outcome, ms } = await settle(
         streamSqlWithBudget(
            connection,
            SLOW,
            { ...ALL, abortSignal: ac.signal },
            { maxRows: 0, maxBytes: 0 },
         ),
      );
      expect(outcome).toEqual({ rejected: expect.any(Error) });
      expect(ms).toBeLessThan(1000);
   });

   it("is interrupted for a driver call that takes no signal, run under withStatementAbort", async () => {
      const ac = new AbortController();
      setTimeout(() => ac.abort(), 100);
      const { outcome, ms } = await settle(
         withStatementAbort(ac.signal, () =>
            connection.manifestTemporaryTable(SLOW),
         ),
      );
      expect(outcome).toEqual({ rejected: expect.any(QueryCancelledError) });
      expect(ms).toBeLessThan(1000);
      expect((await connection.runSQL("SELECT 4 AS w", ALL)).rows).toEqual([
         { w: 4 },
      ]);
   });

   it("is counted as cancelled at the driver, whether the timer or the client aborts it", async () => {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         const labels = {
            surface: "model",
            dialect: "duckdb",
            // DuckDB's runSQL ignores the signal: only the interrupt counts.
            signalReachesDriver: false,
         } as const;
         await expect(
            runWithQueryTimeout(
               (signal) =>
                  connection.runSQL(SLOW, { ...ALL, abortSignal: signal }),
               100,
               undefined,
               labels,
            ),
         ).rejects.toBeInstanceOf(QueryTimeoutError);
         const client = new AbortController();
         setTimeout(() => client.abort(new Error("client disconnected")), 100);
         await expect(
            runWithQueryTimeout(
               (signal) =>
                  connection.runSQL(SLOW, { ...ALL, abortSignal: signal }),
               0,
               client.signal,
               labels,
            ),
         ).rejects.toBeInstanceOf(QueryCancelledError);
         expect(
            await harness.collectAttributes("publisher_query_cancelled_total"),
         ).toEqual([
            {
               reason: "timeout",
               surface: "model",
               dialect: "duckdb",
               cancelled_at_driver: "true",
            },
            {
               reason: "client",
               surface: "model",
               dialect: "duckdb",
               cancelled_at_driver: "true",
            },
         ]);
      } finally {
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   });

   it("never runs when its signal fires while it waits for the gate", async () => {
      // The holder runs a statement past the waiter's abort.
      const holder = connection.runSQL(
         "SELECT count(*) AS n FROM range(300000000) t(i)",
         ALL,
      );
      const ac = new AbortController();
      const waiter = connection.runSQL(
         "CREATE TEMP TABLE never_made AS SELECT 1 AS v",
         { ...ALL, abortSignal: ac.signal },
      );
      await sleep(10);
      ac.abort();
      await expect(waiter).rejects.toBeInstanceOf(QueryCancelledError);
      await holder;
      const { rows } = await connection.runSQL(
         "SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = 'never_made'",
         ALL,
      );
      expect(Number(rows[0].n)).toBe(0);
   });
});

describe("the interrupt reaches only the aborted statement", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "statement-cancel-"));
   const file = path.join(dir, "shared.duckdb");
   let a: DuckDBConnection;
   let b: DuckDBConnection;

   beforeAll(async () => {
      // One instance (db-duckdb shares it by file), two native connections.
      // Same settings, name included: an instance is shared only by those.
      a = new DuckDBConnection({
         name: "shared",
         databasePath: file,
         workingDirectory: dir,
      });
      b = new DuckDBConnection({
         name: "shared",
         databasePath: file,
         workingDirectory: dir,
      });
   });
   afterAll(async () => {
      await a.close();
      await b.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("another connection's statement on the same instance finishes", async () => {
      const ac = new AbortController();
      const aborted = a.runSQL(SLOW, { ...ALL, abortSignal: ac.signal });
      // Seconds of filtered scan, so it is still running when A is interrupted.
      let otherDone = false;
      const other = b
         .runSQL(
            "SELECT count(*) AS n FROM range(2000000000) t(i) WHERE i % 7 = 3",
            ALL,
         )
         .finally(() => {
            otherDone = true;
         });
      await sleep(50);
      ac.abort();
      await expect(aborted).rejects.toBeInstanceOf(QueryCancelledError);
      // B overlapped the interrupt, and still answers in full.
      expect(otherDone).toBe(false);
      expect(Number((await other).rows[0].n)).toBe(285_714_286);
   });

   it("a connection's shared setup is not cancelled by the first caller's abort", async () => {
      const fresh = new DuckDBConnection({
         name: "fresh",
         databasePath: ":memory:",
         workingDirectory: dir,
         setupSQL: "CREATE TABLE made_in_setup AS SELECT 7 AS v",
      });
      try {
         // The first statement starts the setup, under an aborted signal.
         await expect(
            fresh.runSQL("SELECT 1", {
               ...ALL,
               abortSignal: AbortSignal.abort(),
            }),
         ).rejects.toBeInstanceOf(QueryCancelledError);
         expect(
            (await fresh.runSQL("SELECT v FROM made_in_setup", ALL)).rows,
         ).toEqual([{ v: 7 }]);
      } finally {
         await fresh.close();
      }
   });
});
