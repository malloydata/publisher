// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The describe's Snowflake session, with no account: the executor internals
 * it reaches into, pinned on a real connection (nothing logs in: the pool
 * makes no session until one is asked for), and its statements' options,
 * cancellation and fate on a deadline, on a stand-in for snowflake-sdk's
 * connection.
 */

import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { describe, expect, it } from "bun:test";
import { PublisherSnowflakeConnection } from "../snowflake_connection";
import {
   DescribeDeadline,
   DescribeTimeoutError,
} from "../../extracts/describe_timeout";
import { describeSnowflakeColumns } from "../../extracts/snowflake_describe";
import {
   executeOne,
   snowflakeExecutorOf,
   withSnowflakeSession,
} from "./snowflake_session";

/** A real Publisher Snowflake connection whose pool opens nothing until asked. */
function realConnection() {
   return new PublisherSnowflakeConnection("sf", {
      connOptions: {
         account: "no-such-account",
         username: "u",
         warehouse: "wh",
         password: "pw",
      },
      poolOptions: { min: 0, max: 1 },
   });
}

describe("the executor internals the describe reaches into", () => {
   it("are on a real SnowflakeConnection, with the arity the describe calls them with", async () => {
      const connection = realConnection();
      try {
         const { pool, init } = snowflakeExecutorOf(connection as never);
         // generic-pool's use(fn, priority): acquires, runs fn, releases on
         // success and destroys on failure.
         expect(typeof pool.use).toBe("function");
         expect(pool.use.length).toBe(2);
         // ensureSessionInitialized(connection, options, timeoutMs).
         expect(init.length).toBe(3);
      } finally {
         await connection.close();
      }
   });

   it("is snowflake-sdk's connection, whose execute takes describeOnly and statement parameters", () => {
      const sdkRequire = createRequire(
         createRequire(require.resolve("@malloydata/db-snowflake")).resolve(
            "snowflake-sdk",
         ),
      );
      const sdk = sdkRequire("snowflake-sdk") as {
         createConnection(o: object): { execute: unknown };
      };
      const conn = sdk.createConnection({
         account: "no-such-account",
         username: "u",
         password: "pw",
      });
      expect(typeof conn.execute).toBe("function");
      const statement = sdkRequire.resolve(
         "./lib/connection/statement.js",
      ) as string;
      const text = readFileSync(statement, "utf8");
      expect(text).toContain("statementOptions.describeOnly");
      expect(text).toContain("statementOptions.parameters");
   });

   it("is refused, naming it, when a connection holds no pool", () => {
      expect(() => snowflakeExecutorOf({} as never)).toThrow(
         "the connection holds no Snowflake session pool",
      );
   });
});

/** A stand-in for snowflake-sdk's connection: answers after `ms`, unless cancelled first. */
function sdkConn(ms: number) {
   const calls: Record<string, unknown>[] = [];
   let cancelled = 0;
   return {
      calls,
      cancelled: () => cancelled,
      execute(options: {
         complete: (
            err: Error | undefined,
            stmt: { getQueryId(): string; cancel(): void },
            rows: Record<string, unknown>[] | undefined,
         ) => void;
      }) {
         calls.push(options as unknown as Record<string, unknown>);
         const stmt = { getQueryId: () => "01b2-9", cancel: () => undefined };
         const timer = setTimeout(
            () => options.complete(undefined, stmt, [{ a: 1 }]),
            ms,
         );
         return {
            cancel: () => {
               cancelled++;
               clearTimeout(timer);
               options.complete(new Error("Query cancelled"), stmt, undefined);
            },
         };
      },
   };
}

describe("executeOne", () => {
   it("runs one statement only, with its binds, and answers its rows and query id", async () => {
      const conn = sdkConn(1);
      const r = await executeOne(conn as never, "SELECT ?", ["x"], 1_000, true);
      expect(r).toEqual({ rows: [{ a: 1 }], queryId: "01b2-9", columns: [] });
      expect(conn.calls[0]).toMatchObject({
         sqlText: "SELECT ?",
         binds: ["x"],
         describeOnly: true,
         parameters: { MULTI_STATEMENT_COUNT: 1 },
      });
   });

   it("cancels the statement at its time", async () => {
      const conn = sdkConn(10_000);
      await expect(
         executeOne(conn as never, "SELECT 1", undefined, 10),
      ).rejects.toThrow("Query cancelled");
      expect(conn.cancelled()).toBe(1);
   });
});

describe("withSnowflakeSession", () => {
   /** A pool that uses as generic-pool does: release on success, destroy on failure. */
   function pool(conn: unknown) {
      const fate: string[] = [];
      const initTimeouts: number[] = [];
      const connection = {
         executor: {
            pool_: {
               use: async <T>(fn: (c: unknown) => Promise<T>) => {
                  try {
                     const r = await fn(conn);
                     fate.push("released");
                     return r;
                  } catch (err) {
                     fate.push("destroyed");
                     throw err;
                  }
               },
            },
            ensureSessionInitialized: async (
               _c: unknown,
               _o: undefined,
               timeoutMs: number,
            ) => {
               initTimeouts.push(timeoutMs);
            },
         },
      };
      return { connection, fate, initTimeouts };
   }

   it("sets the session up within the deadline, and releases it when the describe finishes in time", async () => {
      const p = pool(sdkConn(1));
      const rows = await withSnowflakeSession(
         p.connection as never,
         new DescribeDeadline(5_000),
         async (session) =>
            (await session.query("SELECT 1", undefined, 1_000)).rows,
      );
      expect(rows).toEqual([{ a: 1 }]);
      expect(p.initTimeouts[0]).toBeGreaterThan(0);
      expect(p.initTimeouts[0]).toBeLessThanOrEqual(5_000);
      expect(p.fate).toEqual(["released"]);
   });

   it("answers a timeout at the deadline, and destroys the session rather than releasing it", async () => {
      const conn = sdkConn(10_000);
      const p = pool(conn);
      const deadline = new DescribeDeadline(30);
      await expect(
         withSnowflakeSession(p.connection as never, deadline, (session) =>
            session.query("SELECT 1", undefined, deadline.left("the describe")),
         ),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
      // The statement is cancelled at the time it was given; the session
      // it ran on goes back to no one.
      await new Promise((r) => setTimeout(r, 60));
      expect(conn.cancelled()).toBe(1);
      expect(p.fate).toEqual(["destroyed"]);
   });

   it("answers the deadline, not the cancel, when the statement's own cancel lands before the deadline's timer", async () => {
      // A deadline whose own timer never fires, so the statement's cancel is
      // the only thing that ends the describe: what a statement cancelled at
      // the deadline's moment looks like when its cancel is the first to
      // arrive, which timer ordering decides on a loaded machine.
      const conn = sdkConn(10_000);
      const p = pool(conn);
      const deadline = {
         ms: 20,
         remaining: () => 20,
         left: () => 20,
         bound: <T>(_what: string, work: Promise<T>) => work,
      } as unknown as DescribeDeadline;
      await expect(
         withSnowflakeSession(p.connection as never, deadline, (session) =>
            session.query("SELECT 1", undefined, 20),
         ),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
      expect(conn.cancelled()).toBe(1);
      expect(p.fate).toEqual(["destroyed"]);
   });

   it("destroys a session whose describe finished only after the deadline", async () => {
      const p = pool(sdkConn(1));
      const deadline = new DescribeDeadline(20);
      await expect(
         withSnowflakeSession(p.connection as never, deadline, async () => {
            await new Promise((r) => setTimeout(r, 40));
            return "late";
         }),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
      await new Promise((r) => setTimeout(r, 40));
      expect(p.fate).toEqual(["destroyed"]);
   });
});

describe("executeOne's describe-only row type and its cancel backstop", () => {
   it("answers a describe-only statement's row type from the driver's columns", async () => {
      const conn = {
         execute(options: {
            complete: (
               err: Error | undefined,
               stmt: unknown,
               rows: unknown,
            ) => void;
         }) {
            queueMicrotask(() =>
               options.complete(
                  undefined,
                  {
                     getQueryId: () => "01b2-1",
                     getColumns: () => [
                        {
                           getName: () => "n",
                           getType: () => "fixed",
                           getPrecision: () => 12,
                           getScale: () => 2,
                        },
                     ],
                  },
                  [],
               ),
            );
            return { cancel: () => undefined };
         },
      };
      expect(
         await executeOne(conn as never, "SELECT 1", undefined, 1_000, true),
      ).toEqual({
         rows: [],
         queryId: "01b2-1",
         columns: [{ name: "n", type: "fixed", precision: 12, scale: 2 }],
      });
   });

   it("rejects after the grace when Snowflake never confirms the cancel", async () => {
      let cancels = 0;
      const silent = {
         execute() {
            // Never completes, and its cancel is never confirmed.
            return { cancel: () => void cancels++ };
         },
      };
      const started = Date.now();
      await expect(
         executeOne(silent as never, "SELECT 1", undefined, 10, false, 20),
      ).rejects.toThrow(
         "the statement did not confirm its cancel within 20 ms",
      );
      expect(cancels).toBe(1);
      expect(Date.now() - started).toBeLessThan(1_000);
   });

   it("lets the pool destroy a session whose cancel is never confirmed", async () => {
      const silent = { execute: () => ({ cancel: () => undefined }) };
      const fate: string[] = [];
      const connection = {
         executor: {
            pool_: {
               use: async <T>(fn: (c: unknown) => Promise<T>) => {
                  try {
                     const r = await fn(silent);
                     fate.push("released");
                     return r;
                  } catch (err) {
                     fate.push("destroyed");
                     throw err;
                  }
               },
            },
            ensureSessionInitialized: async () => undefined,
         },
      };
      await expect(
         withSnowflakeSession(
            connection as never,
            new DescribeDeadline(5_000),
            (session) => session.query("SELECT 1", undefined, 10),
         ),
      ).rejects.toThrow("did not confirm its cancel");
      expect(fate).toEqual(["destroyed"]);
   });
});

describe("generic-pool's use, which the describe relies on to destroy a session", () => {
   /** generic-pool, as snowflake-sdk resolves it. */
   const genericPool = createRequire(require.resolve("snowflake-sdk"))(
      "generic-pool",
   ) as {
      createPool<T>(
         factory: { create(): Promise<T>; destroy(r: T): Promise<void> },
         options: object,
      ): {
         use<R>(fn: (r: T) => Promise<R>): Promise<R>;
         drain(): Promise<void>;
         clear(): Promise<void>;
      };
   };

   async function fateOf(fn: () => Promise<unknown>) {
      const created: number[] = [];
      const destroyed: number[] = [];
      let n = 0;
      const pool = genericPool.createPool(
         {
            create: async () => {
               created.push(++n);
               return n;
            },
            destroy: async (r: number) => {
               destroyed.push(r);
            },
         },
         { min: 0, max: 1 },
      );
      await pool.use(fn).catch(() => undefined);
      // A released resource is reused; a destroyed one is replaced.
      await pool.use(async () => undefined);
      await pool.drain();
      await pool.clear();
      return { created, destroyed };
   }

   it("destroys the resource when fn rejects, and reuses it when fn resolves", async () => {
      const rejected = await fateOf(async () => {
         throw new Error("timed out");
      });
      expect(rejected.created).toEqual([1, 2]);
      expect(rejected.destroyed[0]).toBe(1);
      const resolved = await fateOf(async () => "ok");
      expect(resolved.created).toEqual([1]);
   });
});

describe("a describe whose statement's cancel is never confirmed", () => {
   it("answers a timeout at the deadline and destroys the session then, with the statement still in flight", async () => {
      let cancels = 0;
      let inFlight = 0;
      const silent = {
         execute() {
            // Never completes, and its cancel is never confirmed.
            inFlight++;
            return { cancel: () => void cancels++ };
         },
      };
      const fate: { what: string; at: number }[] = [];
      const connection = {
         executor: {
            pool_: {
               use: async <T>(fn: (c: unknown) => Promise<T>) => {
                  try {
                     const r = await fn(silent);
                     fate.push({ what: "released", at: Date.now() });
                     return r;
                  } catch (err) {
                     fate.push({ what: "destroyed", at: Date.now() });
                     throw err;
                  }
               },
            },
            ensureSessionInitialized: async () => undefined,
         },
      };
      const deadline = new DescribeDeadline(30);
      const started = Date.now();
      await expect(
         withSnowflakeSession(connection as never, deadline, (session) =>
            describeSnowflakeColumns(
               session,
               "SELECT 1 AS a",
               new Map(),
               deadline,
            ),
         ),
      ).rejects.toBeInstanceOf(DescribeTimeoutError);
      await new Promise((r) => setTimeout(r, 5));
      expect(inFlight).toBe(1);
      expect(fate.map((f) => f.what)).toEqual(["destroyed"]);
      // At the deadline, not after the cancel's grace period.
      expect(fate[0].at - started).toBeLessThan(500);
   });
});
