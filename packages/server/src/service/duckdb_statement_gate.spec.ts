// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { logger } from "../logger";
import { streamSqlWithBudget } from "../stream_helpers";
import {
   installDuckDBStatementGate,
   withStatementGate,
} from "./duckdb_statement_gate";

installDuckDBStatementGate();

const ROWS = 5000;
const ALL = { rowLimit: 100_000 };
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function drain(
   connection: DuckDBConnection,
   sql: string,
   onRow?: (n: number) => Promise<void>,
): Promise<number> {
   let n = 0;
   for await (const _row of connection.runSQLStream(sql, ALL)) {
      n++;
      await onRow?.(n);
   }
   return n;
}

describe("concurrent statements on one DuckDB connection", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "statement-gate-"));
   let connection: DuckDBConnection;

   beforeAll(async () => {
      connection = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      await connection.runSQL(
         `CREATE TABLE t AS SELECT i AS id FROM range(${ROWS}) r(i)`,
      );
   });
   afterAll(async () => {
      await connection.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   it("returns every row of each of several parallel streams", async () => {
      const shapes: [string, number][] = [
         ["SELECT count(*) AS n FROM t", 1],
         ["SELECT * FROM t LIMIT 13", 13],
         ["SELECT * FROM t", ROWS],
      ];
      for (let round = 0; round < 3; round++) {
         const counts = await Promise.all(
            Array.from({ length: 8 }, (_, i) =>
               drain(connection, shapes[i % shapes.length][0]),
            ),
         );
         expect(counts).toEqual(
            Array.from({ length: 8 }, (_, i) => shapes[i % shapes.length][1]),
         );
      }
   });

   it("does not truncate a slow stream when another statement arrives", async () => {
      const slow = drain(connection, "SELECT * FROM t", async (n) => {
         if (n % 100 === 0) await sleep(2);
      });
      await sleep(5);
      const other = connection.runSQL("SELECT 1 AS one", ALL);
      expect(await slow).toBe(ROWS);
      expect((await other).rows).toEqual([{ one: 1 }]);
   });

   it("frees the connection when a consumer stops early", async () => {
      for await (const _row of connection.runSQLStream(
         "SELECT * FROM t",
         ALL,
      )) {
         break;
      }
      expect(await drain(connection, "SELECT * FROM t")).toBe(ROWS);
   });

   it("lets a stream run the statements it splits off itself", async () => {
      const sql = [
         "CREATE TEMP TABLE gate_scratch AS SELECT 7 AS v",
         "SELECT v FROM gate_scratch",
      ].join("\n-- hack: split on this\n");
      expect(await drain(connection, sql)).toBe(1);
   });

   /** A stream that holds the gate until `release()`, so waiters' timing is not a guess. */
   async function holdGate(): Promise<{
      release: () => void;
      done: Promise<number>;
   }> {
      let release!: () => void;
      const parked = new Promise<void>((r) => (release = r));
      let started!: () => void;
      const first = new Promise<void>((r) => (started = r));
      const done = drain(connection, "SELECT * FROM t", async (n) => {
         if (n === 1) {
            started();
            await parked;
         }
      });
      await first;
      return { release, done };
   }

   it("rejects a stream whose signal fires while it waits at the gate, before the holder finishes", async () => {
      const holder = await holdGate();
      try {
         // The holder is parked until the finally below, so any settle before
         // then came from the waiter's own signal, not from the gate freeing.
         const outcome = await Promise.race([
            streamSqlWithBudget(
               connection,
               "SELECT * FROM t",
               { ...ALL, abortSignal: AbortSignal.timeout(30) },
               { maxRows: 0, maxBytes: 0 },
            ).then(
               () => "resolved",
               () => "rejected",
            ),
            sleep(1500).then(() => "still waiting"),
         ]);
         expect(outcome).toBe("rejected");
      } finally {
         holder.release();
      }
      expect(await holder.done).toBe(ROWS);
      // The abandoned waiter handed its turn on rather than keeping the gate.
      expect(await drain(connection, "SELECT * FROM t")).toBe(ROWS);
   });

   it("does not run a statement whose signal fired while it waited for the gate", async () => {
      const holder = await holdGate();
      const ac = new AbortController();
      const sql =
         "CREATE TEMP TABLE side AS SELECT 1 AS v\n-- hack: split on this\nSELECT 1";
      const waiter = (async () => {
         for await (const _row of connection.runSQLStream(sql, {
            ...ALL,
            abortSignal: ac.signal,
         })) {
            // drained
         }
      })();
      try {
         await sleep(20);
         ac.abort();
         // Bounded, so a waiter that ignores its signal fails this test instead of hanging the file.
         const outcome = await Promise.race([
            waiter.then(() => "resolved"),
            sleep(1500).then(() => "still waiting"),
         ]);
         expect(outcome).toBe("resolved");
      } finally {
         holder.release();
      }
      await holder.done;
      const { rows } = await connection.runSQL(
         "SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = 'side'",
         ALL,
      );
      expect(Number(rows[0].n)).toBe(0);
   });

   it("does not run a statement whose signal fired before it was called", async () => {
      const sql =
         "CREATE TEMP TABLE side_pre AS SELECT 1 AS v\n-- hack: split on this\nSELECT 1";
      for await (const _row of connection.runSQLStream(sql, {
         ...ALL,
         abortSignal: AbortSignal.abort(),
      })) {
         // drained
      }
      const { rows } = await connection.runSQL(
         "SELECT count(*) AS n FROM duckdb_tables() WHERE table_name = 'side_pre'",
         ALL,
      );
      expect(Number(rows[0].n)).toBe(0);
   });

   it("releases the gate when a stream throws", async () => {
      await expect(
         drain(connection, "SELECT * FROM no_such_table"),
      ).rejects.toThrow();
      expect(await drain(connection, "SELECT * FROM t")).toBe(ROWS);
   });

   it("serves a first statement and a first stream issued together", async () => {
      const fresh = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         workingDirectory: fs.mkdtempSync(path.join(dir, "fresh-")),
      });
      try {
         const [stream, run] = await Promise.all([
            drain(fresh, "SELECT * FROM range(3000)"),
            fresh.runSQL("SELECT 1 AS one", ALL),
         ]);
         expect(stream).toBe(3000);
         expect(run.rows).toEqual([{ one: 1 }]);
      } finally {
         await fresh.close();
      }
   });

   it("holds the gate for a body, whose own statements and nested holds pass straight through", async () => {
      const order: string[] = [];
      const held = withStatementGate(connection, async () => {
         await connection.runSQL("SELECT 1 AS one", ALL);
         await withStatementGate(connection, async () => {
            await connection.runSQL("SELECT 2 AS two", ALL);
         });
         await sleep(50);
         order.push("body");
      });
      const other = connection
         .runSQL("SELECT 3 AS three", ALL)
         .then(() => order.push("other"));
      await Promise.all([held, other]);
      expect(order).toEqual(["body", "other"]);
   });
});

type SpiedResult = {
   fetchChunk(): Promise<{ rowCount: number } | null>;
   yieldRowObjectJson(): AsyncIterable<unknown[]>;
};
type SpiedHandle = {
   run(sql: string): Promise<unknown>;
   interrupt(): void;
   stream(sql: string): Promise<SpiedResult>;
};

describe("a stream that ends before its result is read to the end", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "statement-gate-drain-"));
   let connection: DuckDBConnection;

   beforeAll(async () => {
      connection = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         workingDirectory: dir,
      });
      await connection.runSQL(
         `CREATE TABLE t AS SELECT i AS id FROM range(${ROWS}) r(i)`,
      );
   });
   afterAll(async () => {
      await connection.close();
      fs.rmSync(dir, { recursive: true, force: true });
   });

   const handle = () =>
      (connection as unknown as { connection: SpiedHandle }).connection;

   /** What the connection's handle is asked for, in order, until `restore()`. */
   function spy(): { events: string[]; restore: () => void } {
      const native = handle();
      const { run, interrupt, stream } = native;
      const events: string[] = [];
      native.run = (sql) => {
         events.push("run");
         return run.call(native, sql);
      };
      native.interrupt = () => {
         events.push("interrupt");
         interrupt.call(native);
      };
      native.stream = async (sql) => {
         const result = await stream.call(native, sql);
         const fetchChunk = result.fetchChunk.bind(result);
         result.fetchChunk = async () => {
            const chunk = await fetchChunk();
            events.push(!chunk || chunk.rowCount === 0 ? "fetch:end" : "fetch");
            return chunk;
         };
         return result;
      };
      return {
         events,
         restore() {
            Object.assign(native, { run, interrupt, stream });
         },
      };
   }

   /** Stops on a stream's first row, as a reader that has seen enough does. */
   async function readOneRow(options: object = ALL): Promise<void> {
      for await (const _row of connection.runSQLStream(
         "SELECT * FROM t",
         options,
      )) {
         break;
      }
   }

   /** The stream ended with the result interrupted and read to its end, before the next statement. */
   async function expectDrainedBeforeNextStatement(
      events: string[],
   ): Promise<void> {
      const before = events.length;
      await connection.runSQL("SELECT 1 AS one", ALL);
      expect(events.slice(0, before)).toContain("interrupt");
      expect(events[before - 1]).toBe("fetch:end");
      expect(events[before]).toBe("run");
   }

   it("a stream returned early interrupts its handle and reads its result to the end before the next statement on that connection runs", async () => {
      const probe = spy();
      try {
         await readOneRow();
         await expectDrainedBeforeNextStatement(probe.events);
      } finally {
         probe.restore();
      }
   });

   it("a stream read to its end neither interrupts nor fetches again", async () => {
      const probe = spy();
      try {
         expect(await drain(connection, "SELECT * FROM t")).toBe(ROWS);
         expect(probe.events).not.toContain("interrupt");
         expect(probe.events.filter((e) => e === "fetch:end")).toHaveLength(1);
         expect(probe.events.at(-1)).toBe("fetch:end");
      } finally {
         probe.restore();
      }
   });

   it("a stream cut by rowLimit, or by its abortSignal, drains the same way", async () => {
      const limited = spy();
      try {
         expect(await drain(connection, "SELECT * FROM t")).toBe(ROWS);
         limited.events.length = 0;
         for await (const _row of connection.runSQLStream("SELECT * FROM t", {
            rowLimit: 10,
         })) {
            // read to the cap
         }
         await expectDrainedBeforeNextStatement(limited.events);
      } finally {
         limited.restore();
      }

      const aborted = spy();
      try {
         const ac = new AbortController();
         for await (const _row of connection.runSQLStream("SELECT * FROM t", {
            ...ALL,
            abortSignal: ac.signal,
         })) {
            ac.abort();
         }
         await expectDrainedBeforeNextStatement(aborted.events);
      } finally {
         aborted.restore();
      }
   });

   it("a drain that is still producing after 1024 fetches stops and logs duckdb_stream_drain_incomplete once, without DuckDB's text", async () => {
      const native = handle();
      const stream = native.stream;
      let fetches = 0;
      native.stream = async () => ({
         async *yieldRowObjectJson() {
            yield [{ a: 1 }];
            yield [{ a: 2 }];
         },
         async fetchChunk() {
            fetches++;
            return { rowCount: 1 };
         },
      });
      const warn = spyOn(logger, "warn");
      try {
         await readOneRow();
         expect(fetches).toBe(1024);
         const drained = (warn.mock.calls as unknown[][])
            .map(([, meta]) => meta as { code?: string } | undefined)
            .filter((meta) => meta?.code === "duckdb_stream_drain_incomplete");
         expect(drained).toHaveLength(1);
         expect(Object.keys(drained[0]!).sort()).toEqual(["code", "instance"]);
      } finally {
         native.stream = stream;
         warn.mockRestore();
      }
   });

   it("a stream whose pull fails is not drained", async () => {
      const native = handle();
      const stream = native.stream;
      let fetches = 0;
      native.stream = async () => ({
         async *yieldRowObjectJson() {
            yield [{ a: 1 }];
            throw new Error("INTERNAL Error: pull failed");
         },
         async fetchChunk() {
            fetches++;
            return null;
         },
      });
      const probe = spy();
      try {
         await expect(drain(connection, "SELECT * FROM t")).rejects.toThrow(
            /^INTERNAL Error/,
         );
         expect(fetches).toBe(0);
         expect(probe.events).not.toContain("interrupt");
      } finally {
         probe.restore();
         native.stream = stream;
      }
   });

   it("a fetch that throws during the drain ends it, and return() resolves", async () => {
      const native = handle();
      const stream = native.stream;
      native.stream = async () => ({
         async *yieldRowObjectJson() {
            yield [{ a: 1 }];
            yield [{ a: 2 }];
         },
         async fetchChunk() {
            throw new Error("INTERRUPT Error: Interrupted!");
         },
      });
      const warn = spyOn(logger, "warn");
      try {
         const rows = connection
            .runSQLStream("SELECT * FROM t", ALL)
            [Symbol.asyncIterator]();
         await rows.next();
         expect(await rows.return?.(undefined)).toEqual({
            done: true,
            value: undefined,
         });
         expect(warn).not.toHaveBeenCalled();
      } finally {
         native.stream = stream;
         warn.mockRestore();
      }
      // The gate was released: the connection runs its next statement.
      expect(await drain(connection, "SELECT * FROM t")).toBe(ROWS);
   });
});

describe("when db-duckdb's activeDBs moves", () => {
   it("leaves the statement gate and the hard close on and turns off only death detection", async () => {
      // Patches the prototype process-wide, so it runs in a child that installs both on a db-duckdb with no activeDBs.
      const script = `
         import { DuckDBConnection } from "@malloydata/db-duckdb";
         const proto = DuckDBConnection.prototype;
         const stream = proto.runSQLStream;
         DuckDBConnection.activeDBs = undefined;
         const { installDuckDBStatementGate } = await import(${JSON.stringify(path.join(import.meta.dir, "duckdb_statement_gate.ts"))});
         const { installDuckDBHardClose, dbDuckDBBindingFieldsMatch } = await import(${JSON.stringify(path.join(import.meta.dir, "duckdb_hard_close.ts"))});
         installDuckDBStatementGate();
         const gated = proto.runSQLStream !== stream;
         const afterGate = proto.runDuckDBQuery;
         installDuckDBHardClose();
         console.log("RESULT " + JSON.stringify({ gated, hardCloseOn: proto.runDuckDBQuery !== afterGate, deathDetectionOn: dbDuckDBBindingFieldsMatch({ shareKey: "key" }) }));
      `;
      const child = Bun.spawn([process.execPath, "-e", script], {
         cwd: path.join(import.meta.dir, "../.."),
         stdout: "pipe",
         stderr: "pipe",
         timeout: 60_000,
      });
      const [stdout, stderr, exitCode] = await Promise.all([
         new Response(child.stdout).text(),
         new Response(child.stderr).text(),
         child.exited,
      ]);
      expect({ exitCode, stderr: exitCode === 0 ? "" : stderr }).toEqual({
         exitCode: 0,
         stderr: "",
      });
      const line = stdout.split("\n").find((l) => l.startsWith("RESULT "));
      expect(JSON.parse(line!.slice("RESULT ".length))).toEqual({
         gated: true,
         hardCloseOn: true,
         deathDetectionOn: false,
      });
   });
});
