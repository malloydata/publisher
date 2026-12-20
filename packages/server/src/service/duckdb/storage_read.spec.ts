// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import * as path from "node:path";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import {
   hardCloseOwnedDuckDBConnections,
   installDuckDBHardClose,
   ownDuckDBConnection,
} from "./duckdb_hard_close";
import { installDuckDBInstanceSharing } from "./duckdb_instance_sharing";
import { installDuckDBStatementGate } from "./duckdb_statement_gate";
import {
   resyncWallClockForTesting,
   wallClockMs,
   withStatementTiming,
} from "./statement_timing";
import {
   beginStorageRead,
   cutByTruncation,
   enableStorageReadLogging,
   nextStorageReadLogEmptyingForTesting,
   setStorageReadLogMaxRowsForTesting,
   type StorageRead,
} from "./storage_read";

// In connection.ts's order: sharing, so a destination's sessions join one
// instance, then the gate, then the hard close.
installDuckDBInstanceSharing();
installDuckDBStatementGate();
installDuckDBHardClose();

/**
 * The oracle is a local HTTP server that serves Parquet files by range and
 * counts what it actually sent: every request, and the body bytes of each
 * GET. A storage read's numbers must equal what the server saw, for the
 * session that made the requests and no other.
 */

const owner = {};

const dir = path.join(tmpdir(), `storage-read-${randomUUID()}`);
mkdirSync(dir, { recursive: true });

/** What the server sent, per file. */
const served = new Map<string, { requests: number; bytes: number }>();
let server: ReturnType<typeof Bun.serve>;

function sentFor(file: string) {
   return served.get(file) ?? { requests: 0, bytes: 0 };
}

beforeAll(async () => {
   server = Bun.serve({
      port: 0,
      async fetch(req) {
         const name = new URL(req.url).pathname.slice(1);
         const file = Bun.file(path.join(dir, name));
         const size = file.size;
         const count = served.get(name) ?? { requests: 0, bytes: 0 };
         served.set(name, count);
         count.requests++;
         const headers = {
            "accept-ranges": "bytes",
            "last-modified": new Date(0).toUTCString(),
            etag: `"${name}"`,
         };
         if (req.method === "HEAD") {
            return new Response(null, {
               headers: { ...headers, "content-length": String(size) },
            });
         }
         const m = /bytes=(\d+)-(\d*)/.exec(req.headers.get("range") ?? "");
         const start = m ? Number(m[1]) : 0;
         const end = m && m[2] ? Number(m[2]) : size - 1;
         count.bytes += end - start + 1;
         return new Response(file.slice(start, end + 1), {
            status: m ? 206 : 200,
            headers: {
               ...headers,
               "content-length": String(end - start + 1),
               ...(m
                  ? { "content-range": `bytes ${start}-${end}/${size}` }
                  : {}),
            },
         });
      },
   });
   // Two files, 20 row groups of 100,000 rows each.
   const writer = ownDuckDB("writer", "writer");
   for (const name of ["a.parquet", "b.parquet"]) {
      await writer.runSQL(
         `COPY (SELECT i, i % 1000 AS g, md5(i::VARCHAR) AS s FROM range(2000000) t(i)) ` +
            `TO '${path.join(dir, name)}' (ROW_GROUP_SIZE 100000)`,
      );
   }
});

afterAll(async () => {
   server?.stop(true);
   await hardCloseOwnedDuckDBConnections(owner);
   rmSync(dir, { recursive: true, force: true });
});

/**
 * A DuckDB connection; connections built with one `instance` tag share one
 * instance, as a destination's sessions do.
 */
function ownDuckDB(name: string, instance: string): DuckDBConnection {
   const connection = new DuckDBConnection({
      name,
      databasePath: ":memory:",
      workingDirectory: ".",
      tempDirectory: path.join(dir, `tmp-${instance}`),
   });
   ownDuckDBConnection(owner, connection);
   return connection;
}

const url = (file: string) => `http://127.0.0.1:${server.port}/${file}`;

/** A destination instance with its read log on, and `sessions` sessions of it. */
async function destination(
   sessions: number,
): Promise<{ tag: string; sessions: DuckDBConnection[] }> {
   const tag = randomUUID();
   const primary = ownDuckDB("lake-0", tag);
   await primary.runSQL("INSTALL httpfs");
   await primary.runSQL("LOAD httpfs");
   await primary.runSQL("SET memory_limit='1GB'");
   await primary.runSQL("SET threads=2");
   expect(await enableStorageReadLogging(primary, "lake")).toBe(true);
   // Built once the primary's instance is open, so each joins it, as a
   // pool's members join theirs (built together, each opens its own).
   const all = [primary];
   for (let i = 1; i < sessions; i++) {
      const member = ownDuckDB(`lake-${i}`, tag);
      await member.runSQL("SELECT 1");
      all.push(member);
   }
   const [one, two] = await Promise.all(
      all.map((s) => s.runSQL("SELECT current_connection_id() AS id")),
   ).then((r) => r.map((x) => String((x.rows[0] as { id: unknown }).id)));
   if (two !== undefined) expect(two).not.toBe(one);
   return { tag, sessions: all };
}

/** Run `sql` on `session` as a served read is run, and read its storageRead. */
async function measured(
   session: DuckDBConnection,
   sql: string,
): Promise<StorageRead> {
   const ticket = beginStorageRead();
   let outcome: ReturnType<typeof ticket.outcome>;
   try {
      const { timing, result } = withStatementTiming(() => {
         ticket.watch();
         return session.runSQL(sql);
      });
      await result;
      await ticket.settled();
      outcome = ticket.outcome(timing);
   } finally {
      ticket.end();
   }
   if (!("storageRead" in outcome)) {
      throw new Error(`no storageRead: ${JSON.stringify(outcome)}`);
   }
   return outcome.storageRead;
}

/** Counts of `file` over `act`, as the server saw them. */
async function serverSaw<T>(
   file: string,
   act: () => Promise<T>,
): Promise<{ requests: number; bytes: number; result: T }> {
   const before = { ...sentFor(file) };
   const result = await act();
   const after = sentFor(file);
   return {
      requests: after.requests - before.requests,
      bytes: after.bytes - before.bytes,
      result,
   };
}

describe("a storage read's numbers", () => {
   it("equal what the server sent, cold and then from the file cache", async () => {
      const { sessions } = await destination(1);
      const sql = `SELECT count(DISTINCT s) FROM '${url("a.parquet")}'`;
      const cold = await serverSaw("a.parquet", () =>
         measured(sessions[0], sql),
      );
      expect(cold.requests).toBeGreaterThan(1);
      expect(cold.result).toEqual({
         httpRequests: cold.requests,
         bytesFetched: cold.bytes,
         rowGroupsRead: 20,
         filesRead: 1,
      });
      // The second read finds every range in the file cache: one HEAD to
      // check the file has not changed, and no bytes.
      const warm = await serverSaw("a.parquet", () =>
         measured(sessions[0], sql),
      );
      expect(warm.requests).toBe(1);
      expect(warm.bytes).toBe(0);
      expect(warm.result).toEqual({
         httpRequests: 1,
         bytesFetched: 0,
         rowGroupsRead: 20,
         filesRead: 1,
      });
   });

   it("count only the row groups a filter leaves", async () => {
      const { sessions } = await destination(1);
      const read = await measured(
         sessions[0],
         `SELECT count(*) FROM '${url("b.parquet")}' WHERE i < 150000`,
      );
      expect(read.rowGroupsRead).toBe(2);
      expect(read.filesRead).toBe(1);
   });

   it("are each query's own when two sessions of one instance read at once", async () => {
      const { sessions } = await destination(2);
      const fresh = (file: string) => `${url(file)}?run=${randomUUID()}`;
      // A query string the cache has not seen, so each read is cold.
      const aUrl = fresh("a.parquet");
      const bUrl = fresh("b.parquet");
      const before = {
         a: { ...sentFor("a.parquet") },
         b: { ...sentFor("b.parquet") },
      };
      const [a, b] = await Promise.all([
         measured(sessions[0], `SELECT sum(i) FROM '${aUrl}'`),
         measured(
            sessions[1],
            `SELECT count(*) FROM '${bUrl}' WHERE i < 150000`,
         ),
      ]);
      const sentA = sentFor("a.parquet");
      const sentB = sentFor("b.parquet");
      expect(a.httpRequests).toBe(sentA.requests - before.a.requests);
      expect(a.bytesFetched).toBe(sentA.bytes - before.a.bytes);
      expect(a.rowGroupsRead).toBe(20);
      expect(b.httpRequests).toBe(sentB.requests - before.b.requests);
      expect(b.bytesFetched).toBe(sentB.bytes - before.b.bytes);
      expect(b.rowGroupsRead).toBe(2);
   });

   it("empty the log once no read is in flight", async () => {
      const { sessions } = await destination(1);
      await measured(sessions[0], `SELECT count(*) FROM '${url("b.parquet")}'`);
      // The truncation runs after the read, behind the session's gate.
      const rows = await sessions[0].runSQL(
         "SELECT count(*) AS n FROM duckdb_logs",
      );
      expect(Number((rows.rows[0] as { n: unknown }).n)).toBe(0);
   });

   it("empty the log while another read has begun but holds no session yet", async () => {
      const { sessions } = await destination(1);
      // Begun and not yet granted a session: it may never reach this
      // instance, so it must not keep the log from being emptied.
      const waiting = beginStorageRead();
      try {
         await measured(
            sessions[0],
            `SELECT count(*) FROM '${url("b.parquet")}?q=${randomUUID()}'`,
         );
      } finally {
         waiting.end();
      }
      const rows = await sessions[0].runSQL(
         "SELECT count(*) AS n FROM duckdb_logs",
      );
      expect(Number((rows.rows[0] as { n: unknown }).n)).toBe(0);
   });

   it("cut each hold by a clock that agrees with DuckDB's to the microsecond", async () => {
      const session = ownDuckDB("clock", randomUUID());
      await session.runSQL("SELECT 1");
      // The JS clock is an offset from the monotonic clock, synced up to a
      // minute ago, and the two drift apart (about 270 microseconds a minute
      // on macOS). Agreement to the microsecond holds from a fresh sync, so
      // take one rather than inherit however old the previous tests left it.
      resyncWallClockForTesting();
      for (let i = 0; i < 20; i++) {
         const before = wallClockMs();
         const rows = await session.runSQL(
            "SELECT epoch_us(get_current_timestamp()) AS us",
         );
         const after = wallClockMs();
         const us = Number((rows.rows[0] as { us: unknown }).us);
         // DuckDB read its clock between our two reads, so its microsecond
         // falls between them: a whole-millisecond clock would miss it.
         expect(us).toBeGreaterThanOrEqual(Math.floor(before * 1000));
         expect(us).toBeLessThanOrEqual(Math.ceil(after * 1000));
      }
   });

   it("say not_logged for a session whose instance does not log", async () => {
      const plain = ownDuckDB("plain", randomUUID());
      const ticket = beginStorageRead();
      const { timing, result } = withStatementTiming(() => {
         ticket.watch();
         return plain.runSQL("SELECT 1");
      });
      await result;
      await ticket.settled();
      ticket.end();
      expect(ticket.outcome(timing)).toEqual({
         storageReadUnavailable: "not_logged",
      });
   });

   it("are read after the statement answers, before the next statement on its session", async () => {
      const { sessions } = await destination(1);
      const ticket = beginStorageRead();
      // The read's statement takes the session first; the next one queues on
      // it at once. The log is read after the statement has answered but
      // before the next statement is granted the session: a read after the
      // gate is released would wait for all of the next statement.
      const { timing, result } = withStatementTiming(() => {
         ticket.watch();
         return sessions[0].runSQL(
            `SELECT sum(i) FROM '${url("b.parquet")}?q=${randomUUID()}'`,
         );
      });
      let nextDone = false;
      const next = sessions[0]
         .runSQL("SELECT count(DISTINCT hash(i)) FROM range(20000000) t(i)")
         .then(() => (nextDone = true));
      await result;
      // The statement answered while its session was still held for the
      // log read: the caller does not wait for it.
      expect(timing.holds?.[0]?.releasedAt).toBeUndefined();
      await ticket.settled();
      expect(nextDone).toBe(false);
      const outcome = ticket.outcome(timing);
      ticket.end();
      expect(outcome).toMatchObject({
         storageRead: { rowGroupsRead: 20, filesRead: 1 },
      });
      await next;
   });

   it("are read on a session whose first statement is the read's own", async () => {
      const { tag } = await destination(1);
      // Joins the logged instance but has run nothing, so the read's
      // statement also runs the session's setup, each setup statement a hold
      // of its own. A hook that waited on that setup would never return.
      const fresh = ownDuckDB("lake-fresh", tag);
      const read = measured(
         fresh,
         `SELECT sum(i) FROM '${url("b.parquet")}?q=${randomUUID()}'`,
      );
      const timedOut = new Promise<"timed out">((resolve) =>
         setTimeout(() => resolve("timed out"), 4_000),
      );
      const outcome = await Promise.race([read, timedOut]);
      expect(outcome).not.toBe("timed out");
      expect(outcome).toMatchObject({ rowGroupsRead: 20, filesRead: 1 });
   });

   it("are whole when a short read on the same instance ends during a long one", async () => {
      const { sessions } = await destination(2);
      const file = `${url("a.parquet")}?long=${randomUUID()}`;
      const before = { ...sentFor("a.parquet") };
      // The long read is granted its session first and is mid-statement when
      // the short one ends. The short one must not empty the log under it,
      // whatever name either reached the destination by.
      const long = beginStorageRead();
      const { timing, result } = withStatementTiming(() => {
         long.watch();
         return sessions[1].runSQL(`SELECT count(DISTINCT s) FROM '${file}'`);
      });
      while (!timing.holds?.length) {
         await new Promise((resolve) => setImmediate(resolve));
      }
      await measured(sessions[0], "SELECT 1");
      await result;
      await long.settled();
      const outcome = long.outcome(timing);
      long.end();
      const sent = sentFor("a.parquet");
      expect(outcome).toMatchObject({
         storageRead: {
            httpRequests: sent.requests - before.requests,
            bytesFetched: sent.bytes - before.bytes,
            rowGroupsRead: 20,
         },
      });
   });

   it("empty a log past its row cap under overlapping reads, and the read it cut says so", async () => {
      const { sessions } = await destination(2);
      // Reads that always overlap never leave the instance with one read in
      // flight. Past the cap the log is emptied anyway, and the long read it
      // cut reports log_emptied rather than a short count.
      setStorageReadLogMaxRowsForTesting(10);
      try {
         const long = beginStorageRead();
         const { timing, result } = withStatementTiming(() => {
            long.watch();
            return sessions[1].runSQL(
               `SELECT count(DISTINCT s) FROM '${url("a.parquet")}?long=${randomUUID()}'`,
            );
         });
         while (!timing.holds?.length) {
            await new Promise((resolve) => setImmediate(resolve));
         }
         const short = await measured(
            sessions[0],
            `SELECT sum(i) FROM '${url("b.parquet")}?short=${randomUUID()}'`,
         );
         // The short read's own rows were counted before the log was emptied.
         expect(short.rowGroupsRead).toBe(20);
         await result;
         await long.settled();
         const outcome = long.outcome(timing);
         long.end();
         expect(outcome).toEqual({ storageReadUnavailable: "log_emptied" });
      } finally {
         setStorageReadLogMaxRowsForTesting();
      }
      // The long read ended alone, so it emptied the log as it went.
      const rows = await sessions[0].runSQL(
         "SELECT count(*) AS n FROM duckdb_logs",
      );
      expect(Number((rows.rows[0] as { n: unknown }).n)).toBe(0);
   });

   it("empty the log even when reading it failed", async () => {
      const { sessions } = await destination(2);
      // A long read keeps the instance busy, so only the cap would empty the
      // log. A read whose log read fails cannot know the log's size, so it
      // empties it anyway: a failure that repeats must not let it grow.
      const long = beginStorageRead();
      const { timing, result } = withStatementTiming(() => {
         long.watch();
         return sessions[1].runSQL(
            `SELECT count(DISTINCT s) FROM '${url("a.parquet")}?long=${randomUUID()}'`,
         );
      });
      while (!timing.holds?.length) {
         await new Promise((resolve) => setImmediate(resolve));
      }
      const session = sessions[0] as unknown as {
         runDuckDBQuery(sql: string): Promise<unknown>;
      };
      const original = session.runDuckDBQuery.bind(session);
      session.runDuckDBQuery = (sql: string) =>
         sql.includes("FROM duckdb_logs WHERE")
            ? Promise.reject(new Error("the log changed shape"))
            : original(sql);
      const ticket = beginStorageRead();
      try {
         const run = withStatementTiming(() => {
            ticket.watch();
            return sessions[0].runSQL(
               `SELECT sum(i) FROM '${url("b.parquet")}?q=${randomUUID()}'`,
            );
         });
         await run.result;
         await ticket.settled();
         expect(ticket.outcome(run.timing)).toEqual({
            storageReadUnavailable: "log_read_failed",
         });
      } finally {
         ticket.end();
         session.runDuckDBQuery = original;
      }
      await result;
      await long.settled();
      const outcome = long.outcome(timing);
      long.end();
      expect(outcome).toEqual({ storageReadUnavailable: "log_emptied" });
   });

   it("are read for a run whose own statements turn the log on", async () => {
      // The run's lookup may open the destination's instance, and so turn
      // its log on, inside the run's timing. That hold ends before the log
      // is on and wrote nothing to read: it must not count as a failed read.
      const session = ownDuckDB("lake-opening", randomUUID());
      await session.runSQL("INSTALL httpfs");
      await session.runSQL("LOAD httpfs");
      const ticket = beginStorageRead();
      try {
         const { timing, result } = withStatementTiming(async () => {
            ticket.watch();
            expect(await enableStorageReadLogging(session, "lake")).toBe(true);
            return session.runSQL(
               `SELECT sum(i) FROM '${url("b.parquet")}?q=${randomUUID()}'`,
            );
         });
         await result;
         await ticket.settled();
         expect(timing.holds?.length).toBe(2);
         expect(ticket.outcome(timing)).toMatchObject({
            storageRead: { rowGroupsRead: 20, filesRead: 1 },
         });
      } finally {
         ticket.end();
      }
   });

   it("never give a short count for a read granted a session while the log is being emptied", async () => {
      const { sessions } = await destination(2);
      // A lone read empties the log inside its hold, as it ends. Catch that
      // moment and begin the next read in it. Nothing waits for the
      // truncation, so the read either is granted after it (a whole count)
      // or during it (log_emptied): never a count missing its deleted rows.
      // The hook resolves as the emptying begins, before it can finish, so
      // the next read begins inside it however fast the truncation is.
      const emptying = nextStorageReadLogEmptyingForTesting();
      const first = measured(
         sessions[0],
         `SELECT count(*) FROM '${url("a.parquet")}?run=${randomUUID()}'`,
      );
      const sawEmptying = await Promise.race([
         emptying.then(() => true),
         first.then(() => false),
      ]);
      if (!sawEmptying) throw new Error("never saw the log being emptied");
      const file = `${url("b.parquet")}?run=${randomUUID()}`;
      const next = beginStorageRead();
      const seen = await serverSaw("b.parquet", async () => {
         const { timing, result } = withStatementTiming(() => {
            next.watch();
            return sessions[1].runSQL(`SELECT sum(i) FROM '${file}'`);
         });
         await result;
         await next.settled();
         next.end();
         return next.outcome(timing);
      });
      await first;
      if ("storageRead" in seen.result) {
         expect(seen.result.storageRead.httpRequests).toBe(seen.requests);
         expect(seen.result.storageRead.bytesFetched).toBe(seen.bytes);
         expect(seen.result.storageRead.rowGroupsRead).toBe(20);
      } else {
         expect(seen.result).toEqual({ storageReadUnavailable: "log_emptied" });
      }
   });

   it("empty the log after a statement that failed", async () => {
      const { sessions } = await destination(1);
      const ticket = beginStorageRead();
      const { result } = withStatementTiming(() => {
         ticket.watch();
         // Reads the file, then fails on its first row.
         return sessions[0].runSQL(
            `SELECT error('fails after reading') FROM '${url("b.parquet")}?run=${randomUUID()}'`,
         );
      });
      await expect(result).rejects.toThrow("fails after reading");
      await ticket.settled();
      ticket.end();
      const rows = await sessions[0].runSQL(
         "SELECT count(*) AS n FROM duckdb_logs",
      );
      expect(Number((rows.rows[0] as { n: unknown }).n)).toBe(0);
   });

   it("say clock_stepped, never a count, when the wall clock steps during a hold", async () => {
      const { sessions } = await destination(1);
      const realNow = Date.now;
      const ticket = beginStorageRead();
      try {
         const { timing, result } = withStatementTiming(() => {
            ticket.watch();
            const running = sessions[0].runSQL(
               `SELECT count(DISTINCT s) FROM '${url("a.parquet")}?run=${randomUUID()}'`,
            );
            // A backward step (an NTP step, a VM resume) while the statement
            // runs: the file server is in this process, so the timer fires
            // inside the hold, and the span read back ends before it began.
            setTimeout(() => {
               const stepped = realNow() - 60_000;
               Date.now = () => stepped;
            }, 0);
            return running;
         });
         await result;
         await ticket.settled();
         expect(ticket.outcome(timing)).toEqual({
            storageReadUnavailable: "clock_stepped",
         });
      } finally {
         Date.now = realNow;
         ticket.end();
         // Re-sync the clock to the restored Date.now before the next test.
         wallClockMs();
      }
   });
});

describe("cutByTruncation", () => {
   it("says a truncation still running cut the hold, whatever the clock says", () => {
      // The clock stepped back a few milliseconds: now is before the start.
      expect(cutByTruncation({ start: 1_000 }, 990, 995)).toBe(true);
      expect(cutByTruncation({ start: 1_000 }, 1_005, 1_010)).toBe(true);
   });

   it("judges a finished truncation by when it ran", () => {
      // Ended before the grant: it took none of the hold's rows.
      expect(cutByTruncation({ start: 900, end: 950 }, 1_000, 1_100)).toBe(
         false,
      );
      // Ran during the hold.
      expect(cutByTruncation({ start: 1_010, end: 1_020 }, 1_000, 1_100)).toBe(
         true,
      );
      // Ended at the grant: the span is half-open, so nothing of the hold.
      expect(cutByTruncation({ start: 900, end: 1_000 }, 1_000, 1_100)).toBe(
         false,
      );
   });
});
