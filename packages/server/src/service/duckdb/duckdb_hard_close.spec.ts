// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { SingleConnectionRuntime } from "@malloydata/malloy";
import * as jsc from "bun:jsc";
import { describe, expect, it, spyOn } from "bun:test";
import { createHash } from "crypto";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   DuckDBInstanceReplacingError,
   DuckDBInstanceUnrecoverableError,
} from "../../errors";
import { logger } from "../../logger";
import {
   failLikeDuckDB,
   INTERNAL_ERROR,
   invalidateInstanceOf,
   onNativeConnect,
   spyOnHandle,
} from "../../test_helpers/duckdb_fatal_fake";
import { resetInstrumentsForTesting } from "../../telemetry";
import { startMetricsHarness } from "../../test_helpers/metrics_harness";
import { threadCount } from "../../test_helpers/thread_count";
import { duckDBKillerOf } from "../../duckdb_fatal";
import * as lockdown from "./duckdb_lockdown";
import {
   abandonedDuckDBInstanceCount,
   bindDuckDBHandle,
   dbDuckDBBindingFieldsMatch,
   dbDuckDBConnectionMembersMatch,
   deadInstanceClosed,
   duckDBCallsInFlight,
   hardCloseOwnedDuckDBConnections,
   hardCloseOutcome,
   hardCloseWhenIdle,
   installDuckDBHardClose,
   instanceOfHandle,
   isDeadDuckDBInstance,
   isInvalidatedDuckDBConnection,
   isKeptDownDuckDBInstance,
   onDuckDBInstanceDead,
   ownDuckDBConnection,
   pendingDuckDBReleases,
   resetDuckDBDeathForTests,
   attachesCatalog,
} from "./duckdb_hard_close";
import {
   heldDownConnections,
   installDuckDBInstanceSharing,
} from "./duckdb_instance_sharing";
import { installDuckDBStatementGate } from "./duckdb_statement_gate";
import { unrecoverableEntries } from "../server_root/environment_store";

installDuckDBInstanceSharing();
// As connection.ts installs them: the gate's stream body drains a result cut short.
installDuckDBStatementGate();
installDuckDBHardClose();

/**
 * A connection on an instance of its own (a unique working directory is part
 * of db-duckdb's share key), with a pool large enough that a leaked instance
 * shows: four threads, three of them workers.
 */
function ownInstance(): { connection: DuckDBConnection; dir: string } {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "hard-close-"));
   const connection = new DuckDBConnection({
      name: "duckdb",
      databasePath: ":memory:",
      workingDirectory: dir,
      threads: 4,
   });
   return { connection, dir };
}

/** Open, use and retire `cycles` instances; the thread growth across them. */
/**
 * Open, use and retire `cycles` instances; the thread growth across them.
 *
 * Every retired connection and its native handle stays reachable until the
 * count is taken, as a model or a served copy can keep one in production. A
 * refcount close then holds each instance's pool by construction, rather than
 * until whenever a GC happens to finalize the handle (which can run during
 * the loop on a slow runner), and a hard close must free it anyway.
 */
async function churn(cycles: number, hardClose: boolean): Promise<number> {
   const held: { connection: DuckDBConnection; handle: unknown }[] = [];
   // Let the GC finalize what earlier specs in this process retired with a
   // refcount close first. A pool it frees during the loop would lower the
   // growth counted here, and the mutation check below would read short.
   Bun.gc(true);
   await new Promise((resolve) => setTimeout(resolve, 200));
   Bun.gc(true);
   const before = threadCount()!;
   for (let i = 0; i < cycles; i++) {
      const { connection, dir } = ownInstance();
      const owner = {};
      ownDuckDBConnection(owner, connection);
      // Parallel enough to start every worker in the pool.
      await connection.runSQL(
         "SELECT count(*) FROM range(2000000) t(x) WHERE x % 7 = 0",
      );
      held.push({
         connection,
         handle: (connection as unknown as { connection: unknown }).connection,
      });
      await connection.close();
      if (hardClose) hardCloseOwnedDuckDBConnections(owner);
      fs.rmSync(dir, { recursive: true, force: true });
   }
   const grew = threadCount()! - before;
   // Free what the refcount close left, so the next test starts clean.
   if (!hardClose) {
      for (const { handle } of held) {
         (handle as { disconnectSync(): void }).disconnectSync();
      }
   }
   return grew;
}

describe("DuckDB hard close", () => {
   it("finds db-duckdb's connection classes exactly as audited", () => {
      // The in-flight count proves a handle idle only while runDuckDBQuery and
      // runSQLStream are the sole native paths. A db-duckdb upgrade that adds
      // or removes a member turns the hard close off and fails here: audit the
      // new members for native use, then update the lists in
      // duckdb_hard_close.ts.
      expect(dbDuckDBConnectionMembersMatch()).toBe(true);
   });

   it("finds db-duckdb's connection source exactly as audited", () => {
      // The member audit sees names only. The patches here and in
      // duckdb_instance_sharing.ts also rely on what these files' bodies do and
      // on their instance fields (closed, connection, connecting, setupError,
      // normalized, shareKey, activeDBs). After a db-duckdb upgrade, re-audit
      // those, then update the hashes. duckdb_statement_gate.ts reproduces
      // runSQLStream's body, so a changed connection hash means re-audit it too.
      const dist = path.dirname(require.resolve("@malloydata/db-duckdb"));
      const sha = (file: string) =>
         createHash("sha256")
            .update(
               fs
                  .readFileSync(path.join(dist, file), "utf8")
                  .replace(/\r\n/g, "\n"),
            )
            .digest("hex");
      expect({
         connection: sha("duckdb_connection.js"),
         common: sha("duckdb_common.js"),
      }).toEqual({
         connection:
            "f85490ba60b01827305a8949e2ebd407782e03ee522f7fc5d55f761ce0d26add",
         common:
            "4488f85f959e1b1ac8b472ef3220f8c15a302ebf32efa36a721104d43f85fd40",
      });
   });

   it.skipIf(threadCount() === undefined)(
      "frees each retired instance's threads at once, where a refcount close leaves them to the GC",
      async () => {
         const cycles = 20;
         // The retired handles stay reachable throughout (see churn), so no
         // GC can free a pool: only the hard close does.
         const hard = await churn(cycles, true);
         expect(hard).toBeLessThan(4);
         // The mutation check, run in-place: the same loop without the hard
         // close keeps every instance (three workers each). If this stops
         // growing, the test above proves nothing.
         const soft = await churn(cycles, false);
         // Three workers per retired instance would grow it by about 3 ×
         // cycles; at least one per cycle says the instances were kept. A
         // finalizer from an earlier spec can still free a pool during the
         // loop, so this is the floor, not the expected growth.
         expect(soft).toBeGreaterThanOrEqual(cycles - 4);
         expect(soft).toBeGreaterThan(hard + cycles / 2);
      },
   );

   it("waits for a query in flight, which completes, and then disconnects", async () => {
      const { connection, dir } = ownInstance();
      try {
         await connection.runSQL("SELECT 1");
         const query = connection.runSQL(
            "SELECT count(*) AS n FROM range(300000000) t(x) WHERE x % 7 = 0",
         );
         // Let the query reach native code before retiring the connection.
         await new Promise((resolve) => setTimeout(resolve, 50));
         await connection.close();
         hardCloseWhenIdle(connection);
         expect(hardCloseOutcome(connection)).toBe("deferred");

         const result = await query;
         expect(Number(result.rows[0].n)).toBe(42857143);
         expect(hardCloseOutcome(connection)).toBe("disconnected");
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("waits for a stream being read, and disconnects when its reader returns", async () => {
      const { connection, dir } = ownInstance();
      try {
         const stream = connection.runSQLStream(
            "SELECT x FROM range(100000) t(x)",
            { rowLimit: 100000 },
         );
         const first = await stream.next();
         expect(first.done).toBe(false);
         await connection.close();
         hardCloseWhenIdle(connection);
         expect(hardCloseOutcome(connection)).toBe("deferred");

         // The reader goes on after the close, and stops early.
         const second = await stream.next();
         expect(second.done).toBe(false);
         await stream.return?.(undefined);
         expect(hardCloseOutcome(connection)).toBe("disconnected");
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("leaves a model compiled before the close failing cleanly after it", async () => {
      const { connection, dir } = ownInstance();
      try {
         const model = new SingleConnectionRuntime({
            connection,
         } as never).loadModel(
            'source: s is duckdb.sql("SELECT 1 AS n") extend { measure: c is count() }',
         );
         const query = model.loadQuery("run: s -> { aggregate: c }");
         expect((await query.run()).data.toObject()).toEqual([{ c: 1 }]);
         await connection.close();
         hardCloseWhenIdle(connection);
         expect(hardCloseOutcome(connection)).toBe("disconnected");

         // The compiled query, and a fresh compile against the same model,
         // both refuse with an error rather than reaching the freed database.
         await expect(query.run()).rejects.toThrow(/closed|not open/i);
         await expect(
            model.loadQuery("run: s -> { group_by: n }").run(),
         ).rejects.toThrow();
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("never disconnects a connection that is still open", async () => {
      const { connection, dir } = ownInstance();
      try {
         await connection.runSQL("SELECT 1");
         hardCloseWhenIdle(connection);
         expect(hardCloseOutcome(connection)).toBe("skipped");
         expect((await connection.runSQL("SELECT 2 AS n")).rows).toEqual([
            { n: 2 },
         ]);
         await connection.close();
         hardCloseWhenIdle(connection);
         expect(hardCloseOutcome(connection)).toBe("disconnected");
      } finally {
         fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

const INVALIDATED_ERROR =
   'FATAL Error: Failed: database has been invalidated because of a previous fatal error. The database must be restarted prior to being used again.\nOriginal error: "Attempted to dereference shared_ptr that is NULL!"';

/** `error` is the retryable refusal a sibling gets when its instance dies under it, caused by what DuckDB said and never quoting it. */
function expectReplacingFor(error: unknown, cause: RegExp): void {
   expect(error).toBeInstanceOf(DuckDBInstanceReplacingError);
   expect((error as Error).message).not.toMatch(/INTERNAL|INTERRUPT|FATAL/);
   expect(((error as Error).cause as Error).message).toMatch(cause);
}

/** The meta of each abandon log `spy` caught. */
function abandonLogs(spy: { mock: { calls: unknown[][] } }): unknown[] {
   return spy.mock.calls
      .map(([, meta]) => meta as { code?: string } | undefined)
      .filter((meta) => meta?.code === "duckdb_instance_abandoned");
}

/** The node-api handle, as far as these tests drive it. */
type Handle = {
   run(sql: string): Promise<unknown>;
   stream(sql: string): Promise<unknown>;
   interrupt(): void;
   disconnectSync(): void;
};
const handleOf = (connection: DuckDBConnection) =>
   (connection as unknown as { connection: Handle }).connection;
const activeDBOf = (connection: DuckDBConnection) =>
   DuckDBConnection.activeDBs[
      (connection as unknown as { shareKey: string }).shareKey
   ];

/** A connection on the instance of `dir` (one share key per directory), its open started. */
function connectionIn(dir: string): DuckDBConnection {
   return new DuckDBConnection({
      name: "duckdb",
      databasePath: ":memory:",
      workingDirectory: dir,
      threads: 2,
   });
}

/** A connection on the instance of `dir`, opened. */
async function openIn(dir: string): Promise<DuckDBConnection> {
   const connection = connectionIn(dir);
   await connection.runSQL("SELECT 1");
   return connection;
}

/** A wrapper whose class name only the dropped-stream test uses, so a heap snapshot finds it. */
class DroppedStreamWrapper extends DuckDBConnection {}

/**
 * Open a connection on the instance of `dir`, read one row of a stream, and
 * close it with the stream unfinished. Returns its instance and weak
 * references to the wrapper and the stream: nothing else keeps either
 * reachable.
 */
async function dropUnfinishedStream(dir: string) {
   const connection = new DroppedStreamWrapper({
      name: "duckdb",
      databasePath: ":memory:",
      workingDirectory: dir,
      threads: 2,
   });
   await connection.runSQL("SELECT 1");
   const activeDB = activeDBOf(connection);
   const stream = connection
      .runSQLStream("SELECT i FROM range(10000) t(i)", { rowLimit: 10000 })
      [Symbol.asyncIterator]();
   await stream.next();
   await connection.close();
   return {
      activeDB,
      wrapper: new WeakRef(connection),
      stream: new WeakRef(stream),
   };
}

/**
 * The shortest chain of strong references from a GC root to an object of
 * class `className`, as `root(<reason>) -> Class` then `<edge> -> Class`
 * steps; null when the object is alive but no root in the heap graph reaches
 * it (it is held from outside the graph, as by a conservatively scanned
 * stack word); undefined when no such object is alive (the snapshot's own
 * collection freed it).
 */
function strongPathTo(className: string): string[] | null | undefined {
   // Bun's own heap snapshot of the GC graph, which bun:jsc's types omit.
   const snapshot = (
      jsc as unknown as { generateHeapSnapshotForDebugging(): unknown }
   ).generateHeapSnapshotForDebugging() as {
      nodes: Array<number | string>;
      nodeClassNames: string[];
      edges: number[];
      edgeTypes: string[];
      edgeNames: string[];
      roots: number[];
      labels: string[];
   };
   // Nodes are [id, size, class, flags, label, cell, wrapped]; edges are
   // [from, to, type, name]; roots are [node, reason, reachability].
   const classOf = new Map<number, string>();
   for (let i = 0; i < snapshot.nodes.length; i += 7) {
      classOf.set(
         snapshot.nodes[i] as number,
         snapshot.nodeClassNames[snapshot.nodes[i + 2] as number],
      );
   }
   const targets = new Set(
      [...classOf].filter(([, c]) => c === className).map(([id]) => id),
   );
   if (targets.size === 0) return undefined;
   const out = new Map<number, Array<[number, string]>>();
   for (let i = 0; i < snapshot.edges.length; i += 4) {
      const [from, to, type, name] = snapshot.edges.slice(i, i + 4);
      const kind = snapshot.edgeTypes[type];
      const label =
         kind === "Index"
            ? `[${name}]`
            : kind === "Internal"
              ? "(internal)"
              : snapshot.edgeNames[name];
      // Appended in place: copying the list per edge is quadratic in a large heap.
      const edges = out.get(from);
      if (edges) edges.push([to, label]);
      else out.set(from, [[to, label]]);
   }
   const reachedFrom = new Map<number, [number, string]>();
   const queue: number[] = [];
   for (let i = 0; i < snapshot.roots.length; i += 3) {
      const id = snapshot.roots[i];
      if (reachedFrom.has(id)) continue;
      reachedFrom.set(id, [
         -1,
         `root(${snapshot.labels[snapshot.roots[i + 1]]})`,
      ]);
      queue.push(id);
   }
   for (let head = 0; head < queue.length; head++) {
      const id = queue[head];
      if (targets.has(id)) {
         const path: string[] = [];
         for (let at = id; at !== -1; ) {
            const [from, label] = reachedFrom.get(at)!;
            path.unshift(`${label} -> ${classOf.get(at)}`);
            at = from;
         }
         return path;
      }
      for (const [to, label] of out.get(id) ?? []) {
         if (reachedFrom.has(to)) continue;
         reachedFrom.set(to, [id, label]);
         queue.push(to);
      }
   }
   return null;
}

/** Count the `closeSync` calls an instance gets, and run them. */
function countCloses(activeDB: ReturnType<typeof activeDBOf>) {
   const instance = activeDB.instance as { closeSync(): void };
   const closeSync = instance.closeSync.bind(instance);
   const counter = { calls: 0 };
   instance.closeSync = () => {
      counter.calls++;
      closeSync();
   };
   return counter;
}

/**
 * Make a statement on `connection`'s native handle fail with `message`, the
 * way DuckDB does, where `when` accepts its text. Returns the real
 * `disconnectSync` and a count of the disconnects the handle was asked for.
 */
function failOn(
   connection: DuckDBConnection,
   message: string,
   when: (sql: string) => boolean = () => true,
) {
   const handle = handleOf(connection);
   const disconnect = handle.disconnectSync.bind(handle);
   const probe = { disconnects: 0, disconnect };
   failLikeDuckDB(handle, message, when);
   handle.disconnectSync = () => {
      probe.disconnects++;
      disconnect();
   };
   return probe;
}

/** Count the interrupts `connection`'s handle is asked for, and run them. */
function countInterrupts(connection: DuckDBConnection) {
   const handle = handleOf(connection);
   const interrupt = handle.interrupt.bind(handle);
   const probe = { interrupts: 0 };
   handle.interrupt = () => {
      probe.interrupts++;
      interrupt();
   };
   return probe;
}

/** A statement on `connection` that ends only when its handle is interrupted, as a long DuckDB scan does. */
function holdUntilInterrupted(connection: DuckDBConnection) {
   const handle = handleOf(connection);
   let end!: (error: Error) => void;
   const running = new Promise<never>((_, reject) => (end = reject));
   const probe = { interrupts: 0, end };
   handle.run = () => running;
   handle.interrupt = () => {
      probe.interrupts++;
      end(new Error("INTERRUPT Error: Interrupted!"));
   };
   return probe;
}

/** A statement on `connection` that stays in flight until `release` is called. */
function holdStatement(connection: DuckDBConnection, outcome: () => unknown) {
   let release!: () => void;
   const gate = new Promise<void>((resolve) => (release = resolve));
   let entered!: () => void;
   const started = new Promise<void>((resolve) => (entered = resolve));
   handleOf(connection).run = async () => {
      entered();
      await gate;
      return outcome();
   };
   return { release, started };
}

/** Retire a connection and hard-close it. */
async function retire(connection: DuckDBConnection): Promise<void> {
   await connection.close();
   hardCloseWhenIdle(connection);
}

/**
 * Retire `retired` idle, then kill its plain instance from a sibling: whether
 * the retired handle had disconnected by the time the dead instance closed.
 */
async function heldAtDeath(
   dir: string,
   retired: DuckDBConnection,
): Promise<boolean> {
   const sibling = await openIn(dir);
   const activeDB = activeDBOf(sibling);
   const probe = failOn(retired, "", () => false);
   await retired.close();
   failOn(sibling, INTERNAL_ERROR);
   await expect(sibling.runSQL("SELECT 2")).rejects.toThrow(/^INTERNAL Error:/);
   expect(isDeadDuckDBInstance(activeDB)).toBe(true);
   expect(await deadInstanceClosed(activeDB)).toBe("closed");
   const held = probe.disconnects > 0;
   hardCloseWhenIdle(retired);
   expect(probe.disconnects).toBe(1);
   return held;
}

/**
 * A connection opened on `dir`'s instance and dropped. `collected()` returns
 * once the wrapper has been garbage-collected, which is what empties the
 * record's WeakRef.
 */
async function orphanIn(dir: string) {
   const connection = await openIn(dir);
   const probe = failOn(connection, "", () => false);
   const wrapper = new WeakRef(connection);
   return {
      probe,
      handle: handleOf(connection) as object,
      async collected() {
         for (let round = 0; round < 20 && wrapper.deref(); round++) {
            await settle();
            Bun.gc(true);
         }
         expect(wrapper.deref()).toBeUndefined();
      },
   };
}

/** Let the closes a death started run to their end. */
const settle = () => new Promise<void>((resolve) => setImmediate(resolve));

/**
 * Kill `connection`'s instance with an INTERNAL error while a second statement
 * on the wrapper is pending (queued by the statement gate when it is loaded,
 * in flight otherwise) and, where it runs, fails with FATAL once released.
 * Returns the release, which resolves to how that statement settled.
 */
async function dieWithFatalPending(connection: DuckDBConnection) {
   let releaseDying!: () => void;
   let releasePending!: () => void;
   const dyingGate = new Promise<void>((resolve) => (releaseDying = resolve));
   const pendingGate = new Promise<void>(
      (resolve) => (releasePending = resolve),
   );
   handleOf(connection).run = async (sql: string) => {
      if (sql.includes("dying")) {
         await dyingGate;
         invalidateInstanceOf(handleOf(connection));
         throw new Error(INTERNAL_ERROR);
      }
      await pendingGate;
      throw new Error(INVALIDATED_ERROR);
   };
   const dying = connection.runSQL("SELECT 'dying'");
   const pending = connection
      .runSQL("SELECT 'pending'")
      .catch((error: unknown) => error);
   await settle();
   releaseDying();
   await expect(dying).rejects.toThrow(/^INTERNAL Error:/);
   return async () => {
      releasePending();
      return pending;
   };
}

async function inTempDir(body: (dir: string) => Promise<void>): Promise<void> {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "hard-close-"));
   try {
      await body(dir);
   } finally {
      resetDuckDBDeathForTests();
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

describe("DuckDB instance death", () => {
   it("an INTERNAL error kills the handle's bound instance once and notifies listeners", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const activeDB = activeDBOf(connection);
         const dead: unknown[] = [];
         const unsubscribe = onDuckDBInstanceDead((instance) =>
            dead.push(instance),
         );
         expect(isDeadDuckDBInstance(activeDB)).toBe(false);
         expect(isInvalidatedDuckDBConnection(connection)).toBe(false);

         // A statement in flight on a second wrapper (the statement gate runs one per wrapper).
         const other = await openIn(dir);
         const held = holdStatement(other, () => {
            throw new Error(INVALIDATED_ERROR);
         });
         const pending = other
            .runSQL("SELECT 5")
            .catch((error: unknown) => error as Error);
         await held.started;

         failOn(connection, INTERNAL_ERROR);
         await expect(connection.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);
         expect(isInvalidatedDuckDBConnection(connection)).toBe(true);
         expect(dead).toEqual([activeDB]);

         // Every later statement fails with FATAL; the instance dies once.
         held.release();
         expectReplacingFor(await pending, /^FATAL Error:/);
         expect(dead).toHaveLength(1);

         // A closed wrapper still answers.
         await retire(connection);
         expect(isInvalidatedDuckDBConnection(connection)).toBe(true);

         // An unsubscribed listener hears nothing more.
         unsubscribe();
         const next = await openIn(dir);
         failOn(next, INTERNAL_ERROR);
         await expect(next.runSQL("SELECT 2")).rejects.toThrow();
         expect(isInvalidatedDuckDBConnection(next)).toBe(true);
         expect(dead).toHaveLength(1);
         await retire(next);
      });
   });

   it("an INTERNAL error mid-stream kills the instance", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         failOn(connection, INTERNAL_ERROR);
         await expect(
            (async () => {
               for await (const row of connection.runSQLStream("SELECT 1")) {
                  void row;
               }
            })(),
         ).rejects.toThrow(/^INTERNAL Error:/);
         expect(isInvalidatedDuckDBConnection(connection)).toBe(true);
         await retire(connection);
      });
   });

   it("a retired wrapper's FATAL on the dead instance never marks the fresh instance under the same share key", async () => {
      await inTempDir(async (dir) => {
         const old = await openIn(dir);
         const sibling = await openIn(dir);
         const first = activeDBOf(old);
         expect(activeDBOf(sibling)).toBe(first);

         // A statement already running on `old` when the instance dies.
         const held = holdStatement(old, () => {
            throw new Error(INVALIDATED_ERROR);
         });
         const settled = old
            .runSQL("SELECT 9")
            .catch((error: unknown) => error);
         await held.started;

         failOn(sibling, INTERNAL_ERROR);
         await expect(sibling.runSQL("SELECT 2")).rejects.toThrow();
         expect(isDeadDuckDBInstance(first)).toBe(true);
         await old.close();
         await sibling.close();

         const fresh = await openIn(dir);
         const second = activeDBOf(fresh);
         expect(second).not.toBe(first);

         held.release();
         expect(await settled).toBeInstanceOf(Error);
         expect(isDeadDuckDBInstance(second)).toBe(false);
         expect(isInvalidatedDuckDBConnection(fresh)).toBe(false);

         hardCloseWhenIdle(old);
         hardCloseWhenIdle(sibling);
         await retire(fresh);
      });
   });

   it("a wrapper the death closed answers the retryable refusal to runSQL and runSQLStream, and one a release closed still says it is closed", async () => {
      const releasedDir = fs.mkdtempSync(path.join(os.tmpdir(), "hard-close-"));
      try {
         await inTempDir(async (dir) => {
            const killer = await openIn(dir);
            const holder = await openIn(dir);
            const released = await openIn(releasedDir);
            await released.close();
            failOn(killer, INTERNAL_ERROR);
            await expect(killer.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            await settle();
            expect((holder as unknown as { closed: boolean }).closed).toBe(
               true,
            );

            await expect(holder.runSQL("SELECT 1")).rejects.toBeInstanceOf(
               DuckDBInstanceReplacingError,
            );
            const streamed = await (async () => {
               for await (const row of holder.runSQLStream("SELECT 1")) {
                  void row;
               }
            })().catch((error: unknown) => error as Error);
            expect(streamed).toBeInstanceOf(DuckDBInstanceReplacingError);
            // The refusal setup() raised, not another one wrapped around it.
            expect((streamed as Error).cause).toBeUndefined();

            await expect(released.runSQL("SELECT 1")).rejects.toThrow(
               /is closed/,
            );
            await retire(killer);
         });
      } finally {
         fs.rmSync(releasedDir, { recursive: true, force: true });
      }
   });

   it("a wrapper released with its generation answers the retryable refusal once a sibling on the same database dies", async () => {
      await inTempDir(async (dir) => {
         const released = await openIn(dir);
         const sibling = await openIn(dir);
         expect(activeDBOf(released)).toBe(activeDBOf(sibling));
         await released.close();
         expect((released as unknown as { closed: boolean }).closed).toBe(true);

         failOn(sibling, INTERNAL_ERROR);
         await expect(sibling.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         await settle();

         await expect(released.runSQL("SELECT 1")).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
         await retire(sibling);
      });
   });

   it("a failing death listener is logged by its instance and error code, never its message", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const activeDB = activeDBOf(connection);
         const unsubscribe = onDuckDBInstanceDead(() => {
            throw new TypeError("listener quoted 'a value'");
         });
         try {
            failOn(connection, INTERNAL_ERROR);
            await expect(connection.runSQL("SELECT 2")).rejects.toThrow();
            expect(warn.mock.calls as unknown[][]).toContainEqual([
               "A DuckDB instance death listener failed",
               {
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  errorCode: "TypeError",
               },
            ]);
         } finally {
            unsubscribe();
            warn.mockRestore();
         }
      });
   });

   it("a Binder error kills nothing", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         failOn(connection, "Binder Error: Referenced column not found");
         await expect(connection.runSQL("SELECT nope")).rejects.toThrow(
            /Binder Error/,
         );
         expect(isInvalidatedDuckDBConnection(connection)).toBe(false);
         await retire(connection);
      });
   });

   it("an isolated session's INTERNAL error kills nothing", async () => {
      type Options = { buildInstanceOptions(): Record<string, string> };
      class IsolatedLike extends DuckDBConnection {}
      const base = DuckDBConnection.prototype as unknown as Options;
      (IsolatedLike.prototype as unknown as Options).buildInstanceOptions =
         function (this: DuckDBConnection) {
            return {
               ...base.buildInstanceOptions.call(this),
               disable_database_invalidation: "true",
            };
         };
      await inTempDir(async (dir) => {
         const connection = new IsolatedLike({
            name: "duckdb",
            databasePath: ":memory:",
            workingDirectory: dir,
            threads: 2,
         });
         await connection.runSQL("SELECT 1");
         failOn(connection, INTERNAL_ERROR);
         await expect(connection.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(isInvalidatedDuckDBConnection(connection)).toBe(false);
         await retire(connection);
      });
   });

   it("a throwing buildInstanceOptions does not mask the original error", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         let reads = 0;
         (
            connection as unknown as { buildInstanceOptions(): never }
         ).buildInstanceOptions = () => {
            reads++;
            throw new Error("options exploded");
         };
         const releaseLater = await dieWithFatalPending(connection);
         expect(isInvalidatedDuckDBConnection(connection)).toBe(true);
         expect(await releaseLater()).toBeInstanceOf(Error);
         expect(reads).toBe(1);
         await retire(connection);
      });
   });

   it("death closes every owned wrapper on the instance, and none on a healthy one", async () => {
      await inTempDir(async (dir) => {
         const healthyDir = fs.mkdtempSync(
            path.join(os.tmpdir(), "hard-close-"),
         );
         try {
            const first = await openIn(dir);
            const second = await openIn(dir);
            const third = await openIn(dir);
            const healthy = await openIn(healthyDir);
            const healthyPeer = await openIn(healthyDir);
            const activeDB = activeDBOf(first);
            const dying = [first, second, third];
            const probes = [
               failOn(first, INTERNAL_ERROR),
               failOn(second, "", () => false),
               failOn(third, "", () => false),
            ];
            const healthyProbes = [
               failOn(healthy, "", () => false),
               failOn(healthyPeer, "", () => false),
            ];
            const closes = countCloses(activeDB);
            const deaths: unknown[] = [];
            const unsubscribe = onDuckDBInstanceDead((instance) =>
               deaths.push(instance),
            );
            // A statement in flight on `third` holds the instance open.
            const held = holdStatement(third, () => {
               throw new Error(INVALIDATED_ERROR);
            });
            const pending = third
               .runSQL("SELECT 5")
               .catch((error: unknown) => error as Error);
            await held.started;

            await expect(first.runSQL("SELECT 2")).rejects.toThrow();
            let callsWhenClosed = -1;
            void deadInstanceClosed(activeDB).then(
               () => (callsWhenClosed = closes.calls),
            );
            await settle();
            expect(callsWhenClosed).toBe(-1);
            expect(hardCloseOutcome(third)).toBe("deferred");
            const callsWhilePending = closes.calls;

            // Its FATAL on the dead instance kills nothing again; it drains, the instance is closed, and only then does the promise resolve.
            held.release();
            expectReplacingFor(await pending, /^FATAL Error:/);
            await deadInstanceClosed(activeDB);
            expect(callsWhenClosed).toBeGreaterThan(callsWhilePending);
            expect(deaths).toHaveLength(1);
            unsubscribe();

            for (const connection of dying) {
               expect(
                  (connection as unknown as { closed: boolean }).closed,
               ).toBe(true);
               expect(hardCloseOutcome(connection)).toBe("disconnected");
            }
            expect(probes.map((probe) => probe.disconnects)).toEqual([1, 1, 1]);
            expect(abandonedDuckDBInstanceCount()).toBe(0);

            for (const connection of [healthy, healthyPeer]) {
               expect(
                  (connection as unknown as { closed: boolean }).closed,
               ).toBe(false);
               expect(hardCloseOutcome(connection)).toBeUndefined();
            }
            expect(healthyProbes.map((probe) => probe.disconnects)).toEqual([
               0, 0,
            ]);
            expect((await healthy.runSQL("SELECT 4 AS n")).rows).toEqual([
               { n: 4 },
            ]);
            await retire(healthy);
            await retire(healthyPeer);
         } finally {
            fs.rmSync(healthyDir, { recursive: true, force: true });
         }
      });
   });

   it("a wrapper with a statement in flight at death is closed at once and disconnected only after it drains", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const busy = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const failingProbe = failOn(failing, INTERNAL_ERROR);
         const busyProbe = failOn(busy, "", () => false);
         const held = holdStatement(busy, () => ({
            getRowObjectsJson: async () => [],
         }));
         const inFlight = busy.runSQL("SELECT 5");
         await held.started;

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         await settle();
         for (const connection of [failing, busy]) {
            expect((connection as unknown as { closed: boolean }).closed).toBe(
               true,
            );
         }
         expect(hardCloseOutcome(failing)).toBe("disconnected");
         expect(hardCloseOutcome(busy)).toBe("deferred");
         expect([failingProbe.disconnects, busyProbe.disconnects]).toEqual([
            1, 0,
         ]);
         let resolved = false;
         void deadInstanceClosed(activeDB).then(() => (resolved = true));
         await settle();
         expect(resolved).toBe(false);

         held.release();
         await inFlight;
         await deadInstanceClosed(activeDB);
         expect(hardCloseOutcome(busy)).toBe("disconnected");
         expect(busyProbe.disconnects).toBe(1);
      });
   });

   it("death interrupts a sibling's call in flight, so the instance closes without waiting for it", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const busy = await openIn(dir);
         const idle = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const failingCalls = countInterrupts(failing);
         const idleCalls = countInterrupts(idle);
         failOn(failing, INTERNAL_ERROR);
         const long = holdUntilInterrupted(busy);
         const inFlight = busy
            .runSQL("SELECT 5")
            .catch((error: unknown) => error as Error);
         await settle();
         try {
            await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );

            // Bounded by a race: a call nothing interrupts would hold the instance for as long as it runs.
            const undecided = Symbol("undecided");
            expect(
               await Promise.race([
                  deadInstanceClosed(activeDB),
                  settle().then(() => undecided),
               ]),
            ).toBe("closed");
            expectReplacingFor(await inFlight, /^INTERRUPT Error:/);
            // Only the call in flight is interrupted, never the failing handle or an idle one, and its own error kills nothing again.
            expect([
               long.interrupts,
               failingCalls.interrupts,
               idleCalls.interrupts,
            ]).toEqual([1, 0, 0]);
            expect(hardCloseOutcome(busy)).toBe("disconnected");
            expect(abandonedDuckDBInstanceCount()).toBe(0);
         } finally {
            long.end(new Error("released"));
         }
      });
   });

   it("death interrupts a real long statement on a sibling", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const busy = await openIn(dir);
         const activeDB = activeDBOf(failing);
         // Over half a minute of work: only the interrupt ends it early.
         const long = busy
            .runSQL("SELECT sum(hash(range)) FROM range(4000000000)")
            .catch((error: unknown) => error as Error);
         // Let it reach native code before the instance dies.
         await new Promise((resolve) => setTimeout(resolve, 100));
         failOn(failing, INTERNAL_ERROR);

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expectReplacingFor(await long, /^INTERRUPT Error:/);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(isInvalidatedDuckDBConnection(busy)).toBe(true);
      });
   });

   it("a second INTERNAL error racing the first keeps its own error: a genuine fatal is never the refusal", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const racing = await openIn(dir);
         failOn(failing, INTERNAL_ERROR);
         const held = holdStatement(racing, () => {
            throw new Error(INTERNAL_ERROR);
         });
         const second = racing
            .runSQL("SELECT 5")
            .catch((error: unknown) => error as Error);
         await held.started;

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         held.release();
         const own = await second;
         expect(own).not.toBeInstanceOf(DuckDBInstanceReplacingError);
         expect((own as Error).message).toMatch(/^INTERNAL Error:/);
      });
   });

   it("a sibling's open stream, past its first row, is interrupted at a death and refuses as retryable", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const sibling = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const handle = handleOf(sibling);
         let end!: (error: Error) => void;
         const running = new Promise<never>((_, reject) => (end = reject));
         // Resolved once the reader has taken the first row and pulled again.
         let midRead!: () => void;
         const pastFirstRow = new Promise<void>(
            (resolve) => (midRead = resolve),
         );
         handle.stream = async () => ({
            async *yieldRowObjectJson() {
               yield [{ a: 1 }];
               midRead();
               await running;
            },
         });
         handle.interrupt = () =>
            end(new Error("INTERRUPT Error: Interrupted!"));
         const rows: unknown[] = [];
         let took!: () => void;
         const tookFirstRow = new Promise<void>((resolve) => (took = resolve));
         const reading = (async () => {
            for await (const row of sibling.runSQLStream("SELECT 1")) {
               rows.push(row);
               took();
            }
         })().catch((error: unknown) => error);
         await Promise.all([pastFirstRow, tookFirstRow]);
         // Mid-read: the first row is out and the stream is still open.
         expect(rows).toEqual([{ a: 1 }]);

         failOn(failing, INTERNAL_ERROR);
         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expectReplacingFor(await reading, /^INTERRUPT Error:/);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(hardCloseOutcome(sibling)).toBe("disconnected");
      });
   });

   it("a stream in flight on a catalog instance is refused as retryable and held, not disconnected, when a sibling's death closes its wrapper", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const streaming = await openIn(dir);
         const activeDB = activeDBOf(failing);
         await failing.runSQL("ATTACH ':memory:' AS x");
         const streamingProbe = failOn(streaming, "", () => false);
         const failingProbe = failOn(failing, INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );
         // A stream in flight until the test settles it.
         let fail!: (error: Error) => void;
         const gate = new Promise<never>((_, reject) => (fail = reject));
         let reached!: () => void;
         const inFlight = new Promise<void>((resolve) => (reached = resolve));
         handleOf(streaming).stream = () => {
            reached();
            return gate;
         };
         const reading = (async () => {
            for await (const row of streaming.runSQLStream("SELECT 1")) {
               void row;
            }
         })().catch((error: unknown) => error);
         await inFlight;

         // The death closes the streaming wrapper, which nulls its handle while the stream is in flight.
         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         await settle();
         expect(
            (streaming as unknown as { connection: unknown }).connection,
         ).toBeNull();

         fail(new Error("INTERRUPT Error: Interrupted!"));
         const refusal = await reading;
         expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
         expect(hardCloseOutcome(streaming)).toBe("abandoned");
         expectReplacingFor(refusal, /^INTERRUPT Error:/);
         // The death abandons the catalog instance, so neither handle disconnects.
         expect(failingProbe.disconnects).toBe(0);
         expect(streamingProbe.disconnects).toBe(0);
         // No real invalidation happened, so the test can free them.
         streamingProbe.disconnect();
         failingProbe.disconnect();
      });
   });

   it("a stream on a wrapper that had no handle when it started is refused as retryable and held with the instance when a sibling's death closes it before the first row", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const failing = await openIn(dir);
            const activeDB = activeDBOf(failing);
            await failing.runSQL("ATTACH ':memory:' AS x");
            const failingProbe = failOn(failing, INTERNAL_ERROR, (sql) =>
               sql.includes("SELECT 2"),
            );
            // The next handle the instance hands out is the stream wrapper's, opened inside its first read; its statement is in flight until the test fails it.
            let fail!: (error: Error) => void;
            let reached!: () => void;
            const gate = new Promise<never>((_, reject) => (fail = reject));
            const started = new Promise<void>((resolve) => (reached = resolve));
            const instance = activeDB.instance as {
               connect(): Promise<Handle>;
            };
            const connect = instance.connect.bind(instance);
            instance.connect = async () => {
               instance.connect = connect;
               const handle = await connect();
               handle.stream = () => {
                  reached();
                  return gate;
               };
               return handle;
            };
            const streaming = connectionIn(dir);
            const reading = (async () => {
               for await (const row of streaming.runSQLStream("SELECT 1")) {
                  void row;
               }
            })().catch((error: unknown) => error);
            await started;
            const streamingProbe = failOn(streaming, "", () => false);

            // The death closes the stream's wrapper, which nulls its handle, before any row.
            await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            await settle();
            expect(
               (streaming as unknown as { connection: unknown }).connection,
            ).toBeNull();

            fail(new Error("INTERRUPT Error: Interrupted!"));
            expectReplacingFor(await reading, /^INTERRUPT Error:/);
            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(hardCloseOutcome(streaming)).toBe("abandoned");
            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  cause: "catalog",
               },
            ]);
            expect(failingProbe.disconnects).toBe(0);
            expect(streamingProbe.disconnects).toBe(0);
            // No real invalidation happened, so the test can free them.
            streamingProbe.disconnect();
            failingProbe.disconnect();
         });
      } finally {
         error.mockRestore();
      }
   });

   it("a stream on a wrapper that had no handle when it started, and that ends without a row after a sibling's death closes it, is refused as retryable and held with the instance", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const failing = await openIn(dir);
            const activeDB = activeDBOf(failing);
            await failing.runSQL("ATTACH ':memory:' AS x");
            const failingProbe = failOn(failing, INTERNAL_ERROR, (sql) =>
               sql.includes("SELECT 2"),
            );
            // The next handle the instance hands out is the stream wrapper's, opened inside its first read; its statement answers no rows once the test lets it.
            let finish!: () => void;
            let reached!: () => void;
            const gate = new Promise<unknown>(
               (resolve) =>
                  (finish = () =>
                     resolve({
                        async *yieldRowObjectJson() {
                           // No chunk: the statement returns no rows.
                        },
                     })),
            );
            const started = new Promise<void>((resolve) => (reached = resolve));
            const instance = activeDB.instance as {
               connect(): Promise<Handle>;
            };
            const connect = instance.connect.bind(instance);
            instance.connect = async () => {
               instance.connect = connect;
               const handle = await connect();
               handle.stream = () => {
                  reached();
                  return gate;
               };
               return handle;
            };
            const streaming = connectionIn(dir);
            const reading = (async () => {
               for await (const row of streaming.runSQLStream(
                  "SELECT 1 WHERE false",
               )) {
                  void row;
               }
            })();
            await started;
            const streamingProbe = failOn(streaming, "", () => false);

            await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            await settle();
            expect(
               (streaming as unknown as { connection: unknown }).connection,
            ).toBeNull();

            finish();
            // An end of rows after the death is not a complete result.
            await expect(reading).rejects.toBeInstanceOf(
               DuckDBInstanceReplacingError,
            );
            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(hardCloseOutcome(streaming)).toBe("abandoned");
            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  cause: "catalog",
               },
            ]);
            expect(failingProbe.disconnects).toBe(0);
            expect(streamingProbe.disconnects).toBe(0);
            // No real invalidation happened, so the test can free them.
            streamingProbe.disconnect();
            failingProbe.disconnect();
         });
      } finally {
         error.mockRestore();
      }
   });

   it("a stream whose own error is fatal kills the instance even when its wrapper was retired mid-read", async () => {
      await inTempDir(async (dir) => {
         const streaming = await openIn(dir);
         const activeDB = activeDBOf(streaming);
         let fail!: (error: Error) => void;
         const gate = new Promise<never>((_, reject) => (fail = reject));
         let reached!: () => void;
         const inFlight = new Promise<void>((resolve) => (reached = resolve));
         handleOf(streaming).stream = () => {
            reached();
            return gate;
         };
         const handle = handleOf(streaming);
         const reading = (async () => {
            for await (const row of streaming.runSQLStream("SELECT 1")) {
               void row;
            }
         })().catch((error: unknown) => error);
         await inFlight;
         // A generation release closes the wrapper under the stream.
         await streaming.close();
         expect(isDeadDuckDBInstance(activeDB)).toBe(false);

         invalidateInstanceOf(handle);
         fail(new Error(INTERNAL_ERROR));
         expect(((await reading) as Error).message).toMatch(/^INTERNAL Error:/);
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
      });
   });

   it("an instance whose close fails once drained is abandoned, so its file is never reopened", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const failing = await openIn(dir);
            const activeDB = activeDBOf(failing);
            const realClose = activeDB.instance.closeSync.bind(
               activeDB.instance,
            );
            activeDB.instance.closeSync = () => {
               throw new Error("native close failed");
            };
            failOn(failing, INTERNAL_ERROR);
            await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(abandonedDuckDBInstanceCount()).toBe(1);
            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  cause: "failed_close",
               },
            ]);
            activeDB.instance.closeSync = realClose;
            realClose();
         });
      } finally {
         error.mockRestore();
      }
   });

   it("an abandoned instance is logged once at error, naming its instance and why", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const catalog = await openIn(dir);
            const catalogDB = activeDBOf(catalog);
            await catalog.runSQL("ATTACH ':memory:' AS x");
            const catalogProbe = failOn(catalog, INTERNAL_ERROR, (sql) =>
               sql.includes("SELECT 2"),
            );
            await expect(catalog.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            expect(await deadInstanceClosed(catalogDB)).toBe("abandoned");
            catalogProbe.disconnect();

            // A disconnect that threw.
            fs.mkdirSync(path.join(dir, "second"));
            const first = await openIn(path.join(dir, "second"));
            const firstDB = activeDBOf(first);
            failOn(first, INTERNAL_ERROR);
            const handle = handleOf(first);
            const realDisconnect = handle.disconnectSync;
            handle.disconnectSync = () => {
               throw new Error("disconnect exploded");
            };
            await expect(first.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            expect(await deadInstanceClosed(firstDB)).toBe("abandoned");
            realDisconnect.call(handle);

            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     catalogDB.instance,
                  ),
                  cause: "catalog",
               },
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     firstDB.instance,
                  ),
                  cause: "failed_disconnect",
               },
            ]);
         });
      } finally {
         error.mockRestore();
      }
   });

   it("a dead plain instance where a handle failed inside BEGIN…COMMIT is closed, not abandoned", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const sibling = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const failingProbe = failOn(failing, INTERNAL_ERROR, (sql) =>
            sql.includes("COMMIT"),
         );
         const siblingProbe = failOn(sibling, "", () => false);

         await expect(
            failing.runSQL("BEGIN; SELECT 1; COMMIT"),
         ).rejects.toThrow(/^INTERNAL Error:/);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(hardCloseOutcome(failing)).toBe("disconnected");
         expect(hardCloseOutcome(sibling)).toBe("disconnected");
         expect(failingProbe.disconnects).toBe(1);
         expect(siblingProbe.disconnects).toBe(1);
         expect(abandonedDuckDBInstanceCount()).toBe(0);
      });
   });

   it("a dead instance that attached a catalog is abandoned with no transaction open, and its killer is never disconnected", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const activeDB = activeDBOf(failing);
         await failing.runSQL("ATTACH ':memory:' AS x");
         const probe = failOn(failing, INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
         expect(hardCloseOutcome(failing)).toBe("abandoned");
         expect(probe.disconnects).toBe(0);
         // No real invalidation happened, so the handle can go.
         probe.disconnect();
      });
   });

   it("a dead instance that attached a catalog is abandoned with every holder: an idle sibling at once, a call in flight once it drains", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const queued = await openIn(dir);
         const sibling = await openIn(dir);
         const activeDB = activeDBOf(failing);
         await failing.runSQL("ATTACH ':memory:' AS x");
         const failingProbe = failOn(failing, INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );
         const siblingProbe = failOn(sibling, "", () => false);
         const queuedProbe = failOn(queued, "", () => false);

         // A call still running on `queued` when the instance dies.
         const held = holdStatement(queued, () => ({
            getRowObjectsJson: async () => [],
         }));
         const inFlight = queued.runSQL("SELECT 5");
         await held.started;

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);

         // The death closed every wrapper: the failing one and the idle sibling hold off, the queued one waits to drain.
         await settle();
         expect(hardCloseOutcome(failing)).toBe("abandoned");
         expect(hardCloseOutcome(sibling)).toBe("abandoned");
         expect(hardCloseOutcome(queued)).toBe("deferred");
         expect(abandonedDuckDBInstanceCount()).toBe(1);

         held.release();
         await inFlight;
         expect(hardCloseOutcome(queued)).toBe("abandoned");
         expect(abandonedDuckDBInstanceCount()).toBe(1);
         expect(
            failingProbe.disconnects +
               queuedProbe.disconnects +
               siblingProbe.disconnects,
         ).toBe(0);
         // No real invalidation happened, so the test can free them.
         for (const probe of [failingProbe, queuedProbe, siblingProbe]) {
            probe.disconnect();
         }
      });
   });

   it("a dead instance's handles stay strongly referenced until the decision", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const queued = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const failingProbe = failOn(failing, INTERNAL_ERROR);
         const queuedProbe = failOn(queued, "", () => false);
         const held = holdStatement(queued, () => ({
            getRowObjectsJson: async () => [],
         }));
         const inFlight = queued.runSQL("SELECT 5");
         await held.started;

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         await settle();

         // The decision waits on the call in flight, and the held record is what it waits on: a dropped record would read as already closed.
         const undecided = Symbol("undecided");
         expect(
            await Promise.race([
               deadInstanceClosed(activeDB),
               settle().then(() => undecided),
            ]),
         ).toBe(undecided);
         expect(queuedProbe.disconnects).toBe(0);

         held.release();
         await inFlight;
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(failingProbe.disconnects).toBe(1);
         expect(queuedProbe.disconnects).toBe(1);
      });
   });

   it("an ATTACH is read from a statement's leading verb, and from nothing else", () => {
      for (const sql of [
         "ATTACH ':memory:' AS x",
         "-- tag\n/* c */ attach ':memory:' AS x",
         "SELECT 1; ATTACH ':memory:' AS x",
         "ATTACH OR REPLACE 'ducklake:f' AS x (DATA_PATH 'd')",
         "ATTACH IF NOT EXISTS 'f.db' AS x",
         "ATTACH DATABASE 'f.db' AS x;",
         "BEGIN; ATTACH ':memory:' AS x",
         "/* a /* b */ c */ ATTACH ':memory:' AS x",
      ]) {
         expect(attachesCatalog(sql)).toBe(true);
      }
      for (const sql of [
         "SELECT 'attach x'",
         "SELECT 'a; ATTACH b'; SELECT 1",
         "SELECT 1 AS attach; SELECT 2",
         "SELECT 1 -- ATTACH x\n; SELECT 2",
         "DETACH x",
         "CALL postgres_attach('dbname=x')",
         'SELECT 1 AS "attach"; SELECT CASE WHEN true THEN 1 END AS n',
      ]) {
         expect(attachesCatalog(sql)).toBe(false);
      }
   });

   it('a single statement without ATTACH or ";" is never lexed', async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const lexer = spyOn(lockdown, "tokenizeDuckDBSQL");
         try {
            await connection.runSQL(
               "-- tag\nSELECT CASE WHEN true THEN 1 END AS n",
            );
            for await (const row of connection.runSQLStream(
               "SELECT CASE WHEN true THEN 1 END AS n",
            )) {
               void row;
            }
            await connection.runSQL("BEGIN");
            await connection.runSQL("COMMIT");
            expect(lexer).not.toHaveBeenCalled();
            await connection.runSQL("ATTACH ':memory:' AS lexed");
            expect(lexer).toHaveBeenCalledTimes(1);
            await connection.runSQL("SELECT 1; SELECT 2");
            expect(lexer).toHaveBeenCalledTimes(2);
         } finally {
            lexer.mockRestore();
         }
         await retire(connection);
      });
   });

   it("the member audit fails when shareKey or activeDBs is missing", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         expect(dbDuckDBBindingFieldsMatch(connection)).toBe(true);
         expect(dbDuckDBBindingFieldsMatch({})).toBe(false);

         const statics = DuckDBConnection as unknown as { activeDBs: unknown };
         const real = statics.activeDBs;
         statics.activeDBs = undefined;
         try {
            expect(dbDuckDBBindingFieldsMatch(connection)).toBe(false);
         } finally {
            statics.activeDBs = real;
         }
         await retire(connection);
      });
   });
});

describe("DuckDB instance death: handles retired early, reads and resets", () => {
   it("bounds the work on caller SQL that is a long run of comments", () => {
      const comments = "/**/".repeat(200_000);
      const started = performance.now();
      expect(attachesCatalog(`${comments}SELECT 1`)).toBe(false);
      expect(performance.now() - started).toBeLessThan(500);
      // Block comments nest, as DuckDB's do.
      expect(attachesCatalog("/* a /* b */ c */ ATTACH ':memory:' AS x")).toBe(
         true,
      );
      expect(lockdown.firstDuckDBWord("-- x\n /* y */ Select 1")).toBe(
         "select",
      );
      expect(lockdown.firstDuckDBWord('"begin"')).toBeUndefined();
      expect(lockdown.firstDuckDBWord("/* open")).toBeUndefined();
   });

   it("a handle retired mid-call is held with its catalog instance when a sibling kills it", async () => {
      await inTempDir(async (dir) => {
         const retired = await openIn(dir);
         const sibling = await openIn(dir);
         await retired.runSQL("ATTACH ':memory:' AS x");
         const probe = failOn(retired, "", () => false);
         const held = holdStatement(retired, () => {
            throw new Error(INVALIDATED_ERROR);
         });
         const settled = retired
            .runSQL("SELECT 9")
            .catch((error: unknown) => error);
         await held.started;
         await retired.close();
         hardCloseWhenIdle(retired);
         expect(hardCloseOutcome(retired)).toBe("deferred");

         const activeDB = activeDBOf(sibling);
         failOn(sibling, INTERNAL_ERROR);
         await expect(sibling.runSQL("SELECT 2")).rejects.toThrow();
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);

         // The sibling drains first, while the retired handle's call is still in flight.
         await settle();
         expect(hardCloseOutcome(sibling)).toBe("abandoned");

         held.release();
         expect(await settled).toBeInstanceOf(Error);
         expect(hardCloseOutcome(retired)).toBe("abandoned");
         expect(probe.disconnects).toBe(0);
         expect(abandonedDuckDBInstanceCount()).toBe(1);
         // No real invalidation happened, so the handle can go.
         probe.disconnect();
      });
   });

   it("a handle retired idle is held at its instance's death: the dead instance closes only after that handle disconnects", async () => {
      await inTempDir(async (dir) => {
         const retired = await openIn(dir);
         expect(await heldAtDeath(dir, retired)).toBe(true);
      });
   });

   it("a failed disconnect on a dead instance abandons it", async () => {
      await inTempDir(async (dir) => {
         const first = await openIn(dir);
         const second = await openIn(dir);
         const activeDB = activeDBOf(first);
         failOn(first, INTERNAL_ERROR);
         const secondProbe = failOn(second, "", () => false);
         const handle = handleOf(first);
         const real = handle.disconnectSync;
         handle.disconnectSync = () => {
            throw new Error("disconnect exploded");
         };
         await expect(first.runSQL("SELECT 2")).rejects.toThrow();
         let outcome: string | undefined;
         void deadInstanceClosed(activeDB).then((how) => (outcome = how));

         await settle();
         expect(hardCloseOutcome(first)).toBe("failed");
         expect(abandonedDuckDBInstanceCount()).toBe(1);
         expect(hardCloseOutcome(second)).toBe("abandoned");
         // An abandoned instance resolves as abandoned, never as closed.
         expect(outcome).toBe("abandoned");
         expect(secondProbe.disconnects).toBe(0);
         real.call(handle);
         secondProbe.disconnect();
      });
   });

   it("an orphaned handle is disconnected at death", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const orphan = await orphanIn(dir);
         const failingProbe = failOn(failing, INTERNAL_ERROR);
         await orphan.collected();
         const closes = countCloses(activeDB);

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow();
         let callsWhenClosed = -1;
         await deadInstanceClosed(activeDB).then(
            () => (callsWhenClosed = closes.calls),
         );
         // The death module is the only closer: db-duckdb's detach is skipped for a dead instance's handles.
         expect(callsWhenClosed).toBe(1);
         expect(orphan.probe.disconnects).toBe(1);
         expect(failingProbe.disconnects).toBe(1);
         expect(abandonedDuckDBInstanceCount()).toBe(0);
         // db-duckdb's list is truthful, and the instance was closed by this module.
         expect(activeDB.connections).not.toContain(orphan.handle);
         expect(activeDB.connections).toHaveLength(0);
      });
   });

   it("an orphaned handle on a catalog instance is never disconnected: the instance is abandoned", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         await failing.runSQL("ATTACH ':memory:' AS x");
         const orphan = await orphanIn(dir);
         const failingProbe = failOn(failing, INTERNAL_ERROR);
         await orphan.collected();

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow();
         await settle();
         expect(abandonedDuckDBInstanceCount()).toBe(1);
         expect(hardCloseOutcome(failing)).toBe("abandoned");
         expect(orphan.probe.disconnects + failingProbe.disconnects).toBe(0);
         // No real invalidation happened, so the handles can go.
         orphan.probe.disconnect();
         failingProbe.disconnect();
      });
   });

   it("binds nothing while hard close is off", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         expect(instanceOfHandle(handleOf(connection))).toBeDefined();
         await retire(connection);
      });

      // A second copy of the module, installed against a db-duckdb with an unaudited member.
      const proto = DuckDBConnection.prototype as unknown as Record<
         string,
         unknown
      >;
      proto.unauditedMember = () => {};
      try {
         const specifier = "./duckdb_hard_close.ts?internals-mismatch";
         const off = (await import(
            specifier
         )) as typeof import("./duckdb_hard_close");
         off.installDuckDBHardClose();
         const handle = {};
         off.bindDuckDBHandle(
            {} as never,
            handle,
            {
               instance: { closeSync() {} },
               connections: [handle],
            } as never,
            false,
         );
         expect(off.instanceOfHandle(handle)).toBeUndefined();
      } finally {
         delete proto.unauditedMember;
      }
   });

   it("a handle that failed to disconnect on a healthy instance abandons it when it dies", async () => {
      await inTempDir(async (dir) => {
         const stuck = await openIn(dir);
         const failing = await openIn(dir);
         const stuckHandle = handleOf(stuck);
         const real = stuckHandle.disconnectSync;
         stuckHandle.disconnectSync = () => {
            throw new Error("disconnect exploded");
         };
         const failingProbe = failOn(failing, INTERNAL_ERROR);

         await retire(stuck);
         expect(hardCloseOutcome(stuck)).toBe("failed");
         expect(abandonedDuckDBInstanceCount()).toBe(0);

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow();
         await settle();
         expect(hardCloseOutcome(failing)).toBe("abandoned");
         expect(abandonedDuckDBInstanceCount()).toBe(1);
         expect(failingProbe.disconnects).toBe(0);
         real.call(stuckHandle);
         failingProbe.disconnect();
      });
   });

   it("a wrapper that binds after the death is closed, so the instance still drains", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const activeDB = activeDBOf(failing);
         const failingProbe = failOn(failing, INTERNAL_ERROR);
         // A connect to the instance that has not settled when it dies.
         const instance = activeDB.instance as unknown as {
            connect(): Promise<unknown>;
         };
         const connect = instance.connect.bind(instance);
         let releaseConnect!: () => void;
         const gate = new Promise<void>(
            (resolve) => (releaseConnect = resolve),
         );
         // Only the late open's connect waits; the failing call's probe connects at once.
         let held = false;
         instance.connect = async () => {
            if (!held) {
               held = true;
               await gate;
            }
            return connect();
         };
         const late = connectionIn(dir);
         await settle();

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow();
         await settle();
         let resolved = false;
         void deadInstanceClosed(activeDB).then(() => (resolved = true));
         await settle();
         expect(resolved).toBe(false);

         releaseConnect();
         await (late as unknown as { connecting: Promise<void> }).connecting;
         await deadInstanceClosed(activeDB);
         expect((late as unknown as { closed: boolean }).closed).toBe(true);
         expect(hardCloseOutcome(late)).toBe("disconnected");
         expect(failingProbe.disconnects).toBe(1);
         expect(abandonedDuckDBInstanceCount()).toBe(0);
      });
   });

   it("closing an instance that is already closed neither throws nor crashes", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const activeDB = activeDBOf(connection);
         await retire(connection);
         expect(hardCloseOutcome(connection)).toBe("disconnected");
         // db-duckdb closed it at the last detach; the death module closes it again, and so can sharing's release.
         expect(() => activeDB.instance.closeSync()).not.toThrow();
         expect(() => activeDB.instance.closeSync()).not.toThrow();
         // The process is still sound: a fresh instance opens and answers.
         const fresh = await openIn(dir);
         expect((await fresh.runSQL("SELECT 6 AS n")).rows).toEqual([{ n: 6 }]);
         await retire(fresh);
      });
   });

   it("a reset keeps listeners subscribed", async () => {
      const dead: unknown[] = [];
      const unsubscribe = onDuckDBInstanceDead((instance) =>
         dead.push(instance),
      );
      try {
         for (const round of [1, 2]) {
            await inTempDir(async (dir) => {
               const connection = await openIn(dir);
               failOn(connection, INTERNAL_ERROR);
               await expect(connection.runSQL("SELECT 2")).rejects.toThrow();
               expect(dead).toHaveLength(round);
               await retire(connection);
            });
         }
      } finally {
         unsubscribe();
      }
   });

   it("a reset keeps an abandoned instance's handles held", async () => {
      let handle!: WeakRef<object>;
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         handle = new WeakRef(handleOf(connection));
         await connection.runSQL("ATTACH ':memory:' AS x");
         failOn(connection, INTERNAL_ERROR, (sql) => sql.includes("COMMIT"));
         await expect(connection.runSQL("BEGIN; COMMIT")).rejects.toThrow();
         await retire(connection);
         expect(hardCloseOutcome(connection)).toBe("abandoned");
      });
      Bun.gc(true);
      expect(handle.deref()).toBeDefined();
   });

   it("an instance opened as a catalog (a MotherDuck path) is abandoned when it dies", async () => {
      await inTempDir(async (dir) => {
         const failing = await openIn(dir);
         const activeDB = activeDBOf(failing);
         // DuckDB attaches the catalog while opening, so no statement shows it: the bind says so.
         bindDuckDBHandle(failing, handleOf(failing), activeDB, true);
         const probe = failOn(failing, INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
         expect(probe.disconnects).toBe(0);
         // No real invalidation happened, so the handle can go.
         probe.disconnect();
      });
   });

   it("an ATTACH a wrapper ran before it bound still marks its instance", async () => {
      await inTempDir(async (dir) => {
         const failing = connectionIn(dir);
         // Refused as not open, but recorded before it ran.
         await expect(
            (
               failing as unknown as {
                  runDuckDBQuery(sql: string): Promise<unknown>;
               }
            ).runDuckDBQuery("ATTACH ':memory:' AS x"),
         ).rejects.toThrow();
         await (failing as unknown as { connecting: Promise<void> }).connecting;
         const activeDB = activeDBOf(failing);
         const probe = failOn(failing, INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );

         await expect(failing.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
         probe.disconnect();
      });
   });

   it("an ATTACH that is itself the fatal statement still marks its instance", async () => {
      await inTempDir(async (dir) => {
         for (const stream of [false, true]) {
            const own = path.join(dir, stream ? "streamed" : "plain");
            fs.mkdirSync(own);
            const failing = await openIn(own);
            const activeDB = activeDBOf(failing);
            const probe = failOn(failing, INTERNAL_ERROR, (sql) =>
               sql.includes("ATTACH"),
            );
            const attach = "ATTACH ':memory:' AS x";
            await expect(
               stream
                  ? (async () => {
                       for await (const row of failing.runSQLStream(attach)) {
                          void row;
                       }
                    })()
                  : failing.runSQL(attach),
            ).rejects.toThrow(/^INTERNAL Error:/);
            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            probe.disconnect();
         }
      });
   });

   it("an ATTACH in the last part of a streamed Malloy text is counted", async () => {
      const streamed = async (connection: DuckDBConnection, last: string) => {
         for await (const row of connection.runSQLStream(
            `SELECT 1 AS a\n-- hack: split on this\n${last}`,
         )) {
            void row;
         }
      };
      await inTempDir(async (dir) => {
         // The ATTACH is the streamed part, past a first part that does not start with it.
         const attached = await openIn(dir);
         const attachedDB = activeDBOf(attached);
         await streamed(attached, "ATTACH ':memory:' AS y");
         const attachedProbe = failOn(attached, INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );
         await expect(attached.runSQL("SELECT 2")).rejects.toThrow(
            /^INTERNAL Error:/,
         );
         expect(await deadInstanceClosed(attachedDB)).toBe("abandoned");
         attachedProbe.disconnect();
      });
   });

   it("a streamed text whose fatal statement is in an earlier part keeps its own error, which two hard-close layers both see", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         failOn(connection, INTERNAL_ERROR, (sql) => sql.includes("dying"));
         const error = await (async () => {
            for await (const row of connection.runSQLStream(
               "SELECT 1 AS dying\n-- hack: split on this\nSELECT 2",
            )) {
               void row;
            }
         })().catch((caught: unknown) => caught);
         expect(error).not.toBeInstanceOf(DuckDBInstanceReplacingError);
         expect((error as Error).message).toMatch(/^INTERNAL Error:/);
         expect(isInvalidatedDuckDBConnection(connection)).toBe(true);
      });
   });

   it("DuckDB's invalidation answer reaching a sibling first is the sibling's refusal, and every other fatal error keeps its own", async () => {
      await inTempDir(async (dir) => {
         const killer = await openIn(dir);
         const sibling = await openIn(dir);
         const racing = await openIn(dir);
         const activeDB = activeDBOf(killer);
         // Both are already in native code when the instance dies; their errors reach JS after the sibling's answer.
         const heldKiller = holdStatement(killer, () => {
            throw new Error(INTERNAL_ERROR);
         });
         const heldRacing = holdStatement(racing, () => {
            throw new Error(INTERNAL_ERROR);
         });
         const killing = killer
            .runSQL("SELECT 2")
            .catch((error: unknown) => error);
         const second = racing
            .runSQL("SELECT 3")
            .catch((error: unknown) => error);
         await heldKiller.started;
         await heldRacing.started;

         // The sibling's native call started after the invalidation, and its answer reaches JS first.
         failOn(sibling, INVALIDATED_ERROR);
         const refusal = await sibling
            .runSQL("SELECT 1")
            .catch((error: unknown) => error);
         expectReplacingFor(refusal, /^FATAL Error:/);
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);

         heldKiller.release();
         const own = await killing;
         expect(own).not.toBeInstanceOf(DuckDBInstanceReplacingError);
         expect((own as Error).message).toMatch(/^INTERNAL Error:/);

         // Not an arrival-order rule: a second genuine fatal is its own error too.
         heldRacing.release();
         const racingOwn = await second;
         expect(racingOwn).not.toBeInstanceOf(DuckDBInstanceReplacingError);
         expect((racingOwn as Error).message).toMatch(/^INTERNAL Error:/);
      });
   });

   it("nothing is held down after a recovered fatal error", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         failOn(connection, INTERNAL_ERROR);
         await expect(connection.runSQL("SELECT 2")).rejects.toThrow();
         await retire(connection);
         expect(hardCloseOutcome(connection)).toBe("disconnected");
         expect(heldDownConnections()).toEqual([]);
      });
   });

   it("abandons an instance that attached a catalog at its death, while a statement on it still holds its drain, and keeps it down only past the cap", async () => {
      const dirs: string[] = [];
      const freed: Array<() => void> = [];
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         const keptDown: boolean[] = [];
         const heldDown: number[] = [];
         for (let death = 1; death <= 5; death++) {
            const dir = fs.mkdtempSync(path.join(os.tmpdir(), "hard-close-"));
            dirs.push(dir);
            const failing = await openIn(dir);
            const dead = activeDBOf(failing);
            await failing.runSQL("ATTACH ':memory:' AS x");
            const handle = handleOf(failing);
            freed.push(handle.disconnectSync.bind(handle));
            // A second statement still pending on the wrapper: its drain waits for it.
            const release = await dieWithFatalPending(failing);
            // An outcome settled at the death wins the race; one awaiting the drain loses it.
            expect(
               await Promise.race([
                  deadInstanceClosed(dead),
                  Promise.resolve("draining"),
               ]),
            ).toBe("abandoned");
            keptDown.push(isKeptDownDuckDBInstance(dead));
            heldDown.push(heldDownConnections().length);
            await release();
         }
         expect(keptDown).toEqual([false, false, false, false, true]);
         // Held down at the fifth death, by the scope its connection was built in: none here, so no environment lists it and no probe fails.
         expect(heldDown).toEqual([0, 0, 0, 0, 1]);
         expect(heldDownConnections()).toEqual([
            { owner: "unscoped", root: "", connection: "", kind: "" },
         ]);
         expect(unrecoverableEntries(heldDownConnections(), [])).toEqual([]);

         // The death is logged before its abandon.
         const order = (error.mock.calls as unknown[][])
            .map(
               ([, fields]) => (fields as { code?: string } | undefined)?.code,
            )
            .filter(
               (code) =>
                  code === "duckdb_instance_invalidated" ||
                  code === "duckdb_instance_abandoned",
            );
         expect(order.slice(0, 2)).toEqual([
            "duckdb_instance_invalidated",
            "duckdb_instance_abandoned",
         ]);
      } finally {
         error.mockRestore();
         // No real invalidation happened, so the handles can be freed.
         for (const free of freed) free();
         resetDuckDBDeathForTests();
         for (const dir of dirs)
            fs.rmSync(dir, { recursive: true, force: true });
      }
   });

   it("the fifth abandoned instance is kept down, whichever way it is abandoned, and not before; with no scoped connection to hold down, nothing is listed", async () => {
      const dirs: string[] = [];
      const freed: Array<() => void> = [];
      const newDir = () => {
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "hard-close-"));
         dirs.push(dir);
         return dir;
      };
      try {
         let lastSibling!: DuckDBConnection;
         for (let abandoned = 1; abandoned <= 4; abandoned++) {
            const dir = newDir();
            const failing = await openIn(dir);
            lastSibling = await openIn(dir);
            await failing.runSQL("ATTACH ':memory:' AS x");
            freed.push(
               failOn(failing, INTERNAL_ERROR, (sql) => sql.includes("COMMIT"))
                  .disconnect,
               failOn(lastSibling, "", () => false).disconnect,
            );
            await expect(failing.runSQL("BEGIN; COMMIT")).rejects.toThrow();
            await settle();
            expect(hardCloseOutcome(failing)).toBe("abandoned");
            expect(abandonedDuckDBInstanceCount()).toBe(abandoned);
            expect(heldDownConnections()).toEqual([]);
         }

         // Abandoning another handle of an instance already abandoned adds none.
         await retire(lastSibling);
         expect(hardCloseOutcome(lastSibling)).toBe("abandoned");
         expect(abandonedDuckDBInstanceCount()).toBe(4);
         expect(heldDownConnections()).toEqual([]);

         // A disconnect that fails abandons its instance too.
         const fifth = await openIn(newDir());
         const fifthDead = activeDBOf(fifth);
         failOn(fifth, INTERNAL_ERROR);
         const handle = handleOf(fifth);
         const real = handle.disconnectSync;
         handle.disconnectSync = () => {
            throw new Error("disconnect exploded");
         };
         freed.push(() => real.call(handle));
         await expect(fifth.runSQL("SELECT 2")).rejects.toThrow();
         await settle();
         expect(hardCloseOutcome(fifth)).toBe("failed");
         expect(abandonedDuckDBInstanceCount()).toBe(5);
         expect(isKeptDownDuckDBInstance(fifthDead)).toBe(true);
         // Abandoned by a late failed disconnect, after the death listener checked isKeptDownDuckDBInstance: nothing is held down, and only the abandoned-instances gauge shows it.
         expect(heldDownConnections()).toEqual([]);
      } finally {
         // No real transaction was ever opened, so the handles can be freed.
         for (const free of freed) free();
         resetDuckDBDeathForTests();
         for (const dir of dirs)
            fs.rmSync(dir, { recursive: true, force: true });
      }
   });
});

describe("a death is DuckDB's verdict", () => {
   /** The meta of each `code` log `spy` caught. */
   const logged = (
      spy: { mock: { calls: unknown[][] } },
      code: string,
   ): Array<Record<string, unknown>> =>
      spy.mock.calls
         .map(([, meta]) => meta as Record<string, unknown> | undefined)
         .filter(
            (meta): meta is Record<string, unknown> => meta?.code === code,
         );

   /** Run `body` with a reading of the deaths counter, which starts at zero. */
   async function countingDeaths<T>(
      body: (deaths: () => Promise<number>) => Promise<T>,
   ): Promise<T> {
      const harness = await startMetricsHarness();
      resetInstrumentsForTesting();
      try {
         return await body(() =>
            harness.collectCounter("publisher_duckdb_instance_deaths_total"),
         );
      } finally {
         await harness.shutdown();
         resetInstrumentsForTesting();
      }
   }

   /** A statement on `connection` that fails with INTERNAL while its instance survives, as DuckDB does after a catalog-side error. */
   function survivableFailure(connection: DuckDBConnection): void {
      failLikeDuckDB(
         handleOf(connection),
         INTERNAL_ERROR,
         (sql) => sql.includes("SELECT 2"),
         { invalidates: false },
      );
   }

   it("a fatal error its instance survives is answered as itself", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await countingDeaths((deaths) =>
            inTempDir(async (dir) => {
               const connection = await openIn(dir);
               const activeDB = activeDBOf(connection);
               await connection.runSQL("ATTACH ':memory:' AS x");
               let disconnects = 0;
               onNativeConnect(activeDB.instance, async (real) => {
                  const fresh = (await real()) as { disconnectSync(): void };
                  const disconnect = fresh.disconnectSync.bind(fresh);
                  fresh.disconnectSync = () => {
                     disconnects++;
                     disconnect();
                  };
                  return fresh;
               });
               const abandonedBefore = abandonedDuckDBInstanceCount();
               survivableFailure(connection);

               const failure = await connection
                  .runSQL("SELECT 2")
                  .catch((e: unknown) => e as Error);
               expect(failure).toBeInstanceOf(Error);
               expect((failure as Error).message).toMatch(/^INTERNAL Error:/);
               expect(duckDBKillerOf(failure)).toBeUndefined();
               expect(isDeadDuckDBInstance(activeDB)).toBe(false);
               expect(abandonedDuckDBInstanceCount()).toBe(abandonedBefore);
               expect(logged(error, "duckdb_instance_invalidated")).toEqual([]);
               expect(disconnects).toBe(1);
               const instance = lockdown.duckDBInstanceId(
                  undefined,
                  activeDB.instance,
               );
               expect(logged(warn, "duckdb_fatal_probe")).toEqual([
                  {
                     code: "duckdb_fatal_probe",
                     instance,
                     fatalType: "INTERNAL",
                  },
               ]);
               expect(logged(warn, "duckdb_fatal_survived")).toEqual([
                  {
                     code: "duckdb_fatal_survived",
                     instance,
                     fatalType: "INTERNAL",
                  },
               ]);
               expect(JSON.stringify(warn.mock.calls)).not.toContain(
                  "shared_ptr",
               );
               expect(await deaths()).toBe(0);
               expect((await connection.runSQL("SELECT 42 AS n")).rows).toEqual(
                  [{ n: 42 }],
               );
               await retire(connection);
            }),
         );
      } finally {
         warn.mockRestore();
         error.mockRestore();
      }
   });

   it("the probe never waits on another statement's gate", async () => {
      await inTempDir(async (dir) => {
         const paused = await openIn(dir);
         const failing = await openIn(dir);
         const activeDB = activeDBOf(paused);
         // A stream paused after its first row holds its wrapper's statement gate.
         const stream = paused
            .runSQLStream("SELECT i FROM range(10000) t(i)", {
               rowLimit: 10000,
            })
            [Symbol.asyncIterator]();
         await stream.next();
         survivableFailure(failing);

         const failure = await failing
            .runSQL("SELECT 2")
            .catch((e: unknown) => e as Error);
         expect((failure as Error).message).toMatch(/^INTERNAL Error:/);
         expect(isDeadDuckDBInstance(activeDB)).toBe(false);
         // The probe touched no wrapper: the paused stream reads on to its end.
         let rows = 1;
         for (
            let row = await stream.next();
            !row.done;
            row = await stream.next()
         ) {
            rows++;
         }
         expect(rows).toBe(10000);
         await retire(paused);
         await retire(failing);
      });
   });

   it("a death probe's connection that fails to disconnect abandons the instance, which is never closed with it open", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const connection = await openIn(dir);
            const activeDB = activeDBOf(connection);
            const closes = countCloses(activeDB);
            const handle = handleOf(connection);
            const disconnect = handle.disconnectSync.bind(handle);
            failLikeDuckDB(handle, INTERNAL_ERROR, () => true, {
               invalidates: false,
            });
            // The probe's own connection: it answers the invalidated text, and cannot be disconnected.
            onNativeConnect(activeDB.instance, async () => ({
               run: () => Promise.reject(new Error(INVALIDATED_ERROR)),
               disconnectSync() {
                  throw new Error("disconnect exploded");
               },
               interrupt() {},
            }));

            await expect(connection.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );

            expect(isDeadDuckDBInstance(activeDB)).toBe(true);
            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(closes.calls).toBe(0);
            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  cause: "failed_disconnect",
               },
            ]);
            disconnect();
         });
      } finally {
         error.mockRestore();
      }
   });

   /** A probing statement whose probe's `SELECT 1` is held while a sibling's statement kills the instance; the probe's connection then cannot be disconnected. Resolves once the probing statement has drained. */
   async function siblingKillsDuringStrandedProbe(
      dir: string,
      { attach }: { attach: boolean },
   ) {
      const probing = await openIn(dir);
      const sibling = await openIn(dir);
      const activeDB = activeDBOf(probing);
      const closes = countCloses(activeDB);
      if (attach) await probing.runSQL("ATTACH ':memory:' AS x");
      let release!: () => void;
      const held = new Promise<void>((resolve) => (release = resolve));
      let started!: () => void;
      const selecting = new Promise<void>((resolve) => (started = resolve));
      // The probe's own connection: its SELECT 1 waits, then finds a healthy instance, and it cannot be disconnected.
      onNativeConnect(activeDB.instance, async () => ({
         run: async () => {
            started();
            await held;
            return undefined;
         },
         disconnectSync() {
            throw new Error("disconnect exploded");
         },
         interrupt() {},
      }));
      survivableFailure(probing);
      const failing = probing.runSQL("SELECT 2").catch((e: unknown) => e);
      await selecting;
      failLikeDuckDB(handleOf(sibling), INVALIDATED_ERROR, () => true, {
         invalidates: false,
      });
      await expect(sibling.runSQL("SELECT 3")).rejects.toBeInstanceOf(
         DuckDBInstanceReplacingError,
      );
      expect(isDeadDuckDBInstance(activeDB)).toBe(true);
      release();
      await failing;
      return { activeDB, closes };
   }

   it("a probe's connection that fails to disconnect after a sibling already killed the instance abandons it: it is never closed when the probing statement drains", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const abandonedBefore = abandonedDuckDBInstanceCount();
            const { activeDB, closes } = await siblingKillsDuringStrandedProbe(
               dir,
               { attach: false },
            );

            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(closes.calls).toBe(0);
            expect(abandonedDuckDBInstanceCount() - abandonedBefore).toBe(1);
            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  cause: "failed_disconnect",
               },
            ]);
         });
      } finally {
         error.mockRestore();
      }
   });

   it("an instance with a catalog and an earlier stranded probe is abandoned for its catalog, the cause decided once", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const connection = await openIn(dir);
            const activeDB = activeDBOf(connection);
            await connection.runSQL("ATTACH ':memory:' AS x");
            // The first probe finds a healthy instance and cannot be disconnected.
            let probes = 0;
            onNativeConnect(activeDB.instance, async (real) =>
               probes++ === 0
                  ? {
                       run: async () => undefined,
                       disconnectSync() {
                          throw new Error("disconnect exploded");
                       },
                       interrupt() {},
                    }
                  : real(),
            );
            survivableFailure(connection);
            await expect(connection.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            expect(isDeadDuckDBInstance(activeDB)).toBe(false);

            failLikeDuckDB(handleOf(connection), INTERNAL_ERROR, (sql) =>
               sql.includes("SELECT 3"),
            );
            await expect(connection.runSQL("SELECT 3")).rejects.toThrow(
               /^INTERNAL Error:/,
            );

            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(
               abandonLogs(error).map(
                  (meta) => (meta as { cause: string }).cause,
               ),
            ).toEqual(["catalog"]);
         });
      } finally {
         error.mockRestore();
      }
   });

   it("a catalog instance whose probe also failed to disconnect consumes one abandon slot, once", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const abandonedBefore = abandonedDuckDBInstanceCount();
            const { activeDB } = await siblingKillsDuringStrandedProbe(dir, {
               attach: true,
            });

            expect(await deadInstanceClosed(activeDB)).toBe("abandoned");
            expect(abandonedDuckDBInstanceCount() - abandonedBefore).toBe(1);
            expect(abandonLogs(error)).toEqual([
               {
                  code: "duckdb_instance_abandoned",
                  instance: lockdown.duckDBInstanceId(
                     undefined,
                     activeDB.instance,
                  ),
                  cause: "catalog",
               },
            ]);
         });
      } finally {
         error.mockRestore();
      }
   });

   it("a refusal raised on a handle of a dead instance keeps its own type, which a router and a caller key on", async () => {
      await inTempDir(async (dir) => {
         const inflight = await openIn(dir);
         const sibling = await openIn(dir);
         let release!: () => void;
         const held = new Promise<void>((resolve) => (release = resolve));
         const refuse = async () => {
            await held;
            throw new DuckDBInstanceUnrecoverableError();
         };
         handleOf(inflight).run = refuse;
         handleOf(inflight).stream = refuse;
         const pending = inflight.runSQL("SELECT 5").catch((e: unknown) => e);
         await settle();
         failLikeDuckDB(handleOf(sibling), INVALIDATED_ERROR, () => true, {
            invalidates: false,
         });
         await expect(sibling.runSQL("SELECT 3")).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
         release();

         const refused = await pending;
         expect(refused).toBeInstanceOf(DuckDBInstanceUnrecoverableError);
      });
   });

   it("the invalidated answer marks without a probe", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const connection = await openIn(dir);
            const activeDB = activeDBOf(connection);
            let connects = 0;
            onNativeConnect(activeDB.instance, (real) => {
               connects++;
               return real();
            });
            failLikeDuckDB(
               handleOf(connection),
               INVALIDATED_ERROR,
               () => true,
               {
                  invalidates: false,
               },
            );
            const refusal = await connection
               .runSQL("SELECT 2")
               .catch((e: unknown) => e);
            expectReplacingFor(refusal, /^FATAL Error:/);
            expect(isDeadDuckDBInstance(activeDB)).toBe(true);
            expect(connects).toBe(0);
            expect(logged(warn, "duckdb_fatal_probe")).toEqual([]);
            expect(await deadInstanceClosed(activeDB)).toBe("closed");
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("a sibling's invalidation during the probe makes the probing statement the killer, counted once and logged as its type", async () => {
      const error = spyOn(logger, "error").mockImplementation(() => logger);
      try {
         await countingDeaths((deaths) =>
            inTempDir(async (dir) => {
               const probing = await openIn(dir);
               const sibling = await openIn(dir);
               const activeDB = activeDBOf(probing);
               let release!: () => void;
               const held = new Promise<void>((resolve) => (release = resolve));
               let started!: () => void;
               const connecting = new Promise<void>(
                  (resolve) => (started = resolve),
               );
               onNativeConnect(activeDB.instance, async (real) => {
                  started();
                  await held;
                  return real();
               });
               const dead: unknown[] = [];
               const unsubscribe = onDuckDBInstanceDead((i) => dead.push(i));
               try {
                  survivableFailure(probing);
                  const failing = probing
                     .runSQL("SELECT 2")
                     .catch((e: unknown) => e as Error);
                  await connecting;
                  expect(isDeadDuckDBInstance(activeDB)).toBe(false);

                  failLikeDuckDB(
                     handleOf(sibling),
                     INVALIDATED_ERROR,
                     () => true,
                     {
                        invalidates: false,
                     },
                  );
                  await expect(
                     sibling.runSQL("SELECT 3"),
                  ).rejects.toBeInstanceOf(DuckDBInstanceReplacingError);
                  expect(isDeadDuckDBInstance(activeDB)).toBe(true);

                  // The probe itself finds a healthy instance; DuckDB's verdict is already in.
                  release();
                  const failure = (await failing) as Error;
                  expect(failure.message).toMatch(/^INTERNAL Error:/);
                  expect(duckDBKillerOf(failure)).toBe(failure);
                  expect(dead).toEqual([activeDB]);
                  expect(await deaths()).toBe(1);
                  // The killer's type, not the sibling's FATAL answer that marked it.
                  expect(
                     logged(error, "duckdb_instance_invalidated").map(
                        (meta) => meta.fatalType,
                     ),
                  ).toEqual(["INTERNAL"]);
                  expect(await deadInstanceClosed(activeDB)).toBe("closed");
               } finally {
                  unsubscribe();
                  release();
               }
            }),
         );
      } finally {
         error.mockRestore();
      }
   });

   it("a probe that never settles leaves the call unanswered and logged as started", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const connection = await openIn(dir);
            const activeDB = activeDBOf(connection);
            let release!: () => void;
            const held = new Promise<void>((resolve) => (release = resolve));
            onNativeConnect(activeDB.instance, async (real) => {
               await held;
               return real();
            });
            survivableFailure(connection);
            let answered = false;
            const failing = connection
               .runSQL("SELECT 2")
               .catch((e: unknown) => {
                  answered = true;
                  return e as Error;
               });
            await settle();
            await settle();
            expect(answered).toBe(false);
            expect(logged(warn, "duckdb_fatal_probe")).toHaveLength(1);
            expect(logged(warn, "duckdb_fatal_survived")).toEqual([]);
            expect(isDeadDuckDBInstance(activeDB)).toBe(false);

            release();
            expect(((await failing) as Error).message).toMatch(/^INTERNAL/);
            expect(logged(warn, "duckdb_fatal_survived")).toHaveLength(1);
            await retire(connection);
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("a probe that DuckDB refuses for another reason is no proof, and logs only its code", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const connection = await openIn(dir);
            const activeDB = activeDBOf(connection);
            onNativeConnect(activeDB.instance, () =>
               Promise.reject(new Error("IO Error: connect exploded")),
            );
            survivableFailure(connection);
            const failure = await connection
               .runSQL("SELECT 2")
               .catch((e: unknown) => e as Error);
            expect((failure as Error).message).toMatch(/^INTERNAL Error:/);
            expect(duckDBKillerOf(failure)).toBeUndefined();
            expect(isDeadDuckDBInstance(activeDB)).toBe(false);
            const survived = logged(warn, "duckdb_fatal_survived");
            expect(survived).toHaveLength(1);
            expect(survived[0].probeErrorCode).toBe("Error");
            expect(JSON.stringify(warn.mock.calls)).not.toContain("exploded");
            await retire(connection);
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("an instance opened with invalidation off is never probed", async () => {
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         await inTempDir(async (dir) => {
            const connection = await openIn(dir);
            const activeDB = activeDBOf(connection);
            (
               connection as unknown as {
                  buildInstanceOptions(): Record<string, string>;
               }
            ).buildInstanceOptions = () => ({
               disable_database_invalidation: "true",
            });
            let connects = 0;
            onNativeConnect(activeDB.instance, (real) => {
               connects++;
               return real();
            });
            survivableFailure(connection);
            await expect(connection.runSQL("SELECT 2")).rejects.toThrow(
               /^INTERNAL Error:/,
            );
            expect(connects).toBe(0);
            expect(logged(warn, "duckdb_fatal_probe")).toEqual([]);
            expect(isDeadDuckDBInstance(activeDB)).toBe(false);
            await retire(connection);
         });
      } finally {
         warn.mockRestore();
      }
   });

   it("the last wrapper closing during the probe leaves the instance open for its verdict, and it closes once the call drains", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const activeDB = activeDBOf(connection);
         const closes = countCloses(activeDB);
         let release!: () => void;
         const held = new Promise<void>((resolve) => (release = resolve));
         let started!: () => void;
         const connecting = new Promise<void>((resolve) => (started = resolve));
         onNativeConnect(activeDB.instance, async (real) => {
            started();
            await held;
            return real();
         });
         // A real death: the instance is invalidated, so a connect to it answers the invalidated text, and one to a closed instance fails.
         failLikeDuckDB(handleOf(connection), INTERNAL_ERROR, (sql) =>
            sql.includes("SELECT 2"),
         );
         const failing = connection
            .runSQL("SELECT 2")
            .catch((e: unknown) => e as Error);
         await connecting;
         await connection.close();
         expect(closes.calls).toBe(0);

         release();
         const failure = (await failing) as Error;
         expect(duckDBKillerOf(failure)).toBe(failure);
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(closes.calls).toBeGreaterThan(0);
      });
   });

   it("the last wrapper detaching with a call in flight keeps the instance open until the call settles", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const activeDB = activeDBOf(connection);
         const shareKey = (connection as unknown as { shareKey: string })
            .shareKey;
         const closes = countCloses(activeDB);
         const held = holdStatement(connection, () => ({
            getRowObjectsJson: async () => [],
         }));
         const inFlight = connection.runSQL("SELECT 9");
         await held.started;
         await connection.close();
         hardCloseWhenIdle(connection);
         expect(closes.calls).toBe(0);
         expect(DuckDBConnection.activeDBs[shareKey]).toBe(activeDB);

         held.release();
         await inFlight;
         expect(closes.calls).toBe(1);
         expect(DuckDBConnection.activeDBs[shareKey]).toBeUndefined();
         expect(hardCloseOutcome(connection)).toBe("disconnected");
      });
   });

   it("a lookup while the last wrapper's call is in flight shares the instance, which then outlives the call", async () => {
      await inTempDir(async (dir) => {
         const connection = await openIn(dir);
         const activeDB = activeDBOf(connection);
         const closes = countCloses(activeDB);
         const held = holdStatement(connection, () => ({
            getRowObjectsJson: async () => [],
         }));
         const inFlight = connection.runSQL("SELECT 9");
         await held.started;
         await connection.close();
         hardCloseWhenIdle(connection);

         const sharer = await openIn(dir);
         expect(activeDBOf(sharer)).toBe(activeDB);
         held.release();
         await inFlight;
         expect(closes.calls).toBe(0);
         expect((await sharer.runSQL("SELECT 5 AS n")).rows).toEqual([
            { n: 5 },
         ]);
         await retire(sharer);
         expect(closes.calls).toBe(1);
      });
   });

   /** A call on `connection` that fails with INTERNAL once released, invalidating its instance as DuckDB does. */
   function failingOnRelease(connection: DuckDBConnection) {
      const handle = handleOf(connection);
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      let entered!: () => void;
      const started = new Promise<void>((resolve) => (entered = resolve));
      handle.run = async () => {
         entered();
         await gate;
         invalidateInstanceOf(handle);
         throw new Error(INTERNAL_ERROR);
      };
      const failing = connection
         .runSQL("SELECT 2")
         .catch((e: unknown) => e as Error) as Promise<Error>;
      return { release, started, failing };
   }

   it("a wrapper with a call in flight keeps the instance open when an idle sibling closes after it", async () => {
      await inTempDir(async (dir) => {
         const busy = await openIn(dir);
         const idle = await openIn(dir);
         const activeDB = activeDBOf(busy);
         const closes = countCloses(activeDB);
         const call = failingOnRelease(busy);
         await call.started;
         await busy.close();
         await idle.close();
         expect(closes.calls).toBe(0);

         call.release();
         const failure = await call.failing;
         expect(duckDBKillerOf(failure)).toBe(failure);
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(closes.calls).toBeGreaterThan(0);
      });
   });

   it("a wrapper with a call in flight keeps the instance open when another open's pending connect fails after it closes", async () => {
      await inTempDir(async (dir) => {
         const busy = await openIn(dir);
         const activeDB = activeDBOf(busy);
         const closes = countCloses(activeDB);
         let failConnect!: () => void;
         const gate = new Promise<void>(
            (_, reject) =>
               (failConnect = () => reject(new Error("connect failed"))),
         );
         let first = true;
         onNativeConnect(activeDB.instance, async (real) => {
            if (first) {
               first = false;
               await gate;
            }
            return real();
         });
         const late = connectionIn(dir);
         await settle();
         const call = failingOnRelease(busy);
         await call.started;
         await busy.close();

         failConnect();
         await (late as unknown as { connecting: Promise<void> }).connecting;
         expect(closes.calls).toBe(0);

         call.release();
         const failure = await call.failing;
         expect(duckDBKillerOf(failure)).toBe(failure);
         expect(isDeadDuckDBInstance(activeDB)).toBe(true);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
      });
   });

   it("names the strong path that holds an object, and none for an object it does not find", () => {
      class HeldForTheProbe {}
      const holder = { held: [new HeldForTheProbe()] };
      (globalThis as Record<string, unknown>).__heldForTheProbe = holder;
      try {
         expect(strongPathTo("HeldForTheProbe")?.slice(-3)).toEqual([
            "__heldForTheProbe -> Object",
            "held -> Array",
            "[0] -> HeldForTheProbe",
         ]);
      } finally {
         delete (globalThis as Record<string, unknown>).__heldForTheProbe;
      }
      expect(strongPathTo("NoSuchClassAnywhere")).toBeUndefined();
   });

   it("a stream its reader drops unfinished stops holding the instance once its closed wrapper is collected", async () => {
      await inTempDir(async (dir) => {
         const pendingBefore = pendingDuckDBReleases();
         // Dropped from a task of its own, so no frame of this test's stack
         // points at the wrapper.
         const dropped = await new Promise<
            Awaited<ReturnType<typeof dropUnfinishedStream>>
         >((resolve, reject) =>
            setImmediate(() => dropUnfinishedStream(dir).then(resolve, reject)),
         );
         const closes = countCloses(dropped.activeDB);
         // Collect until the FinalizationRegistry's cleanup (a task JSC
         // queues after a collection) closes the instance; each round yields
         // to a timer so that task runs. The wrapper is not dereferenced
         // here: a deref keeps it alive to the end of the job, through the
         // next collection.
         const collect = async (ms: number) => {
            const deadline = Date.now() + ms;
            while (closes.calls === 0 && Date.now() < deadline) {
               Bun.gc(true);
               await new Promise((resolve) => setTimeout(resolve, 10));
            }
         };
         await collect(10_000);
         if (closes.calls === 0) {
            // Still alive (#2936, seen only late in long macOS shards): say
            // what holds it. A strong path from a root is a leak, in the
            // product or the test, and fails with that path. No path means
            // something outside the heap graph holds it, suspected to be a
            // stale word in a conservatively scanned stack or register, which
            // this test cannot tell from a leak by timing alone.
            const path = strongPathTo(DroppedStreamWrapper.name);
            if (path === undefined) {
               // The snapshot's own collection freed it: let the cleanup run.
               await collect(2_000);
            } else if (path === null) {
               console.warn(
                  "#2936: the dropped wrapper is alive with no strong path from a GC root; something outside the heap graph holds it, so its close is not checked in this run",
               );
               // Return what the wrapper's collection would have released,
               // when its stream is still there to return.
               const stream = dropped.stream.deref();
               if (stream) {
                  await stream.return?.();
                  expect(pendingDuckDBReleases()).toBe(pendingBefore);
               }
               return;
            } else {
               throw new Error(
                  `The dropped wrapper is held by a strong path:\n${path.join("\n")}`,
               );
            }
         }
         expect(dropped.wrapper.deref()).toBeUndefined();
         expect(closes.calls).toBe(1);
         expect(pendingDuckDBReleases()).toBe(pendingBefore);
      });
   });
});

describe("a death returns the streams its holders left paused", () => {
   const ROWS = "SELECT i FROM range(10000) t(i)";

   /** A stream on `connection` read to its first row, so it is paused at a `yield`. */
   async function pausedStream(connection: DuckDBConnection) {
      const stream = connection
         .runSQLStream(ROWS, { rowLimit: 10000 })
         [Symbol.asyncIterator]();
      await stream.next();
      return stream;
   }

   /** Whether `promise` settles within seconds (a returned stream's drain is native fetches): a hang fails the assertion instead of timing the suite out. */
   async function settlesSoon(promise: Promise<unknown>): Promise<boolean> {
      let timer: ReturnType<typeof setTimeout>;
      try {
         return await Promise.race([
            promise.then(
               () => true,
               () => true,
            ),
            new Promise<boolean>((resolve) => {
               timer = setTimeout(() => resolve(false), 5000);
            }),
         ]);
      } finally {
         clearTimeout(timer!);
      }
   }

   /** Collect, then let the FinalizationRegistry's cleanup run, as a loaded runner can between a stream's pause and the death. */
   async function collect() {
      for (let i = 0; i < 5; i++) {
         Bun.gc(true);
         await new Promise((resolve) => setTimeout(resolve, 10));
      }
   }

   /** Kill the instance of `dir` from a wrapper of its own. */
   async function killFrom(dir: string) {
      const killer = await openIn(dir);
      failOn(killer, INTERNAL_ERROR);
      await expect(killer.runSQL("SELECT 2")).rejects.toThrow(
         /^INTERNAL Error:/,
      );
   }

   it("a stream its reader left on a row drains when its instance dies", async () => {
      await inTempDir(async (dir) => {
         const holder = await openIn(dir);
         const activeDB = activeDBOf(holder);
         const probe = failOn(holder, "", () => false);
         const stream = await pausedStream(holder);
         expect(duckDBCallsInFlight(holder)).toBe(1);

         await killFrom(dir);

         expect(await settlesSoon(deadInstanceClosed(activeDB))).toBe(true);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(probe.disconnects).toBe(1);
         expect(duckDBCallsInFlight(holder)).toBe(0);
         await expect(stream.next()).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
      });
   });

   it("a stream its reader dropped drains when its instance dies, while its wrapper is still held", async () => {
      await inTempDir(async (dir) => {
         const holder = await openIn(dir);
         const activeDB = activeDBOf(holder);
         const probe = failOn(holder, "", () => false);
         await (async () => {
            await pausedStream(holder);
         })();
         Bun.gc(true);
         await settle();

         await killFrom(dir);

         expect(await settlesSoon(deadInstanceClosed(activeDB))).toBe(true);
         expect(await deadInstanceClosed(activeDB)).toBe("closed");
         expect(probe.disconnects).toBe(1);
         expect(duckDBCallsInFlight(holder)).toBe(0);
      });
   });

   it("a returned stream reads its result to the end at the death, unless its instance is abandoned", async () => {
      await inTempDir(async (dir) => {
         const plain = await openIn(dir);
         const plainDB = activeDBOf(plain);
         const disconnects = failOn(plain, "", () => false);
         // The handle's disconnects around each fetch: a drain that outlived the close shows here only when the close wins the race, so the mid-drain abandonment test also pins it.
         const disconnectsAtFetch: number[] = [];
         const plainFetches = spyOnHandle(plain, () =>
            disconnectsAtFetch.push(disconnects.disconnects),
         );
         await pausedStream(plain);
         const read = plainFetches.fetches;
         disconnectsAtFetch.length = 0;
         // The dropped stream is held through its wrapper, which the reads after the death keep reachable: a wrapper nothing holds is collected with its stream, and the death then disconnects an orphan with nothing to drain (#2956).
         await collect();
         await killFrom(dir);
         expect(await settlesSoon(deadInstanceClosed(plainDB))).toBe(true);
         expect(plainFetches.fetches).toBeGreaterThan(read);
         expect(disconnectsAtFetch.length).toBeGreaterThan(0);
         expect(disconnectsAtFetch.every((n) => n === 0)).toBe(true);
         expect(disconnects.disconnects).toBe(1);
         expect(duckDBCallsInFlight(plain)).toBe(0);
      });
      await inTempDir(async (dir) => {
         const catalog = await openIn(dir);
         const catalogDB = activeDBOf(catalog);
         await catalog.runSQL("ATTACH ':memory:' AS x");
         failOn(catalog, "", () => false);
         const catalogFetches = spyOnHandle(catalog);
         await pausedStream(catalog);
         const read = catalogFetches.fetches;
         await collect();
         await killFrom(dir);
         expect(await settlesSoon(deadInstanceClosed(catalogDB))).toBe(true);
         expect(await deadInstanceClosed(catalogDB)).toBe("abandoned");
         expect(catalogFetches.fetches).toBe(read);
         expect(duckDBCallsInFlight(catalog)).toBe(0);
      });
   });

   it("a drain stops when a sibling's death abandons its instance mid-drain", async () => {
      await inTempDir(async (dir) => {
         const streaming = await openIn(dir);
         const catalogDB = activeDBOf(streaming);
         await streaming.runSQL("ATTACH ':memory:' AS x");
         let fetches = 0;
         handleOf(streaming).stream = async () => ({
            async *yieldRowObjectJson() {
               yield [{ a: 1 }];
               yield [{ a: 2 }];
            },
            async fetchChunk() {
               fetches++;
               // The first drain fetch is where the sibling kills the catalog instance, which abandons it.
               if (fetches === 1) await killFrom(dir);
               return { rowCount: 1 };
            },
         });
         for await (const row of streaming.runSQLStream("SELECT 1")) {
            void row;
            break;
         }
         expect(await deadInstanceClosed(catalogDB)).toBe("abandoned");
         expect(fetches).toBe(1);
      });
   });

   it("a reader resuming a returned stream gets the refusal, not the end of its rows", async () => {
      await inTempDir(async (dir) => {
         const holder = await openIn(dir);
         let resume!: () => void;
         const parked = new Promise<void>((resolve) => (resume = resolve));
         let first!: () => void;
         const started = new Promise<void>((resolve) => (first = resolve));
         const reading = (async () => {
            for await (const row of holder.runSQLStream(ROWS, {
               rowLimit: 10000,
            })) {
               void row;
               first();
               await parked;
            }
            return "completed";
         })().catch((error: unknown) => error);
         await started;

         await killFrom(dir);
         resume();

         expect(await settlesSoon(reading)).toBe(true);
         expect(await reading).toBeInstanceOf(DuckDBInstanceReplacingError);
      });
   });

   it("a pull in flight settles first, and the next pull is refused", async () => {
      await inTempDir(async (dir) => {
         const holder = await openIn(dir);
         const activeDB = activeDBOf(holder);
         let release!: () => void;
         const gate = new Promise<void>((resolve) => (release = resolve));
         // Resolved once the second pull is in the native read.
         let reading!: () => void;
         const pulling = new Promise<void>((resolve) => (reading = resolve));
         handleOf(holder).stream = async () => ({
            async *yieldRowObjectJson() {
               yield [{ a: 1 }];
               reading();
               await gate;
               yield [{ a: 2 }];
            },
         });
         const stream = holder.runSQLStream("SELECT 1")[Symbol.asyncIterator]();
         await stream.next();
         const pull = stream.next();
         await pulling;

         await killFrom(dir);
         release();

         expect(await pull).toEqual({ value: { a: 2 }, done: false });
         await expect(stream.next()).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
         expect(await settlesSoon(deadInstanceClosed(activeDB))).toBe(true);
         expect(duckDBCallsInFlight(holder)).toBe(0);
      });
   });

   it("the killer's own stream answers the killer, not the refusal, while a sibling's paused stream is returned", async () => {
      await inTempDir(async (dir) => {
         const killer = await openIn(dir);
         const sibling = await openIn(dir);
         const activeDB = activeDBOf(killer);
         const paused = await pausedStream(sibling);
         failLikeDuckDB(handleOf(killer), INTERNAL_ERROR, (sql) =>
            sql.includes("BOOM"),
         );

         const failure = await (async () => {
            for await (const row of killer.runSQLStream("SELECT 'BOOM'")) {
               void row;
            }
         })().catch((error: unknown) => error);

         expect(failure).not.toBeInstanceOf(DuckDBInstanceReplacingError);
         expect((failure as Error).message).toMatch(/^INTERNAL Error:/);
         expect(duckDBKillerOf(failure as Error)).toBe(failure as Error);
         await expect(paused.next()).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
         expect(await settlesSoon(deadInstanceClosed(activeDB))).toBe(true);
         expect(duckDBCallsInFlight(killer)).toBe(0);
         expect(duckDBCallsInFlight(sibling)).toBe(0);
      });
   });

   it("a stream nobody pulled is not counted, and its first pull on the dead instance is the refusal", async () => {
      await inTempDir(async (dir) => {
         const holder = await openIn(dir);
         const activeDB = activeDBOf(holder);
         const stream = holder.runSQLStream(ROWS)[Symbol.asyncIterator]();

         await killFrom(dir);

         expect(duckDBCallsInFlight(holder)).toBe(0);
         expect(await settlesSoon(deadInstanceClosed(activeDB))).toBe(true);
         await expect(stream.next()).rejects.toBeInstanceOf(
            DuckDBInstanceReplacingError,
         );
         expect(duckDBCallsInFlight(holder)).toBe(0);
      });
   });
});
