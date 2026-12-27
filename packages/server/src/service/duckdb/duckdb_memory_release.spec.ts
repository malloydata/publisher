// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Releasing memory under pressure: the squeeze reaches only idle, unlocked
// instances; the unload picks only an idle, unpinned, non-latest version,
// least recently used first; and against a real DuckDB a squeeze lowers what
// the instance holds while a locked instance refuses it untouched.
import { DuckDBInstance } from "@duckdb/node-api";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import { describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { instanceIdOf, installDuckDBHardClose } from "./duckdb_hard_close";
import { installDuckDBInstanceSharing } from "./duckdb_instance_sharing";
import {
   installDuckDBStatementGate,
   withStatementGate,
   withStatementGatesIfFree,
} from "./duckdb_statement_gate";
import {
   runExclusiveOnNativeInstance,
   runInternalSQL,
   sandboxedDuckDBOptions,
} from "./duckdb_lockdown";
import { heldDuckDBInstanceCaps } from "./duckdb_instance_caps";
import {
   allocatorFlusher,
   openJanitorForTesting,
   flushDuckDBAllocator,
   isLockedConfigurationError,
   openSqueezeTargets,
   type MemoryReleaseDeps,
   pickVersionToUnload,
   releaseDuckDBMemory,
   type SqueezeTarget,
   rotatedPast,
   SQUEEZES_PER_PASS,
   squeezeIdleInstances,
   squeezeNativeInstance,
   type UnloadCandidate,
   UNLOAD_IDLE_MS,
} from "./duckdb_memory_release";

function target(
   overrides: Partial<SqueezeTarget> & { freed?: number } = {},
): SqueezeTarget & { squeezes: number } {
   const t = {
      id: 1,
      squeezes: 0,
      locked: () => false,
      busy: () => false,
      squeeze: async () => {
         t.squeezes++;
         return { beforeBytes: 100 + (overrides.freed ?? 0), afterBytes: 100 };
      },
      ...overrides,
   };
   return t;
}

describe("squeezeIdleInstances", () => {
   it("squeezes an idle unlocked instance and sums what DuckDB freed", async () => {
      const a = target({ freed: 30 });
      const b = target({ freed: 12 });
      expect(await squeezeIdleInstances([a, b])).toEqual({
         squeezed: 2,
         partial: 0,
         skippedBusy: 0,
         skippedLocked: 0,
         failed: 0,
         freedBytes: 42,
         lastAttempted: 1,
      });
   });

   it("never squeezes a locked instance or one with a statement in flight", async () => {
      const locked = target({ locked: () => true });
      const busy = target({ busy: () => true });
      const outcome = await squeezeIdleInstances([locked, busy]);
      expect(outcome).toMatchObject({
         squeezed: 0,
         skippedLocked: 1,
         skippedBusy: 1,
      });
      expect(locked.squeezes + busy.squeezes).toBe(0);
   });

   it("reads busy right before each squeeze, not once for the pass", async () => {
      let inFlight = false;
      const first = target({
         squeeze: async () => {
            // A statement starts on the second instance meanwhile.
            inFlight = true;
            return { beforeBytes: 1, afterBytes: 1 };
         },
      });
      const second = target({ busy: () => inFlight });
      const outcome = await squeezeIdleInstances([first, second]);
      expect(outcome).toMatchObject({ squeezed: 1, skippedBusy: 1 });
      expect(second.squeezes).toBe(0);
   });

   it("counts a squeeze DuckDB could not bring to its target as partial", async () => {
      const outcome = await squeezeIdleInstances([
         target({
            squeeze: async () => ({
               beforeBytes: 9,
               afterBytes: 4,
               partial: true,
            }),
         }),
         target(),
      ]);
      expect(outcome).toMatchObject({ squeezed: 2, partial: 1, freedBytes: 5 });
   });

   it("counts DuckDB's lock refusal as locked, and any other failure as failed", async () => {
      const outcome = await squeezeIdleInstances([
         target({
            squeeze: async () => {
               throw new Error(
                  'Invalid Input Error: Cannot change configuration option "memory_limit" - the configuration has been locked',
               );
            },
         }),
         target({
            squeeze: async () => {
               throw new Error("boom");
            },
         }),
      ]);
      expect(outcome).toMatchObject({ skippedLocked: 1, failed: 1 });
   });
});

describe("a pass's bounded squeeze", () => {
   it("squeezes at most the limit, and the next pass goes on after the last one", async () => {
      const targets = Array.from({ length: 20 }, (_, i) =>
         target({ id: i + 1 }),
      );
      const squeezedIds = (ts: typeof targets) =>
         ts.filter((t) => t.squeezes > 0).map((t) => t.id);
      const first = await squeezeIdleInstances(
         rotatedPast(targets, undefined),
         {
            limit: 8,
         },
      );
      expect(first.squeezed).toBe(8);
      expect(squeezedIds(targets)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
      const second = await squeezeIdleInstances(
         rotatedPast(targets, first.lastAttempted),
         { limit: 8 },
      );
      expect(second.lastAttempted).toBe(16);
      const third = await squeezeIdleInstances(
         rotatedPast(targets, second.lastAttempted),
         { limit: 8 },
      );
      // Wraps: 17 to 20, then 1 to 4 again.
      expect(third.lastAttempted).toBe(4);
      expect(targets.map((t) => t.squeezes)).toEqual([
         2, 2, 2, 2, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1,
      ]);
   });

   it("does not spend the limit on instances it skips", async () => {
      const targets = [
         target({ id: 1, locked: () => true }),
         target({ id: 2, busy: () => true }),
         target({ id: 3 }),
      ];
      expect(await squeezeIdleInstances(targets, { limit: 1 })).toMatchObject({
         squeezed: 1,
         skippedLocked: 1,
         skippedBusy: 1,
      });
   });

   it("bounds a real release pass to SQUEEZES_PER_PASS", async () => {
      const targets = Array.from({ length: SQUEEZES_PER_PASS + 5 }, (_, i) =>
         target({ id: 1000 + i }),
      );
      const outcome = await releaseDuckDBMemory(
         {
            stopIdleLoadWorkers: async () => 0,
            flush: async () => {},
            squeezeTargets: () => targets,
            unloadCandidates: () => [],
            unload: () => {},
            now: () => 0,
         },
         { unload: () => false },
      );
      expect(outcome.squeeze.squeezed).toBe(SQUEEZES_PER_PASS);
   });
});

describe("pickVersionToUnload", () => {
   const NOW = 10 * UNLOAD_IDLE_MS;
   const candidate = (
      versionId: string,
      overrides: Partial<UnloadCandidate> = {},
   ): UnloadCandidate => ({
      environmentName: "env",
      packageName: "pkg",
      versionId,
      lastUsedAt: 0,
      mayBeLatest: false,
      pinned: false,
      ...overrides,
   });

   it("picks the least recently used idle version", () => {
      expect(
         pickVersionToUnload(
            [
               candidate("2.0.0", { lastUsedAt: 300 }),
               candidate("1.0.0", { lastUsedAt: 100 }),
               candidate("1.5.0", { lastUsedAt: 200 }),
            ],
            NOW,
         )?.versionId,
      ).toBe("1.0.0");
   });

   it("skips a version pinned by in-flight work, the latest, and one served recently", () => {
      expect(
         pickVersionToUnload(
            [
               candidate("1.0.0", { lastUsedAt: 0, pinned: true }),
               candidate("1.1.0", { lastUsedAt: 1, mayBeLatest: true }),
               candidate("1.2.0", { lastUsedAt: NOW - UNLOAD_IDLE_MS + 1 }),
               candidate("1.3.0", { lastUsedAt: NOW - UNLOAD_IDLE_MS }),
            ],
            NOW,
         )?.versionId,
      ).toBe("1.3.0");
   });

   it("picks nothing when every version is held", () => {
      expect(
         pickVersionToUnload(
            [
               candidate("1.0.0", { pinned: true }),
               candidate("2.0.0", { mayBeLatest: true }),
            ],
            NOW,
         ),
      ).toBeUndefined();
   });
});

describe("releaseDuckDBMemory", () => {
   function deps(overrides: Partial<MemoryReleaseDeps> = {}) {
      const unloaded: string[] = [];
      let flushes = 0;
      const d: MemoryReleaseDeps = {
         stopIdleLoadWorkers: async () => 0,
         flush: async () => {
            flushes++;
         },
         squeezeTargets: () => [target({ freed: 5 })],
         unloadCandidates: () => [
            {
               environmentName: "env",
               packageName: "pkg",
               versionId: "1.0.0",
               lastUsedAt: 0,
               mayBeLatest: false,
               pinned: false,
            },
         ],
         unload: (c) => unloaded.push(`${c.packageName}@${c.versionId}`),
         now: () => UNLOAD_IDLE_MS,
         ...overrides,
      };
      return { d, unloaded, flushes: () => flushes };
   }

   it("flushes and squeezes, and unloads nothing until pressure is sustained", async () => {
      const h = deps();
      const outcome = await releaseDuckDBMemory(h.d, { unload: () => false });
      expect(outcome.flushed).toBe(true);
      expect(outcome.squeeze.squeezed).toBe(1);
      expect(outcome.unloaded).toBeUndefined();
      expect(h.unloaded).toEqual([]);
      expect(h.flushes()).toBe(1);
   });

   it("unloads one version under sustained pressure", async () => {
      const h = deps();
      const outcome = await releaseDuckDBMemory(h.d, { unload: () => true });
      expect(outcome.unloaded).toEqual({
         environmentName: "env",
         packageName: "pkg",
         versionId: "1.0.0",
      });
      expect(h.unloaded).toEqual(["pkg@1.0.0"]);
   });

   it("stops the idle load workers on every pass, and has them gone before it decides to unload", async () => {
      const steps: string[] = [];
      const h = deps({
         stopIdleLoadWorkers: async () => {
            await new Promise((r) => setTimeout(r, 5));
            steps.push("workers stopped");
            return 3;
         },
         flush: async () => void steps.push("flushed"),
      });
      const outcome = await releaseDuckDBMemory(h.d, {
         unload: () => {
            steps.push("unload?");
            return false;
         },
      });
      expect(steps).toEqual(["workers stopped", "flushed", "unload?"]);
      expect(outcome.stoppedLoadWorkers).toBe(3);
   });

   it("goes on past load workers it could not stop", async () => {
      const h = deps({
         stopIdleLoadWorkers: async () => {
            throw new Error("no pool");
         },
      });
      const outcome = await releaseDuckDBMemory(h.d, { unload: () => true });
      expect(outcome.stoppedLoadWorkers).toBe(0);
      expect(outcome.flushed).toBe(true);
      expect(h.unloaded).toEqual(["pkg@1.0.0"]);
   });

   it("goes on past a failed flush", async () => {
      const h = deps({
         flush: async () => {
            throw new Error("no janitor");
         },
      });
      const outcome = await releaseDuckDBMemory(h.d, { unload: () => false });
      expect(outcome.flushed).toBe(false);
      expect(outcome.squeeze.squeezed).toBe(1);
   });
});

/** An unlocked in-memory instance holding a table of about 170 MB. */
async function loadedInstance(): Promise<{
   instance: DuckDBInstance;
   used: () => Promise<number>;
   limit: () => Promise<string>;
   dispose: () => void;
}> {
   const spill = fs.mkdtempSync(path.join(os.tmpdir(), "squeeze-"));
   const instance = await DuckDBInstance.create(":memory:", {
      memory_limit: "1GB",
      threads: "2",
      temp_directory: spill,
   });
   const connection = await instance.connect();
   await connection.run(
      "CREATE TABLE t AS SELECT range AS id, md5(range::VARCHAR) AS s FROM range(2000000)",
   );
   const scalar = async (sql: string) =>
      (await connection.runAndReadAll(sql)).getRowObjects()[0]?.v;
   return {
      instance,
      used: async () =>
         Number(
            await scalar(
               "SELECT sum(memory_usage_bytes)::BIGINT AS v FROM duckdb_memory()",
            ),
         ),
      limit: async () =>
         String(await scalar("SELECT current_setting('memory_limit') AS v")),
      dispose: () => {
         connection.disconnectSync();
         instance.closeSync();
         fs.rmSync(spill, { recursive: true, force: true });
      },
   };
}

describe("squeezeNativeInstance, against a real DuckDB", () => {
   it("lowers what an idle instance holds and restores its limit", async () => {
      const db = await loadedInstance();
      try {
         const before = await db.used();
         const limit = await db.limit();
         const { beforeBytes, afterBytes } = await squeezeNativeInstance(
            db.instance,
            () => false,
         );
         expect(beforeBytes).toBeGreaterThan(50 * 2 ** 20);
         expect(afterBytes).toBeLessThan(beforeBytes / 2);
         expect(await db.used()).toBeLessThan(before / 2);
         // Restored as DuckDB renders it (`953.6 MiB` for 1GB), which it reads
         // back a rounding lower; and from then on it stays put, pass after pass.
         const restored = await db.limit();
         expect(
            Math.abs(parseFloat(restored) - parseFloat(limit)),
         ).toBeLessThan(0.2);
         await squeezeNativeInstance(db.instance, () => false);
         await squeezeNativeInstance(db.instance, () => false);
         expect(await db.limit()).toBe(restored);
      } finally {
         db.dispose();
      }
   });

   it("reports a squeeze DuckDB cannot bring to its target as partial, and restores the limit", async () => {
      // No spill directory: the in-memory table cannot be evicted.
      const instance = await DuckDBInstance.create(":memory:", {
         memory_limit: "1GB",
         threads: "2",
         temp_directory: "",
      });
      const connection = await instance.connect();
      try {
         await connection.run(
            "CREATE TABLE t AS SELECT range AS id, md5(range::VARCHAR) AS s FROM range(2000000)",
         );
         const limit = async () =>
            String(
               (
                  await connection.runAndReadAll(
                     "SELECT current_setting('memory_limit') AS v",
                  )
               ).getRowObjects()[0]?.v,
            );
         const before = await limit();
         const result = await squeezeNativeInstance(instance, () => false);
         expect(result.partial).toBe(true);
         // Restored, within DuckDB's rendering of it.
         expect(
            Math.abs(parseFloat(await limit()) - parseFloat(before)),
         ).toBeLessThan(0.2);
      } finally {
         connection.disconnectSync();
         instance.closeSync();
      }
   });

   it("leaves a locked instance as it is", async () => {
      const db = await loadedInstance();
      try {
         const lock = await db.instance.connect();
         await lock.run("SET lock_configuration = true");
         lock.disconnectSync();
         const before = await db.used();
         let refused: unknown;
         try {
            await squeezeNativeInstance(db.instance, () => false);
         } catch (error) {
            refused = error;
         }
         expect(isLockedConfigurationError(refused)).toBe(true);
         expect(await db.used()).toBe(before);
      } finally {
         db.dispose();
      }
   });

   it("does not squeeze once a statement has started on the instance", async () => {
      const db = await loadedInstance();
      try {
         const before = await db.used();
         await expect(
            squeezeNativeInstance(db.instance, () => true),
         ).rejects.toThrow();
         expect(await db.used()).toBe(before);
      } finally {
         db.dispose();
      }
   });
});

describe("openSqueezeTargets", () => {
   it("reads an instance as busy while a statement runs on any of its connections", async () => {
      installDuckDBInstanceSharing();
      installDuckDBStatementGate();
      installDuckDBHardClose();
      const connection = new DuckDBConnection({
         name: "inflight",
         databasePath: ":memory:",
      });
      try {
         await connection.runSQL("SELECT 1");
         const shareKey = (connection as unknown as { shareKey: string })
            .shareKey;
         const id = instanceIdOf(DuckDBConnection.activeDBs[shareKey]);
         const target = () => openSqueezeTargets().find((t) => t.id === id)!;
         expect(target().busy()).toBe(false);
         const rows = connection.runSQLStream(
            "SELECT range AS i FROM range(100000)",
         );
         await rows.next();
         expect(target().busy()).toBe(true);
         await rows.return?.(undefined);
         expect(target().busy()).toBe(false);
         // Unlocked and idle: squeezed through the instance's own hold.
         const squeezed = await target().squeeze();
         expect(squeezed.afterBytes).toBeLessThanOrEqual(squeezed.beforeBytes);
      } finally {
         await connection.close();
      }
   });
});

describe("taking every session's gate for a squeeze", () => {
   it("takes them all at once, so a statement that comes right after cannot stall it", async () => {
      installDuckDBStatementGate();
      const first = {};
      const second = {};
      const events: string[] = [];
      const squeeze = withStatementGatesIfFree([first, second], async () => {
         events.push("squeeze ran");
      });
      // A statement on the second session, started right after: a long one
      // (a stream read to its end), held until the spec lets it go.
      let unblock: () => void = () => {};
      const blocker = new Promise<void>((resolve) => (unblock = resolve));
      const statement = withStatementGate(second, async () => {
         await blocker;
         events.push("statement ran");
      });
      const settled = await Promise.race([
         squeeze.then(() => "squeeze settled"),
         new Promise((resolve) => setTimeout(() => resolve("stalled"), 200)),
      ]);
      unblock();
      await Promise.all([squeeze, statement]);
      expect(settled).toBe("squeeze settled");
      expect(events).toEqual(["squeeze ran", "statement ran"]);
   });

   it("takes none while one is held", async () => {
      installDuckDBStatementGate();
      const first = {};
      const second = {};
      let unblock: () => void = () => {};
      const holding = withStatementGate(
         second,
         () => new Promise<void>((resolve) => (unblock = resolve)),
      );
      await Promise.resolve();
      let ran = false;
      expect(
         await withStatementGatesIfFree([first, second], async () => {
            ran = true;
         }),
      ).toEqual({ ran: false });
      expect(ran).toBe(false);
      unblock();
      await holding;
   });
});

describe("a squeeze and the instance's own sessions", () => {
   it("holds a statement one of them starts until the limit is restored", async () => {
      installDuckDBStatementGate();
      installDuckDBInstanceSharing();
      installDuckDBHardClose();
      const spill = fs.mkdtempSync(path.join(os.tmpdir(), "squeeze-gate-"));
      const connection = new DuckDBConnection({
         name: "gated",
         databasePath: ":memory:",
         tempDirectory: spill,
      });
      try {
         // Enough to make the eviction take a while.
         await connection.runSQL(
            "CREATE TABLE t AS SELECT range AS id, md5(range::VARCHAR) AS s FROM range(2000000)",
         );
         const shareKey = (connection as unknown as { shareKey: string })
            .shareKey;
         const activeDB = DuckDBConnection.activeDBs[shareKey];
         const target = openSqueezeTargets().find(
            (t) => t.id === instanceIdOf(activeDB),
         )!;
         const events: string[] = [];
         let statement: Promise<unknown> | undefined;
         // A session starts a statement just as the squeeze lowers the limit,
         // after its last busy check.
         const original = activeDB.instance.connect.bind(activeDB.instance);
         const connect = spyOn(activeDB.instance, "connect").mockImplementation(
            async () => {
               const fresh = await original();
               const run = fresh.run.bind(fresh);
               fresh.run = ((sql: string) => {
                  if (sql.includes("'32MB'")) {
                     statement ??= connection
                        .runSQL("SELECT current_setting('memory_limit') AS m")
                        .then((result) => {
                           events.push(
                              `statement saw ${String(result.rows[0]?.m)}`,
                           );
                        });
                  }
                  return run(sql);
               }) as typeof fresh.run;
               return fresh;
            },
         );
         const before = String(
            (
               await connection.runSQL(
                  "SELECT current_setting('memory_limit') AS m",
               )
            ).rows[0]?.m,
         );
         await target.squeeze().then(() => events.push("squeeze done"));
         connect.mockRestore();
         await statement;
         // It waited at its gate for the restore, so it never saw 32MB.
         expect(events[0]).toBe("squeeze done");
         expect(events[1]).not.toContain("30.5 MiB");
         expect(parseFloat(events[1].split(" ")[2])).toBeCloseTo(
            parseFloat(before),
            0,
         );
      } finally {
         await connection.close();
         fs.rmSync(spill, { recursive: true, force: true });
      }
   });
});

describe("a squeeze and an aborted statement", () => {
   it("lets a statement queued behind the squeeze end at its abort, and the squeeze go on", async () => {
      installDuckDBStatementGate();
      installDuckDBInstanceSharing();
      installDuckDBHardClose();
      const spill = fs.mkdtempSync(path.join(os.tmpdir(), "squeeze-abort-"));
      const connection = new DuckDBConnection({
         name: "aborted",
         databasePath: ":memory:",
         tempDirectory: spill,
      });
      try {
         await connection.runSQL(
            "CREATE TABLE t AS SELECT range AS id, md5(range::VARCHAR) AS s FROM range(2000000)",
         );
         const shareKey = (connection as unknown as { shareKey: string })
            .shareKey;
         const activeDB = DuckDBConnection.activeDBs[shareKey];
         const target = openSqueezeTargets().find(
            (t) => t.id === instanceIdOf(activeDB),
         )!;
         const events: string[] = [];
         let queued: Promise<void> | undefined;
         const original = activeDB.instance.connect.bind(activeDB.instance);
         const connect = spyOn(activeDB.instance, "connect").mockImplementation(
            async () => {
               const fresh = await original();
               const run = fresh.run.bind(fresh);
               fresh.run = ((sql: string) => {
                  if (sql.includes("'32MB'") && !queued) {
                     // A caller's statement queues at its gate, then its
                     // caller gives up while the squeeze holds the gate.
                     const controller = new AbortController();
                     queued = connection
                        .runSQL("SELECT 1", { abortSignal: controller.signal })
                        .then(
                           () => {
                              events.push("statement ran");
                           },
                           () => {
                              events.push("statement ended at its abort");
                           },
                        );
                     controller.abort();
                  }
                  return run(sql);
               }) as typeof fresh.run;
               return fresh;
            },
         );
         const squeezed = target.squeeze().then(
            (result) => events.push(`squeeze done, partial=${result.partial}`),
            (error: unknown) => events.push(`squeeze failed: ${String(error)}`),
         );
         await Promise.all([squeezed, queued]);
         connect.mockRestore();
         // The abort ended the wait without the gate; the interrupt it may
         // send goes to the session's own connection, never the squeeze's.
         expect(events).toEqual([
            "statement ended at its abort",
            "squeeze done, partial=false",
         ]);
      } finally {
         await connection.close();
         fs.rmSync(spill, { recursive: true, force: true });
      }
   });
});

describe("a squeeze and a lockdown of the same instance", () => {
   it("waits for a lockdown in the instance's lane, then leaves the locked instance alone", async () => {
      installDuckDBInstanceSharing();
      installDuckDBStatementGate();
      installDuckDBHardClose();
      const connection = new DuckDBConnection({
         name: "lane",
         databasePath: ":memory:",
      });
      try {
         await connection.runSQL("SELECT 1");
         const shareKey = (connection as unknown as { shareKey: string })
            .shareKey;
         const activeDB = DuckDBConnection.activeDBs[shareKey];
         const target = openSqueezeTargets().find(
            (t) => t.id === instanceIdOf(activeDB),
         )!;
         let open: () => void = () => {};
         const gate = new Promise<void>((resolve) => (open = resolve));
         const events: string[] = [];
         // The lockdown's own connection, opened before the squeeze is watched.
         const lockConnection = await activeDB.instance.connect();
         // A lockdown in progress: it holds the lane until it has locked.
         const lockdown = runExclusiveOnNativeInstance(
            activeDB.instance,
            async () => {
               await gate;
               await lockConnection.run("SET lock_configuration = true");
               lockConnection.disconnectSync();
               events.push("lockdown released the lane");
            },
         );
         // Every native connect from here on is the squeeze's.
         const original = activeDB.instance.connect.bind(activeDB.instance);
         const connect = spyOn(activeDB.instance, "connect").mockImplementation(
            () => {
               events.push("squeeze connected");
               return original();
            },
         );
         const squeeze = target.squeeze().then(
            () => "squeezed",
            (error: unknown) =>
               isLockedConfigurationError(error) ? "locked" : String(error),
         );
         // Let the squeeze run as far as it can while the lane is held.
         await new Promise((resolve) => setTimeout(resolve, 50));
         open();
         await lockdown;
         expect(await squeeze).toBe("locked");
         connect.mockRestore();
         // Its native connect came only after the lockdown left the lane.
         expect(events).toEqual([
            "lockdown released the lane",
            "squeeze connected",
         ]);
      } finally {
         await connection.close();
      }
   });

   it("runs a step nested in the same lane at once, where waiting would deadlock", async () => {
      // A DuckLake attach holds the lane and its session setup sets the limit
      // in the same lane.
      const key = {};
      const order: string[] = [];
      await runExclusiveOnNativeInstance(key, async () => {
         order.push("outer");
         await runExclusiveOnNativeInstance(key, async () => {
            order.push("inner");
         });
      });
      // A step from another chain still waits for the lane.
      let release: () => void = () => {};
      const holding = runExclusiveOnNativeInstance(
         key,
         () => new Promise<void>((resolve) => (release = resolve)),
      );
      const waiting = runExclusiveOnNativeInstance(key, async () => {
         order.push("after");
      });
      await new Promise((resolve) => setTimeout(resolve, 20));
      order.push("released");
      release();
      await Promise.all([holding, waiting]);
      expect(order).toEqual(["outer", "inner", "released", "after"]);
   });

   it("reads a package sandbox as locked, so it is never squeezed", async () => {
      installDuckDBInstanceSharing();
      installDuckDBStatementGate();
      installDuckDBHardClose();
      const root = fs.mkdtempSync(path.join(os.tmpdir(), "squeeze-sandbox-"));
      const sandbox = new DuckDBConnection({
         name: "duckdb",
         databasePath: ":memory:",
         ...sandboxedDuckDBOptions(root),
      });
      try {
         await runInternalSQL(sandbox, "SELECT 1");
         const shareKey = (sandbox as unknown as { shareKey: string }).shareKey;
         const target = openSqueezeTargets().find(
            (t) => t.id === instanceIdOf(DuckDBConnection.activeDBs[shareKey]),
         )!;
         expect(target.locked()).toBe(true);
      } finally {
         await sandbox.close();
         fs.rmSync(root, { recursive: true, force: true });
      }
   });
});

describe("the allocator flush", () => {
   it("opens its janitor once, and sets its limit on every flush", async () => {
      let opens = 0;
      const statements: string[] = [];
      const flush = allocatorFlusher(async () => {
         opens++;
         return {
            run: async (sql: string) => {
               statements.push(sql);
            },
         };
      });
      await flush();
      await flush();
      await flush();
      expect(opens).toBe(1);
      expect(statements).toEqual(Array(3).fill("SET memory_limit = '32MB'"));
   });

   it("opens it again after an open that failed", async () => {
      let opens = 0;
      const flush = allocatorFlusher(async () => {
         opens++;
         if (opens === 1) throw new Error("no instance");
         return { run: async () => undefined };
      });
      await expect(flush()).rejects.toThrow("no instance");
      await flush();
      expect(opens).toBe(2);
   });

   it("closes a janitor whose connection failed, and does not hold it", async () => {
      const closed: string[] = [];
      const create = spyOn(DuckDBInstance, "create").mockImplementation(
         async () =>
            ({
               connect: async () => {
                  throw new Error("no connection");
               },
               closeSync: () => closed.push("closed"),
            }) as unknown as DuckDBInstance,
      );
      const held = heldDuckDBInstanceCaps().length;
      try {
         const flush = allocatorFlusher(openJanitorForTesting);
         await expect(flush()).rejects.toThrow("no connection");
         await expect(flush()).rejects.toThrow("no connection");
      } finally {
         create.mockRestore();
      }
      expect(closed).toEqual(["closed", "closed"]);
      expect(heldDuckDBInstanceCaps().length).toBe(held);
   });

   it("runs against a real DuckDB", async () => {
      await flushDuckDBAllocator();
      await flushDuckDBAllocator();
   });
});
