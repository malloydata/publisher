// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   BoundedSemaphore,
   checkLockOrder,
   heldLocks,
   KeyedLock,
   Lock,
   LOCK_RANKS,
   LockOrderError,
   locks,
   releaseUnlessAborted,
} from ".";

// On in every spec through the test preload; on here too, so this spec
// stands alone.
checkLockOrder();

/** Whether `promise` has settled by the time pending callbacks have run. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
   let done = false;
   void promise.then(
      () => (done = true),
      () => (done = true),
   );
   await new Promise((resolve) => setTimeout(resolve, 0));
   return done;
}

describe("the ranks", () => {
   it("follow depth in the tree, as section 2.1 lists them", () => {
      expect(Object.entries(LOCK_RANKS)).toEqual([
         ["server", 5],
         ["environment", 10],
         ["connections", 20],
         ["packages", 25],
         ["package", 30],
         ["versionSlot", 40],
         ["versionSlotFiles", 45],
         ["packagePlacement", 47],
         ["dltChild", 48],
         ["dltWorkDir", 49],
         ["tableSet", 50],
         ["tableName", 60],
         ["themeStore", 85],
         ["duckdbInstance", 93],
         ["duckdbSetup", 94],
         ["storeConn", 95],
         ["statementGate", 96],
      ]);
   });
});

describe("the test-only held set", () => {
   const environment = new Lock("environment", "sales");
   const pkg = new Lock("package", "orders");
   const version = new Lock("versionSlot", "orders@1.0.0");
   const laterVersion = new Lock("versionSlot", "orders@2.0.0");

   it("lets a context take locks in rank order", async () => {
      const seen = await environment.run(() =>
         pkg.run(() => version.run(async () => heldLocks())),
      );
      expect(seen).toEqual([
         "environment(sales)",
         "package(orders)",
         "versionSlot(orders@1.0.0)",
      ]);
   });

   it("refuses a lower-rank lock under a higher one before it waits", async () => {
      await expect(
         version.run(() => pkg.run(async () => undefined)),
      ).rejects.toThrow(LockOrderError);
      // Nothing was left held or queued.
      expect(pkg.isLocked()).toBe(false);
      expect(version.isLocked()).toBe(false);
   });

   it("refuses a reentry rather than waiting on itself", async () => {
      await expect(
         pkg.run(() => pkg.run(async () => undefined)),
      ).rejects.toThrow(/package\(orders\).*package\(orders\)/);
   });

   it("takes peers of one rank in identity order only", async () => {
      await version.run(() => laterVersion.run(async () => undefined));
      await expect(
         laterVersion.run(() => version.run(async () => undefined)),
      ).rejects.toThrow(LockOrderError);
   });

   it("forgets a hold once its work settles, so work it started is not judged by it", async () => {
      let spawned!: Promise<unknown>;
      await version.run(async () => {
         spawned = (async () => {
            await new Promise((resolve) => setTimeout(resolve, 5));
            return pkg.run(async () => heldLocks());
         })();
      });
      expect(await spawned).toEqual(["package(orders)"]);
   });

   it("refuses a lower rank in work started without detaching while the hold is still on", async () => {
      let release!: () => void;
      const hold = new Promise<void>((resolve) => (release = resolve));
      let spawn!: (spawned: { run: Promise<unknown> }) => void;
      const spawned = new Promise<{ run: Promise<unknown> }>(
         (r) => (spawn = r),
      );
      const holding = version.run(async () => {
         spawn({ run: pkg.run(async () => undefined) });
         await hold;
      });
      await expect((await spawned).run).rejects.toThrow(LockOrderError);
      release();
      await holding;
   });
});

describe("locks.with, locks.within and locks.detach", () => {
   it("takes every scope by rank and identity, whatever order they are named in", async () => {
      const a = new Lock("versionSlot", "p@2");
      const b = new Lock("versionSlot", "p@1");
      const p = new Lock("package", "p");
      const seen = await locks.with(locks.root(), [a, p, b], async (held) => ({
         token: held.locks.map((l) => l.key),
         context: heldLocks(),
      }));
      expect(seen.token).toEqual(["p", "p@1", "p@2"]);
      expect(seen.context).toEqual([
         "package(p)",
         "versionSlot(p@1)",
         "versionSlot(p@2)",
      ]);
   });

   it("within takes deeper locks for its callback only, and refuses shallower ones", async () => {
      const v = new Lock("versionSlot", "p@1");
      const t = new Lock("tableSet", "env|p");
      const p = new Lock("package", "p");
      await locks.with(locks.root(), [v], async (held) => {
         const inner = await locks.within(held, [t], async (deeper) => ({
            token: deeper.locks.map((l) => l.kind),
            context: heldLocks(),
         }));
         expect(inner.token).toEqual(["versionSlot", "tableSet"]);
         expect(inner.context).toEqual(["versionSlot(p@1)", "tableSet(env|p)"]);
         expect(t.isLocked()).toBe(false);
         await expect(
            locks.within(held, [p], async () => undefined),
         ).rejects.toThrow(LockOrderError);
      });
   });

   it("detach starts work that holds nothing, whatever its starter holds", async () => {
      const v = new Lock("versionSlot", "p@1");
      const p = new Lock("package", "p");
      let release!: () => void;
      const hold = new Promise<void>((resolve) => (release = resolve));
      let resolve!: (seen: string[]) => void;
      let reject!: (error: unknown) => void;
      const detached = new Promise<string[]>((res, rej) => {
         resolve = res;
         reject = rej;
      });
      const holding = v.run(async () => {
         locks.detach(() =>
            p.run(async () => heldLocks()).then(resolve, reject),
         );
         await hold;
      });
      expect(await detached).toEqual(["package(p)"]);
      release();
      await holding;
   });
});

describe("releaseUnlessAborted", () => {
   it("gives up a queued take at the abort, and hands its turn on when it comes", async () => {
      const lock = new Lock("package", "p");
      const release = await lock.acquire();
      const abort = new AbortController();
      let abandoned = 0;
      const taken = releaseUnlessAborted(
         lock.acquire(),
         abort.signal,
         () => (abandoned += 1),
      );
      expect(await settled(taken)).toBe(false);
      abort.abort();
      expect(await taken).toBeUndefined();
      expect(abandoned).toBe(1);
      release();
      await settled(Promise.resolve());
      expect(lock.isLocked()).toBe(false);
   });

   it("gives up at once on a signal that has already aborted", async () => {
      const lock = new Lock("package", "p");
      const release = await lock.acquire();
      const taken = releaseUnlessAborted(lock.acquire(), AbortSignal.abort());
      expect(await settled(taken)).toBe(true);
      expect(await taken).toBeUndefined();
      release();
   });

   it("answers the release when the lock comes first, and an abort after that takes nothing back", async () => {
      const lock = new Lock("package", "p");
      const abort = new AbortController();
      let abandoned = 0;
      const release = await releaseUnlessAborted(
         lock.acquire(),
         abort.signal,
         () => (abandoned += 1),
      );
      abort.abort();
      await settled(Promise.resolve());
      expect(lock.isLocked()).toBe(true);
      expect(abandoned).toBe(0);
      release!();
      expect(lock.isLocked()).toBe(false);
   });
});

describe("KeyedLock", () => {
   it("serializes one key, lets other keys through and forgets a key nobody holds", async () => {
      const keyed = new KeyedLock("tableSet");
      const release = await keyed.acquire("k");
      const sameKey = keyed.acquire("k");
      const otherKey = keyed.acquire("other");
      expect(await settled(sameKey)).toBe(false);
      expect(await settled(otherKey)).toBe(true);
      release();
      (await sameKey)();
      (await otherKey)();
      expect(keyed.size).toBe(0);
   });

   it("forgets a key whose acquire was refused for its order", async () => {
      const keyed = new KeyedLock("tableSet");
      const name = new KeyedLock("tableName");
      await expect(
         name.withLock("t", () => keyed.withLock("k", async () => undefined)),
      ).rejects.toThrow(LockOrderError);
      expect(keyed.size).toBe(0);
      expect(name.size).toBe(0);
   });
});

describe("BoundedSemaphore", () => {
   it("hands out its slots and answers undefined once none frees within the wait", async () => {
      const slots = new BoundedSemaphore(1, 10);
      const release = await slots.acquire();
      expect(release).toBeDefined();
      expect(slots.free).toBe(0);
      expect(await slots.acquire()).toBeUndefined();
      release!();
      // The waiter that timed out takes its turn and hands it straight on.
      await settled(Promise.resolve());
      expect(slots.free).toBe(1);
   });
});
