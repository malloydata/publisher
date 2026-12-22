// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A run in this process keeps its lease alive while it runs. A stop only
 * aborts it: the run records CANCELLED itself as it unwinds, and keeps its
 * slot until then (a stuck one is warned about after a grace, never settled
 * by the stop). A run whose lease was taken from it aborts itself at its next
 * renewal; failed renewals and a committed run are left alone. Over the real
 * run store, with the clock and timers the spec drives.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../../logger";
import type { ResourceRepository } from "../../../storage/DatabaseInterface";
import { DuckDBConnection } from "../../../storage/duckdb/DuckDBConnection";
import { MaterializationRepository } from "../../../storage/duckdb/MaterializationRepository";
import { createDuckDBRepository } from "../../../storage/duckdb/DuckDBRepository";
import {
   createRunLeasePolicy,
   LEASE_RENEW_INTERVAL_MS,
   trackedRunIds,
} from "../../../storage/duckdb/run_lease";
import { initializeSchema } from "../../../storage/duckdb/schema";
import type { MaterializationHost } from "../host";
import { MaterializationService } from "./materialization_service";
import {
   RUN_TIMED_OUT_ERROR,
   RunLifecycle,
   RunTimers,
   STOP_UNWIND_WARN_MS,
} from "./run_lifecycle";
import { installSettings } from "../../../test_helpers/settings_env";
import { RUN_TIMED_OUT_CODE } from "../../../storage/DatabaseInterface";

const ENV_ID = "env-lease";

let db: DuckDBConnection;
let repository: ResourceRepository;
const clock = { ms: Date.parse("2030-01-01T00:00:00Z") };

/** Timers the spec fires by hand. */
class ManualTimers implements RunTimers {
   readonly intervals = new Map<number, { ms: number; fn: () => void }>();
   readonly timeouts = new Map<number, { ms: number; fn: () => void }>();
   private seq = 0;
   every(ms: number, fn: () => void) {
      const id = ++this.seq;
      this.intervals.set(id, { ms, fn });
      return () => void this.intervals.delete(id);
   }
   after(ms: number, fn: () => void) {
      const id = ++this.seq;
      this.timeouts.set(id, { ms, fn });
      return () => void this.timeouts.delete(id);
   }
   now() {
      return clock.ms;
   }
   fireIntervals() {
      for (const { fn } of [...this.intervals.values()]) fn();
   }
   fireTimeouts() {
      const due = [...this.timeouts.entries()];
      for (const [id, { fn }] of due) {
         this.timeouts.delete(id);
         fn();
      }
   }
}

beforeEach(async () => {
   clock.ms = Date.parse("2030-01-01T00:00:00Z");
   db = new DuckDBConnection(":memory:");
   await db.initialize();
   await initializeSchema(db);
   await db.run(
      `INSERT INTO environments (id, name, path, created_at, updated_at)
       VALUES (?, 'lease-env', '/tmp/lease-env', now(), now())`,
      [ENV_ID],
   );
   repository = createDuckDBRepository(
      db,
      createRunLeasePolicy({ now: () => clock.ms }),
   );
});

afterEach(async () => {
   // Runs these specs start never settle: leave no id tracked for the next.
   trackedRunIds.clear();
   await db.close();
});

async function until(condition: () => Promise<boolean>): Promise<void> {
   for (let i = 0; i < 200; i++) {
      if (await condition()) return;
      await new Promise((r) => setTimeout(r, 0));
   }
   throw new Error("condition never held");
}

describe("stopping a run stuck in an await that ignores its abort", () => {
   it("keeps a stopped run's slot until the run unwinds, warning when it has not after the grace", async () => {
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      // Ignores the abort, as a warehouse statement in flight does, until
      // the spec lets it unwind.
      let unwind!: () => void;
      const unwound = new Promise<void>((resolve) => {
         lifecycle.runInBackground(
            run.id,
            () =>
               new Promise<void>((_, reject) => {
                  unwind = () => reject(new Error("aborted"));
               }),
            resolve,
         );
      });

      expect(await lifecycle.cancel(run.id)).toBeUndefined();
      expect(
         lifecycle.runningAbortControllers.get(run.id)?.signal.aborted,
      ).toBe(true);
      expect([...timers.timeouts.values()].map((t) => t.ms)).toEqual([
         STOP_UNWIND_WARN_MS,
      ]);

      const warn = spyOn(logger, "warn");
      try {
         timers.fireTimeouts();
         expect(
            warn.mock.calls.some(([message]) =>
               String(message).includes("has not unwound since its abort"),
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
      // Past the grace the run is still active and still holds its slot:
      // a second build of the package is refused while the first may write.
      expect((await repository.getMaterializationById(run.id))?.status).toBe(
         "PENDING",
      );
      await expect(
         repository.createMaterialization(ENV_ID, "pkg"),
      ).rejects.toThrow();

      // Once it unwinds it records CANCELLED itself, and frees the slot.
      unwind();
      await unwound;
      const stopped = await repository.getMaterializationById(run.id);
      expect(stopped?.status).toBe("CANCELLED");
      expect(stopped?.error).toBe("Cancelled");
      expect(
         (await repository.createMaterialization(ENV_ID, "pkg")).status,
      ).toBe("PENDING");
   });

   it("leaves a run that unwound itself within the grace as it recorded it", async () => {
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      await new Promise<void>((resolve) => {
         lifecycle.runInBackground(
            run.id,
            (signal) =>
               new Promise<void>((_, reject) =>
                  signal.addEventListener("abort", () =>
                     reject(new Error("aborted")),
                  ),
               ),
            resolve,
         );
         void lifecycle.cancel(run.id);
      });
      expect((await repository.getMaterializationById(run.id))?.status).toBe(
         "CANCELLED",
      );
      // Its watchdog went with it.
      expect(timers.timeouts.size).toBe(0);
   });
});

describe("another process taking the store", () => {
   it("aborts every run in this process", async () => {
      // Through the service, so the store's word reaches the runs.
      let takenOver!: () => void;
      const service = new MaterializationService({
         storageManager: {
            getRepository: () => repository,
            onStoreTakenOver: (listener: () => void) => {
               takenOver = listener;
            },
         },
      } as unknown as MaterializationHost);
      const { lifecycle } = service as unknown as { lifecycle: RunLifecycle };
      const signals: AbortSignal[] = [];
      const settles: Promise<void>[] = [];
      for (const name of ["one", "two"]) {
         const run = await repository.createMaterialization(ENV_ID, name);
         settles.push(
            new Promise<void>((resolve) =>
               lifecycle.runInBackground(
                  run.id,
                  (signal) =>
                     new Promise<void>((_, reject) => {
                        signals.push(signal);
                        signal.addEventListener("abort", () =>
                           reject(new Error("aborted")),
                        );
                     }),
                  resolve,
               ),
            ),
         );
      }
      takenOver();
      await Promise.all(settles);
      expect(signals.map((s) => s.aborted)).toEqual([true, true]);
      expect(lifecycle.runsInFlight).toBe(0);
   });
});

describe("a whole-run deadline (materialization.runTimeoutSeconds)", () => {
   let restore: () => void;
   afterEach(() => restore());

   it("ends a run still running at the deadline, recording FAILED with RUN_TIMED_OUT, not retryable", async () => {
      restore = installSettings({
         env: { PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS: "3600" },
      }).restore;
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      const settled = new Promise<void>((resolve) => {
         lifecycle.runInBackground(
            run.id,
            (signal) =>
               new Promise<void>((_, reject) =>
                  signal.addEventListener("abort", () =>
                     reject(new Error("aborted")),
                  ),
               ),
            resolve,
         );
      });
      expect([...timers.timeouts.values()].map((t) => t.ms)).toEqual([
         3_600_000,
      ]);
      const warn = spyOn(logger, "warn");
      try {
         timers.fireTimeouts();
         await settled;
         expect(warn.mock.calls as unknown[][]).toContainEqual([
            "materialization.run.timed_out",
            { runId: run.id, runTimeoutSeconds: 3600 },
         ]);
      } finally {
         warn.mockRestore();
      }
      const stopped = await repository.getMaterializationById(run.id);
      expect(stopped?.status).toBe("FAILED");
      expect(stopped?.error).toBe(RUN_TIMED_OUT_ERROR);
      expect(stopped?.metadata).toMatchObject({
         timedOut: true,
         errorCode: RUN_TIMED_OUT_CODE,
         errorRetryable: false,
      });
      // Its watchdogs went with it.
      expect(timers.timeouts.size).toBe(0);
   });

   it("keeps a stop by hand CANCELLED when the deadline passes while it unwinds", async () => {
      restore = installSettings({
         env: { PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS: "60" },
      }).restore;
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      let unwind!: () => void;
      const settled = new Promise<void>((resolve) => {
         lifecycle.runInBackground(
            run.id,
            () =>
               new Promise<void>((_, reject) => {
                  unwind = () => reject(new Error("aborted"));
               }),
            resolve,
         );
      });
      await lifecycle.cancel(run.id);
      timers.fireTimeouts();
      unwind();
      await settled;
      const stopped = await repository.getMaterializationById(run.id);
      expect(stopped?.status).toBe("CANCELLED");
      expect(stopped?.metadata?.timedOut).toBeUndefined();
   });

   it("sets no deadline by default, and disarms one when the run settles first", async () => {
      restore = installSettings({ env: {} }).restore;
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      lifecycle.runInBackground(run.id, () => new Promise<void>(() => {}));
      expect(timers.timeouts.size).toBe(0);
      restore();

      restore = installSettings({
         env: { PUBLISHER_MATERIALIZATION_RUN_TIMEOUT_SECONDS: "60" },
      }).restore;
      const quick = await repository.createMaterialization(ENV_ID, "other");
      await new Promise<void>((resolve) => {
         lifecycle.runInBackground(quick.id, async () => {}, resolve);
      });
      expect(timers.timeouts.size).toBe(0);
   });
});

describe("the expiry sweep after a stalled event loop", () => {
   it("leaves a run this process still runs, and fails an untracked run of the same owner", async () => {
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const tracked = await repository.createMaterialization(ENV_ID, "tracked");
      lifecycle.runInBackground(tracked.id, () => new Promise<void>(() => {}));
      // Same owner string, but no lifecycle here runs it.
      const orphan = await repository.createMaterialization(ENV_ID, "orphan");
      expect(orphan.leaseOwner).toBe(tracked.leaseOwner);

      // The loop stalled past the lease validity: the heartbeat has not fired.
      clock.ms += 10 * 60_000;
      const policy = createRunLeasePolicy({ now: () => clock.ms });
      const failed = await new MaterializationRepository(
         db,
         policy,
      ).failExpired("expired");

      expect(failed.map((m) => m.id)).toEqual([orphan.id]);
      expect(
         (await repository.getMaterializationById(tracked.id))?.status,
      ).toBe("PENDING");
   });
});

describe("a run's heartbeat", () => {
   it("renews the lease every interval while the run lives, and ends with it", async () => {
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      let finish!: () => void;
      const settled = new Promise<void>((resolve) =>
         lifecycle.runInBackground(
            run.id,
            () => new Promise<void>((done) => (finish = done)),
            resolve,
         ),
      );
      const [{ ms }] = [...timers.intervals.values()];
      expect(ms).toBe(LEASE_RENEW_INTERVAL_MS);

      clock.ms += 100_000;
      timers.fireIntervals();
      await until(
         async () =>
            (
               await repository.getMaterializationById(run.id)
            )?.leaseExpiresAt?.getTime() ===
            clock.ms + 120_000,
      );

      finish();
      await settled;
      expect(timers.intervals.size).toBe(0);
   });

   it("leaves a committed run to finish, without a lease-loss warning", async () => {
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      lifecycle.runInBackground(run.id, () => new Promise<void>(() => {}));
      // Committed; its post-commit rebind and reclaim are still running.
      await repository.updateMaterialization(run.id, {
         status: "MANIFEST_ROWS_READY",
      });
      await repository.updateMaterialization(run.id, {
         status: "MANIFEST_FILE_READY",
      });
      const warn = spyOn(logger, "warn");
      try {
         timers.fireIntervals();
         await new Promise((r) => setTimeout(r, 50));
         expect(
            warn.mock.calls.some(([m]) =>
               String(m).includes("no longer holds its lease"),
            ),
         ).toBe(false);
      } finally {
         warn.mockRestore();
      }
      expect(
         lifecycle.runningAbortControllers.get(run.id)!.signal.aborted,
      ).toBe(false);
   });

   it("survives a renewal after storage has closed: the getter's throw does not escape the timer", async () => {
      const timers = new ManualTimers();
      let closed = false;
      const lifecycle = new RunLifecycle(() => {
         if (closed) throw new Error("Storage not initialized");
         return repository;
      }, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      lifecycle.runInBackground(run.id, () => new Promise<void>(() => {}));
      closed = true;
      expect(() => timers.fireIntervals()).not.toThrow();
      await new Promise((r) => setTimeout(r, 20));
      // The next tick runs again: the in-flight flag was reset.
      expect(() => timers.fireIntervals()).not.toThrow();
   });

   it("goes on through renewals that fail, however long the store stays unreachable", async () => {
      const timers = new ManualTimers();
      const failing = Object.create(repository) as ResourceRepository;
      failing.renewMaterializationLease = async () => {
         throw new Error("store unreachable");
      };
      const lifecycle = new RunLifecycle(() => failing, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      lifecycle.runInBackground(run.id, () => new Promise<void>(() => {}));
      for (let tick = 0; tick < 6; tick++) {
         clock.ms += LEASE_RENEW_INTERVAL_MS;
         timers.fireIntervals();
         await new Promise((r) => setTimeout(r, 5));
      }
      // Six failed renewals span more than a lease's validity.
      expect(
         lifecycle.runningAbortControllers.get(run.id)!.signal.aborted,
      ).toBe(false);
   });

   it("aborts the run when its lease was taken from it", async () => {
      const timers = new ManualTimers();
      const lifecycle = new RunLifecycle(() => repository, timers);
      const run = await repository.createMaterialization(ENV_ID, "pkg");
      lifecycle.runInBackground(run.id, () => new Promise<void>(() => {}));
      // A sweep failed it after its lease lapsed.
      await repository.updateMaterialization(run.id, { status: "FAILED" });

      timers.fireIntervals();
      await until(
         async () =>
            lifecycle.runningAbortControllers.get(run.id)!.signal.aborted,
      );
   });
});
