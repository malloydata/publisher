// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of {@link PlanLifecycle}: one package version's build plan
 * as it is loaded, marked stale by a connection edit, re-derived and waited
 * on. Pinned through its public surface with a fake owner and a `derive`
 * the spec controls.
 */

import { describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import * as compile from "./plan/build_plan_compile";
import { BuildPlanRefreshingError } from "../../errors";
import type { LoadPackageOutcome } from "../package/load/package_load_pool";
import {
   failedWorkerPlan,
   makePlanOutcome,
   makeTwoConnectionPlan,
   okWorkerPlan,
} from "../../test_helpers/materialization_test_fixtures";
import type { PlannedExtract } from "./domain/extract_generation";
import { PlanLifecycle } from "./plan_lifecycle";

type WorkerPlan = LoadPackageOutcome["buildPlan"];

/** A lifecycle over a package with no models, counting its refresh callbacks. */
function lifecycle(): { plan: PlanLifecycle; refreshed: () => number } {
   let refreshed = 0;
   const plan = new PlanLifecycle(
      {
         packageName: () => "pkg",
         versionId: () => undefined,
         metadata: () => ({}) as never,
         buildPlanPackage: {} as never,
      },
      () => refreshed++,
   );
   return { plan, refreshed: () => refreshed };
}

/** A promise the spec settles, for a `derive` that is still running. */
function deferred<T>(): {
   promise: Promise<T>;
   resolve: (value: T) => void;
   reject: (err: unknown) => void;
} {
   let resolve!: (value: T) => void;
   let reject!: (err: unknown) => void;
   const promise = new Promise<T>((res, rej) => {
      resolve = res;
      reject = rej;
   });
   return { promise, resolve, reject };
}

/** Whether `p` has settled, after the microtasks queued so far ran. */
async function settled(p: Promise<unknown>): Promise<boolean> {
   let done = false;
   void p.then(
      () => (done = true),
      () => (done = true),
   );
   for (let i = 0; i < 20; i++) await Promise.resolve();
   return done;
}

/** Everything a good plan over two connections carries, each side table set. */
function richOutcome() {
   return makePlanOutcome({
      plan: makeTwoConnectionPlan(),
      databaseSourceEligibility: {
         eligibleEntityIds: new Set(["addr-a", "addr-b"]),
         refused: {},
      },
      buildConnectionNames: ["conn_skipped"],
      materializePlans: { "a@m.malloy": { sourceID: "a@m.malloy" } as never },
      rollupsKeepingGates: ["r@m.malloy"],
      refusedRollups: {
         "q@m.malloy": { baseSourceName: "base", grain: ["g"] } as never,
      },
      refusalNotices: { "q@m.malloy": { code: "rollup-not-built" } },
      compilerKeys: { "addr-a": "build-a" },
      annotationFindings: [{ code: "finding", message: "m" } as never],
   });
}

describe("PlanLifecycle.load", () => {
   it("adopts the worker's plan and everything compiled beside it", async () => {
      const { plan } = lifecycle();
      const outcome = richOutcome();
      expect(await plan.load(okWorkerPlan(outcome))).toBeNumber();
      expect(plan.failed).toBe(false);
      expect(plan.buildPlan).toBe(outcome.plan);
      expect(plan.servingPlan()).toBe(outcome.plan);
      expect(plan.databaseSourceEligibility).toBe(
         outcome.databaseSourceEligibility,
      );
      expect([...plan.rollupsKeepingGates]).toEqual(["r@m.malloy"]);
      expect(plan.compilerKeys).toEqual({ "addr-a": "build-a" });
      // Every connection a source builds on, the skipped ones included.
      expect([...(plan.connectionNames() ?? [])].sort()).toEqual([
         "conn_a",
         "conn_b",
         "conn_skipped",
      ]);
   });

   it("fails closed on a failed plan: no plan, eligibility unknown, any connection edit re-derives", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      expect(await plan.load(failedWorkerPlan())).toBeUndefined();
      expect(plan.failed).toBe(true);
      expect(plan.buildPlan).toBeNull();
      expect(plan.servingPlan()).toBeNull();
      expect(plan.databaseSourceEligibility).toBeUndefined();
      expect(plan.incrementalPolicySources).toEqual([]);
      expect([...plan.rollupsKeepingGates]).toEqual([]);
      expect(plan.refusedRollups).toEqual({});
      expect(plan.refusalNotices).toEqual({});
      expect(plan.compilerKeys).toEqual({});
      expect(plan.connectionNames()).toBeNull();
   });

   it("a failed load keeps nothing of the previous load, its findings and materialize plans included", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      await plan.load(failedWorkerPlan());
      expect(plan.annotationFindings).toEqual([]);
      expect(plan.materializePlans).toEqual({});
   });
});

describe("PlanLifecycle staleness and refresh", () => {
   it("is current until a connection edit, and a refresh of a current plan derives nothing", async () => {
      const { plan, refreshed } = lifecycle();
      await plan.load(okWorkerPlan());
      expect(plan.isStale()).toBe(false);
      await plan.whenCurrent(1);
      let derives = 0;
      expect(
         await plan.refresh(async () => {
            derives++;
            return okWorkerPlan();
         }),
      ).toBe(true);
      expect(derives).toBe(0);
      // A refresh with nothing to do does not call back.
      expect(refreshed()).toBe(0);
   });

   it("re-derives a burst of edits once, and releases the waiters", async () => {
      const { plan, refreshed } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale(["conn_a"]);
      plan.markStale(["conn_b"]);
      plan.markStale();
      const waiting = plan.whenCurrent(60_000);
      expect(await settled(waiting)).toBe(false);
      let derives = 0;
      const derive = async () => {
         derives++;
         return okWorkerPlan();
      };
      const [first, second] = await Promise.all([
         plan.refresh(derive),
         plan.refresh(derive),
      ]);
      expect([first, second]).toEqual([true, true]);
      expect(derives).toBe(1);
      expect(refreshed()).toBe(1);
      expect(plan.isStale()).toBe(false);
      await waiting;
   });

   it("runs refreshes one at a time, in the order they were asked", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      const events: string[] = [];
      const gate = deferred<WorkerPlan>();
      const first = plan.refresh(async () => {
         events.push("first started");
         const result = await gate.promise;
         events.push("first finished");
         return result;
      });
      const second = plan.refresh(
         async () => {
            events.push("second started");
            return okWorkerPlan();
         },
         { retryFailed: true },
      );
      await settled(second);
      expect(events).toEqual(["first started"]);
      gate.resolve(okWorkerPlan());
      await Promise.all([first, second]);
      // The second found the plan current and derived nothing.
      expect(events).toEqual(["first started", "first finished"]);
   });

   it("releases the waiters only by a refresh that started after the latest edit", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale(["conn_a"]);
      const waiting = plan.whenCurrent(60_000);
      const gate = deferred<WorkerPlan>();
      const first = plan.refresh(() => gate.promise);
      await settled(first);
      // An edit while the first re-derivation runs: its result predates it.
      plan.markStale(["conn_a"]);
      gate.resolve(okWorkerPlan());
      expect(await first).toBe(true);
      expect(plan.isStale()).toBe(true);
      expect(await settled(waiting)).toBe(false);
      expect(await plan.refresh(async () => okWorkerPlan())).toBe(true);
      expect(plan.isStale()).toBe(false);
      await waiting;
   });

   it("installs through `install` outside the chain: a refresh started meanwhile is not held behind it, and the older plan is not put back", async () => {
      const { plan, refreshed } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale(["conn_a"]);
      const lock = deferred<void>();
      let applyFirst!: () => void;
      const first = plan.refresh(async () => okWorkerPlan(), {
         install: async (apply) => {
            applyFirst = apply;
            // Waits for a lock a run's re-plan holds.
            await lock.promise;
            apply();
            return true;
         },
      });
      for (let i = 0; i < 20 && !applyFirst; i++) await Promise.resolve();
      expect(applyFirst).toBeDefined();
      // That run re-plans while it holds the lock: it is not chained behind
      // the install waiting for the lock, so it does not deadlock.
      plan.markStale(["conn_a"]);
      expect(await plan.refresh(async () => okWorkerPlan())).toBe(true);
      const second = plan.servingPlan();
      expect(plan.isStale()).toBe(false);
      lock.resolve();
      expect(await first).toBe(true);
      // The first, derived before the second, leaves the second's plan.
      expect(plan.servingPlan()).toBe(second);
      expect(refreshed()).toBe(1);
   });

   it("changes nothing when `install` declines, so the plan stays stale", async () => {
      const { plan, refreshed } = lifecycle();
      await plan.load(okWorkerPlan());
      const before = plan.servingPlan();
      plan.markStale(["conn_a"]);
      expect(
         await plan.refresh(async () => okWorkerPlan(), {
            install: async () => false,
         }),
      ).toBe(false);
      expect(plan.servingPlan()).toBe(before);
      expect(plan.isStale()).toBe(true);
      expect(refreshed()).toBe(0);
   });

   it("answers a reader past the timeout with BuildPlanRefreshingError (a 503)", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      const err = await plan.whenCurrent(5).catch((e: unknown) => e);
      expect(err).toBeInstanceOf(BuildPlanRefreshingError);
      expect((err as Error).message).toContain("package pkg");
      // The plan is still stale: only a refresh clears it.
      expect(plan.isStale()).toBe(true);
   });

   it("fails a re-derivation for a package that serves an older model than its files", async () => {
      const { plan, refreshed } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      expect(
         await plan.refresh(async () => okWorkerPlan(), {
            isStale: () => true,
         }),
      ).toBe(false);
      expect(plan.failed).toBe(true);
      expect(plan.isStale()).toBe(false);
      expect(refreshed()).toBe(1);
   });

   it("re-derives a failed plan only when a retry is asked for", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      await plan.refresh(async () => failedWorkerPlan());
      let derives = 0;
      const derive = async () => {
         derives++;
         return okWorkerPlan();
      };
      // Not stale, so a plain refresh does nothing and reports the failure.
      expect(await plan.refresh(derive)).toBe(false);
      expect(derives).toBe(0);
      expect(await plan.refresh(derive, { retryFailed: true })).toBe(true);
      expect(derives).toBe(1);
      expect(plan.failed).toBe(false);
   });
});

describe("PlanLifecycle refresh with keepOnFailure", () => {
   it("keeps the plan in force, current and not failed, when the re-derivation fails", async () => {
      const { plan } = lifecycle();
      const outcome = richOutcome();
      await plan.load(okWorkerPlan(outcome));
      const before = plan.buildPlan;
      plan.markStale();
      expect(
         await plan.refresh(async () => failedWorkerPlan(), {
            keepOnFailure: true,
         }),
      ).toBe(false);
      expect(plan.failed).toBe(false);
      expect(plan.isStale()).toBe(false);
      expect(plan.buildPlan).toBe(before);
   });

   it("fails as any refresh does when a connection edit is marked while it derives", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      plan.markStale();
      const derive = deferred<WorkerPlan>();
      const refreshing = plan.refresh(() => derive.promise, {
         keepOnFailure: true,
      });
      for (let i = 0; i < 5; i++) await Promise.resolve();
      // The edit lands mid-derivation; its own refresh queues behind.
      plan.markStale(["conn_a"]);
      derive.resolve(failedWorkerPlan());
      expect(await refreshing).toBe(false);
      expect(plan.failed).toBe(true);
      expect(plan.buildPlan).toBeNull();
      // The edit is still pending: the plan stays stale until its refresh.
      expect(plan.isStale()).toBe(true);
      expect(await plan.refresh(async () => okWorkerPlan())).toBe(true);
      expect(plan.failed).toBe(false);
   });
});

describe("PlanLifecycle after an edit that moves addresses", () => {
   const eligible = (plan: PlanLifecycle) =>
      [...plan.databaseSourceEligibility!.eligibleEntityIds].sort();

   it("unbinds the connection's tables at once, until a plan derived after the edit", async () => {
      const { plan, refreshed } = lifecycle();
      const outcome = richOutcome();
      await plan.load(okWorkerPlan(outcome));
      plan.markStale(["conn_a"], ["conn_a"]);
      expect(refreshed()).toBe(1);
      expect([...plan.unboundAddresses]).toEqual(["addr-a"]);
      expect(eligible(plan)).toEqual(["addr-b"]);
      // The plan itself is still there, stale, for readers to wait out.
      expect(plan.buildPlan).toBe(outcome.plan);
      await plan.refresh(async () => okWorkerPlan(richOutcome()));
      expect(plan.unboundAddresses.size).toBe(0);
      expect(eligible(plan)).toEqual(["addr-a", "addr-b"]);
   });

   it("unbinds nothing for an edit that moves no address", async () => {
      const { plan, refreshed } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      const unboundSince = plan.unboundSince();
      plan.markStale(["conn_a"]);
      expect(refreshed()).toBe(0);
      expect(plan.unboundAddresses.size).toBe(0);
      expect(eligible(plan)).toEqual(["addr-a", "addr-b"]);
      expect(unboundSince(["addr-a"])).toBe(false);
   });

   it("keeps them unbound when the re-derivation fails, and across a later edit", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      plan.markStale(["conn_a"], ["conn_a"]);
      await plan.refresh(async () => failedWorkerPlan());
      expect([...plan.unboundAddresses]).toEqual(["addr-a"]);
      plan.markStale(["conn_b"], ["conn_b"]);
      expect([...plan.unboundAddresses].sort()).toEqual(["addr-a", "addr-b"]);
      expect(eligible(plan)).toEqual([]);
      await plan.refresh(async () => okWorkerPlan(richOutcome()), {
         retryFailed: true,
      });
      expect(eligible(plan)).toEqual(["addr-a", "addr-b"]);
   });

   it("leaves a table bound when a plan fails after an edit that moved nothing", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      plan.markStale(["conn_a"]);
      await plan.refresh(async () => failedWorkerPlan());
      expect(plan.unboundAddresses.size).toBe(0);
      // A new bind is still refused it, as before.
      expect(eligible(plan)).toEqual(["addr-b"]);
   });

   it("tells a snapshot made before the edit from one made after", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan(richOutcome()));
      const before = plan.unboundSince();
      plan.markStale(["conn_a"], ["conn_a"]);
      expect(before(["addr-a"])).toBe(true);
      expect(before(["addr-b"])).toBe(false);
      expect(plan.unboundSince()(["addr-a"])).toBe(false);
      // The rebind after a new plan does not clear it for the older snapshot.
      await plan.refresh(async () => okWorkerPlan(richOutcome()));
      expect(before(["addr-a"])).toBe(true);
   });
});

describe("PlanLifecycle after a failed refresh", () => {
   /** A good plan loaded, an edit to `conn_a`, then a refresh that fails. */
   async function failedAfterEdit() {
      const { plan } = lifecycle();
      const outcome = richOutcome();
      await plan.load(okWorkerPlan(outcome));
      plan.markStale(["conn_a"]);
      const derived = await plan.refresh(async () => failedWorkerPlan());
      return { plan, outcome, derived };
   }

   it("keeps serving from the last good plan, refusing only the edited connection's database tables", async () => {
      const { plan, outcome, derived } = await failedAfterEdit();
      expect(derived).toBe(false);
      expect(plan.failed).toBe(true);
      // No route or run reads the last good plan as the plan...
      expect(plan.buildPlan).toBeNull();
      // ...but bindings still match against it.
      expect(plan.servingPlan()).toBe(outcome.plan);
      expect(plan.compilerKeys).toEqual({ "addr-a": "build-a" });
      expect([...plan.databaseSourceEligibility!.eligibleEntityIds]).toEqual([
         "addr-b",
      ]);
      expect(plan.databaseSourceEligibility!.refused).toEqual({
         "addr-a":
            "its connection changed and the build plan could not be re-derived yet",
      });
      // Unknown while failed: any connection edit re-derives.
      expect(plan.connectionNames()).toBeNull();
   });

   it("a refresh that fails after a good plan keeps the whole last good record, every side table included, behind a null buildPlan", async () => {
      const { plan, outcome } = await failedAfterEdit();
      expect(plan.buildPlan).toBeNull();
      expect([...plan.rollupsKeepingGates]).toEqual(["r@m.malloy"]);
      expect(plan.refusedRollups).toBe(outcome.refusedRollups);
      expect(plan.refusalNotices).toBe(outcome.refusalNotices);
      expect(plan.annotationFindings).toBe(outcome.annotationFindings);
      expect(plan.materializePlans).toBe(outcome.materializePlans);
      expect(plan.incrementalPolicySources).toEqual([]);
   });

   it("keeps the last good record across a second failed refresh, less both edited connections", async () => {
      const { plan, outcome } = await failedAfterEdit();
      plan.markStale(["conn_b"]);
      expect(await plan.refresh(async () => failedWorkerPlan())).toBe(false);
      expect(plan.servingPlan()).toBe(outcome.plan);
      expect([...plan.databaseSourceEligibility!.eligibleEntityIds]).toEqual(
         [],
      );
      expect(
         Object.keys(plan.databaseSourceEligibility!.refused).sort(),
      ).toEqual(["addr-a", "addr-b"]);
   });

   it("forgets the edited connections once a later refresh derives", async () => {
      const { plan } = await failedAfterEdit();
      expect(
         await plan.refresh(async () => okWorkerPlan(richOutcome()), {
            retryFailed: true,
         }),
      ).toBe(true);
      // An edit to the other connection, and a failure: only it is refused now.
      plan.markStale(["conn_b"]);
      await plan.refresh(async () => failedWorkerPlan());
      expect([...plan.databaseSourceEligibility!.eligibleEntityIds]).toEqual([
         "addr-a",
      ]);
   });

   it("restores nothing when there was no good plan to restore", async () => {
      const { plan } = lifecycle();
      await plan.load(failedWorkerPlan());
      plan.markStale(["conn_a"]);
      await plan.refresh(async () => failedWorkerPlan());
      expect(plan.servingPlan()).toBeNull();
      expect(plan.databaseSourceEligibility).toBeUndefined();
   });
});

describe("a plan derived on this thread that throws", () => {
   it("still logs what it found before it threw, with the package's name", async () => {
      const derive = spyOn(compile, "computeLoadPlan").mockImplementation(
         async (_pkg, _signal, into = []) => {
            into.push({
               code: "connection_unresolved",
               level: "warn",
               message: "Failed to resolve connection gone",
               fields: { connectionName: "gone" },
            });
            throw new Error("the derivation failed");
         },
      );
      const warn = spyOn(logger, "warn").mockImplementation(() => logger);
      try {
         const { plan } = lifecycle();
         // No worker plan: the load derives it on this thread.
         expect(await plan.load(undefined)).toBeUndefined();
         expect(warn.mock.calls as unknown[][]).toContainEqual([
            "Failed to resolve connection gone",
            { packageName: "pkg", connectionName: "gone" },
         ]);
         expect(warn.mock.calls as unknown[][]).toContainEqual([
            "Failed to compute build plan",
            expect.objectContaining({ packageName: "pkg" }),
         ]);
      } finally {
         derive.mockRestore();
         warn.mockRestore();
      }
   });
});

describe("why a derivation failed", () => {
   const FIXED =
      "FATAL Error: this statement crashed its DuckDB instance and its text is withheld; do not resend it unchanged.";
   const RAW =
      "FATAL Error: failed to read '/srv/private/orders.parquet' at value 'hunter2'";

   it("is fixed words, not DuckDB's text, for a DuckDB INTERNAL or FATAL error, whichever thread derived it (#2379)", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      // The worker's derivation failed.
      expect(await plan.refresh(async () => failedWorkerPlan(RAW))).toBe(false);
      expect(plan.lastDerivationError()).toBe(FIXED);
      // The load pool failed with it.
      plan.markStale();
      expect(
         await plan.refresh(async () => {
            throw new Error(RAW.replace("FATAL", "INTERNAL"));
         }),
      ).toBe(false);
      expect(plan.lastDerivationError()).toBe(
         FIXED.replace("FATAL", "INTERNAL"),
      );
      // This thread's derivation threw it, wrapped.
      const derive = spyOn(compile, "computeLoadPlan").mockImplementation(
         async () => {
            throw new Error("the derivation failed", {
               cause: new Error(RAW),
            });
         },
      );
      try {
         const { plan: fresh } = lifecycle();
         expect(await fresh.load(undefined)).toBeUndefined();
         expect(fresh.lastDerivationError()).toBe(FIXED);
      } finally {
         derive.mockRestore();
      }
   });

   it("is fixed words when the worker's plan error wraps DuckDB's text after a model path", async () => {
      // The worker sends its error's top message only, prefixed with the
      // model that failed (`m.malloy: …`), so a start-anchored check missed it.
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      expect(
         await plan.refresh(async () => failedWorkerPlan(`m.malloy: ${RAW}`)),
      ).toBe(false);
      expect(plan.lastDerivationError()).toBe(FIXED);
   });

   it("keeps any other error's text", async () => {
      const { plan } = lifecycle();
      await plan.load(okWorkerPlan());
      plan.markStale();
      const text = "Catalog Error: Table with name orders does not exist!";
      expect(await plan.refresh(async () => failedWorkerPlan(text))).toBe(
         false,
      );
      expect(plan.lastDerivationError()).toBe(text);
   });
});

describe("an extract plan kept because the next planning failed", () => {
   const planOf = (address: string) =>
      [{ address }] as never as readonly PlannedExtract[];
   const turn = () => new Promise((resolve) => setImmediate(resolve));

   it("is made again though nothing in it is undecided, ever less often, until one lands", async () => {
      const now = spyOn(Date, "now");
      let clock = 1_000_000;
      now.mockImplementation(() => clock);
      try {
         const { plan } = lifecycle();
         let isOpen = true;
         let made = 0;
         const make = async () => {
            made++;
            if (!isOpen) throw new Error("credible did not answer");
            return planOf(`plan${made}`);
         };
         const ask = async () => {
            plan.replanExtracts(false, make, async () => {});
            await turn();
         };
         await plan.refreshExtractPlan(make);
         await ask();
         expect(made).toBe(1);

         isOpen = false;
         await plan.refreshExtractPlan(make);
         expect(plan.extractPlan).toEqual(planOf("plan1"));
         await ask();
         await ask();
         expect(made).toBe(3);

         isOpen = true;
         clock += 4_999;
         await ask();
         expect(made).toBe(3);
         clock += 1;
         await ask();
         expect(plan.extractPlan).toEqual(planOf("plan4"));
         clock += 3_600_000;
         await ask();
         expect(made).toBe(4);
      } finally {
         now.mockRestore();
      }
   });

   it("is made again before a run", async () => {
      const { plan } = lifecycle();
      await plan.refreshExtractPlan(async () => planOf("before"));
      await plan.refreshExtractPlan(async () => {
         throw new Error("credible did not answer");
      });
      await plan.settleExtracts(
         async () => planOf("after"),
         async () => {},
      );
      expect(plan.extractPlan).toEqual(planOf("after"));
   });
});
