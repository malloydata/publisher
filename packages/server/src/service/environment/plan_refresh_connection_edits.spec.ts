// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Two quick connection edits: a plan derived before both is re-derived for
 * every connection they changed, not only the latest edit's.
 */

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { Environment } from "./environment";
import { PackageLoadTracker } from "../package/package_lifecycle";
import { PlanRefreshQueue } from "./plan_refresh_queue";
import { packageKeyOf, type PackageKey } from "../core/registry_keys";

/** A loaded copy whose plan builds on `connections`. */
function fakePackage(connections: string[]) {
   const stale: string[][] = [];
   const pkg = {
      getPackageName: () => "pkg",
      getVersionId: () => undefined,
      markBuildPlanStale: (changed: Iterable<string>) =>
         stale.push([...changed]),
      refreshBuildPlan: async () => false,
      materialization: () => ({
         plan: {
            connectionNames: () => connections,
            lastRefreshFailedTransiently: () => false,
         },
      }),
   };
   return { pkg, stale };
}

type FakePackage = ReturnType<typeof fakePackage>["pkg"];

/** The queue's state the specs read and hold. */
interface QueueInternals {
   queued: Map<unknown, Set<string>>;
   running: number;
   pump(): void;
}

/** An Environment's plan-refresh state, with nothing loaded. */
function environment(): Record<string, unknown> & {
   refreshBuildPlans(changed: ReadonlySet<string>): void;
   trackPackageLoad<T>(name: string, fn: () => Promise<T>): Promise<T>;
   queue: QueueInternals;
} {
   const host = Object.create(Environment.prototype);
   const queue = new PlanRefreshQueue<FakePackage>({
      refresh: (pkg, retryFailed, derived) =>
         host.refreshPlanOf(pkg, retryFailed, derived),
      isDead: () => false,
      isUnavailable: () => false,
      concurrency: () => 1,
      onDerived: () => undefined,
      describe: (pkg) => ({
         environmentName: "env",
         packageName: pkg.getPackageName(),
      }),
   });
   Object.assign(host, {
      environmentName: "env",
      connectionGeneration: 0,
      connectionChanges: [],
      apiConnections: [],
      lastMoves: new Map(),
      connectionsKnownTo: new WeakMap(),
      packages: new Map(),
      versionService: undefined,
      planRefreshes: queue,
      queue,
      loadsInFlight: new PackageLoadTracker(),
   });
   return host;
}

afterEach(() => {
   (logger.warn as unknown as { mockRestore?: () => void }).mockRestore?.();
});

describe("a build plan after two quick connection edits", () => {
   it("a load both edits overtook re-derives its plan for the first edit's connection", async () => {
      const env = environment();
      const { pkg, stale } = fakePackage(["a"]);
      let finish!: () => void;
      const load = env.trackPackageLoad(
         "pkg",
         () => new Promise<void>((resolve) => (finish = resolve)),
      );
      // The load derived its plan before these edits: a, then b.
      env.refreshBuildPlans(new Set(["a"]));
      env.refreshBuildPlans(new Set(["b"]));
      (env.packages as Map<PackageKey, unknown>).set(packageKeyOf("pkg"), pkg);
      // Hold the refresh it queues, so the queue can be read.
      env.queue.running = Number.MAX_SAFE_INTEGER;
      finish();
      await load;

      expect(stale).toEqual([["a", "b"]]);
      expect([...env.queue.queued.keys()]).toEqual([pkg]);
   });

   it("a refresh an earlier edit queued and a later one pumps names the earlier edit's connection", async () => {
      const env = environment();
      const { pkg } = fakePackage(["a", "b"]);
      (env.packages as Map<PackageKey, unknown>).set(packageKeyOf("pkg"), pkg);
      const warn = spyOn(logger, "warn");
      // Queued by the edit of a, still waiting when b is edited.
      env.queue.running = Number.MAX_SAFE_INTEGER;
      env.refreshBuildPlans(new Set(["a"]));
      env.refreshBuildPlans(new Set(["b"]));
      env.queue.running = 0;
      env.queue.pump();
      for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r));

      const calls = warn.mock.calls as unknown as [
         string,
         { changedConnections?: string[] }?,
      ][];
      const logged = calls.find(([message]) =>
         message.startsWith("Build plan could not be re-derived"),
      );
      expect(logged?.[1]?.changedConnections).toEqual(["a", "b"]);
   });
});
